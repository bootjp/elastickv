package adapter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
)

type stubAdapterCoordinator struct {
	clock           *kv.HLC
	verifyLeaderErr error
	leaderSet       bool
	leader          bool
	raftLeader      string
	verifyCalls     atomic.Int32
}

func (s *stubAdapterCoordinator) Dispatch(context.Context, *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	return &kv.CoordinateResponse{}, nil
}

func (s *stubAdapterCoordinator) IsLeader() bool {
	if s.leaderSet {
		return s.leader
	}
	return true
}

func (s *stubAdapterCoordinator) VerifyLeader(context.Context) error {
	s.verifyCalls.Add(1)
	return s.verifyLeaderErr
}

func (s *stubAdapterCoordinator) RaftLeader() string {
	return s.raftLeader
}

func (s *stubAdapterCoordinator) IsLeaderForKey([]byte) bool {
	if s.leaderSet {
		return s.leader
	}
	return true
}

func (s *stubAdapterCoordinator) VerifyLeaderForKey(context.Context, []byte) error {
	return nil
}

func (s *stubAdapterCoordinator) RaftLeaderForKey([]byte) string {
	return s.raftLeader
}

func (s *stubAdapterCoordinator) Clock() *kv.HLC {
	if s.clock == nil {
		s.clock = kv.NewHLC()
	}
	return s.clock
}

func (s *stubAdapterCoordinator) LinearizableRead(_ context.Context) (uint64, error) {
	return 0, s.verifyLeaderErr
}

func (s *stubAdapterCoordinator) LeaseRead(ctx context.Context) (uint64, error) {
	return s.LinearizableRead(ctx)
}

func (s *stubAdapterCoordinator) LeaseReadForKey(ctx context.Context, _ []byte) (uint64, error) {
	return s.LinearizableRead(ctx)
}

func (s *stubAdapterCoordinator) VerifyLeaderCalls() int32 {
	if s == nil {
		return 0
	}
	return s.verifyCalls.Load()
}

type tsTrackingStore struct {
	store.MVCCStore
	scanTS []uint64
}

func (s *tsTrackingStore) ScanKeysAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([][]byte, error) {
	s.scanTS = append(s.scanTS, ts)
	return s.MVCCStore.ScanKeysAt(ctx, start, end, limit, ts)
}

type redisKeysScanStore struct {
	store.MVCCStore
	valueScans int
	keyLimits  []int
	keyReadTS  []uint64
}

func (s *redisKeysScanStore) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	s.valueScans++
	return s.MVCCStore.ScanAt(ctx, start, end, limit, ts)
}

func (s *redisKeysScanStore) ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error) {
	s.keyLimits = append(s.keyLimits, limit)
	s.keyReadTS = append(s.keyReadTS, ts)
	return s.MVCCStore.ScanKeysAt(ctx, start, end, limit, ts)
}

func TestRedisKeysPagesWithoutReadingInternalValues(t *testing.T) {
	t.Parallel()
	s, _ := redisPropagationServer(t)
	ctx := t.Context()
	for i := range 2047 {
		key := redisTxnWideZSetFenceKey(fmt.Appendf(nil, "old-%05d", i))
		require.NoError(t, s.store.PutAt(ctx, key, nil, uint64(i+1), 0))
	}
	redisPropagationCommand(t, s, cmdSet, "visible", "value")
	redisPropagationCommand(t, s, cmdSet, "visible\x00next", "value")
	tracked := &redisKeysScanStore{MVCCStore: s.store}
	s.store = tracked

	commands := []struct {
		args []string
		want string
	}{
		{[]string{cmdKeys, "*"}, "*2\r\n$7\r\nvisible\r\n$12\r\nvisible\x00next\r\n"},
		{[]string{cmdScan, "0", "COUNT", "1"}, "*2\r\n$1\r\n1\r\n*1\r\n$7\r\nvisible\r\n"},
		{[]string{cmdDBSize}, ":2\r\n"},
	}
	for _, command := range commands {
		tracked.keyLimits = nil
		tracked.keyReadTS = nil
		reply := redisPropagationCommand(t, s, command.args...)
		require.Equal(t, command.want, reply.raw.String())
		require.Zero(t, tracked.valueScans)
		require.Greater(t, len(tracked.keyLimits), 1)
		for i, limit := range tracked.keyLimits {
			require.LessOrEqual(t, limit, store.DefaultScanPageLimit)
			require.Equal(t, tracked.keyReadTS[0], tracked.keyReadTS[i])
		}
	}
}

func TestLocalKeysPatternContinuesAcrossPhysicalPrefixesAndShards(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	first, second := store.NewMVCCStore(), store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, first.Close()); require.NoError(t, second.Close()) })
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	// The fences make the second page start inside an internal namespace.
	// The Redis record on the other shard is physically below that shard's lower route bound.
	for i := range store.DefaultScanPageLimit {
		key := redisTxnWideSetFenceKey(fmt.Appendf(nil, "a-%05d", i))
		require.NoError(t, first.PutAt(ctx, key, nil, uint64(i+1), 0))
	}
	readTS := uint64(store.DefaultScanPageLimit + 1)
	require.NoError(t, first.PutAt(ctx, []byte("a-visible"), []byte("v"), readTS, 0))
	// Use a stream meta record, whose physical prefix sorts after the fence prefix.
	// It is still before the second shard's logical lower bound.
	require.NoError(t, second.PutAt(ctx, store.StreamMetaKey([]byte("z-stream")), []byte("v"), readTS, 0))
	shards := kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{1: {Store: first}, 2: {Store: second}})
	request := kv.NewReadRequest(ctx, nil, shards, nil)
	defer request.Close()
	snapshot, err := request.Historical(request.Context(), readTS)
	require.NoError(t, err)
	keys := make(map[string][]byte)
	require.NoError(t, collectUserKeysInRange(request.Context(), request, snapshot, nil, nil, []byte("*"), keys))
	require.Equal(t, map[string][]byte{"a-visible": []byte("a-visible"), "z-stream": []byte("z-stream")}, keys)
}

func TestPatternScanBounds(t *testing.T) {
	t.Parallel()

	start, end := patternScanBounds([]byte("*"))
	require.Nil(t, start)
	require.Nil(t, end)

	start, end = patternScanBounds([]byte("test*"))
	require.Equal(t, []byte("test"), start)
	require.Equal(t, prefixScanEnd([]byte("test")), end)

	start, end = patternScanBounds([]byte("*test"))
	require.Nil(t, start)
	require.Nil(t, end)

	start, end = patternScanBounds([]byte("ab*cd"))
	require.Equal(t, []byte("ab"), start)
	require.Equal(t, prefixScanEnd([]byte("ab")), end)
}

func TestKeysRejectsMissingPattern(t *testing.T) {
	t.Parallel()

	conn := &recordingConn{}
	(&RedisServer{}).keys(conn, redcon.Command{Args: [][]byte{[]byte("KEYS")}})

	require.Contains(t, conn.err, "wrong number of arguments")
}

func TestListPatternScanBounds(t *testing.T) {
	t.Parallel()

	start, end := listPatternScanBounds(store.ListMetaPrefix, []byte("test*"))
	require.Equal(t, []byte(store.ListMetaPrefix+"test"), start)
	require.Equal(t, []byte(store.ListMetaPrefix+"tesu"), end)
}

func TestMatchesAsteriskPattern(t *testing.T) {
	t.Parallel()

	cases := []struct {
		pattern []byte
		key     []byte
		match   bool
	}{
		{[]byte("*"), []byte("any"), true},
		{[]byte("test*"), []byte("test-key"), true},
		{[]byte("test*"), []byte("toast"), false},
		{[]byte("*suffix"), []byte("with-suffix"), true},
		{[]byte("pre*mid*suf"), []byte("pre-1-mid-2-suf"), true},
		{[]byte("pre*mid*suf"), []byte("pre-suf"), false},
	}

	for _, tc := range cases {
		require.Equal(t, tc.match, matchesAsteriskPattern(tc.pattern, tc.key))
	}
}

func TestCollectUserKeys_FiltersByPattern(t *testing.T) {
	t.Parallel()

	rows := [][]byte{
		[]byte("test:key"),
		[]byte("toast:key"),
		store.ListMetaKey([]byte("test:list")),
		store.ListItemKey([]byte("test:list"), 1),
		redisTxnWideHashFenceKey([]byte("test:hash")),
		redisTxnWideSetFenceKey([]byte("test:set")),
		redisTxnWideListFenceKey([]byte("test:list")),
		redisTxnWideZSetFenceKey([]byte("test:zset")),
	}

	keys := make(map[string][]byte)
	collectUserKeys(keys, rows, []byte("test*"))
	require.Len(t, keys, 2)
	require.Contains(t, keys, "test:key")
	require.Contains(t, keys, "test:list")
	require.NotContains(t, keys, "test:hash")
	require.NotContains(t, keys, "test:set")
	require.NotContains(t, keys, "test:zset")
}

func TestLocalKeysPattern_FindsListKeysForUserPrefix(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("test:key"), []byte("v"), 1, 0))
	require.NoError(t, st.PutAt(ctx, store.ListMetaKey([]byte("test:list")), []byte("m"), 2, 0))
	require.NoError(t, st.PutAt(ctx, store.ListItemKey([]byte("test:list"), 1), []byte("i"), 3, 0))
	require.NoError(t, st.PutAt(ctx, []byte("toast:key"), []byte("v"), 4, 0))

	r := &RedisServer{
		store:       st,
		coordinator: &stubAdapterCoordinator{clock: kv.NewHLC()},
	}

	keys, err := r.localKeysPattern([]byte("test*"))
	require.NoError(t, err)
	require.Len(t, keys, 2)
	require.Contains(t, keys, []byte("test:key"))
	require.Contains(t, keys, []byte("test:list"))
}

func TestLocalKeysPattern_UsesSingleSnapshotTSAcrossScans(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	base := store.NewMVCCStore()
	require.NoError(t, base.PutAt(ctx, []byte("test:key"), []byte("v"), 1, 0))
	require.NoError(t, base.PutAt(ctx, store.ListMetaKey([]byte("test:list")), []byte("m"), 2, 0))
	require.NoError(t, base.PutAt(ctx, store.ListItemKey([]byte("test:list"), 1), []byte("i"), 3, 0))

	tracking := &tsTrackingStore{MVCCStore: base}
	r := &RedisServer{
		store:       tracking,
		coordinator: &stubAdapterCoordinator{clock: kv.NewHLC()},
	}

	_, err := r.localKeysPattern([]byte("test*"))
	require.NoError(t, err)
	require.NotEmpty(t, tracking.scanTS)
	for _, ts := range tracking.scanTS {
		require.Equal(t, tracking.scanTS[0], ts)
	}
}

func TestLocalKeysExact_FindsListByUserKey(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	meta, err := store.MarshalListMeta(store.ListMeta{Head: 1, Tail: 2, Len: 1})
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, store.ListMetaKey([]byte("exact:list")), meta, 1, 0))
	require.NoError(t, st.PutAt(ctx, store.ListItemKey([]byte("exact:list"), 1), []byte("v"), 2, 0))

	r := &RedisServer{
		store:       st,
		coordinator: &stubAdapterCoordinator{clock: kv.NewHLC()},
	}

	keys, err := r.localKeysExact([]byte("exact:list"))
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, []byte("exact:list"), keys[0])
}
