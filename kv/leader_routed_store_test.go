package kv

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

type stubLeaderCoordinator struct {
	isLeader           bool
	verify             error
	linearizableErr    error
	linearizableCalls  int
	onLinearizableRead func()
	leader             string
	clock              *HLC
}

func (s *stubLeaderCoordinator) Dispatch(context.Context, *OperationGroup[OP]) (*CoordinateResponse, error) {
	return &CoordinateResponse{}, nil
}

func (s *stubLeaderCoordinator) IsLeader() bool {
	return s.isLeader
}

func (s *stubLeaderCoordinator) VerifyLeader(context.Context) error {
	return s.verify
}

func (s *stubLeaderCoordinator) RaftLeader() string {
	return s.leader
}

func (s *stubLeaderCoordinator) IsLeaderForKey([]byte) bool {
	return s.isLeader
}

func (s *stubLeaderCoordinator) VerifyLeaderForKey(context.Context, []byte) error {
	return s.verify
}

func (s *stubLeaderCoordinator) RaftLeaderForKey([]byte) string {
	return s.leader
}

func (s *stubLeaderCoordinator) LinearizableRead(context.Context) (uint64, error) {
	s.linearizableCalls++
	if s.onLinearizableRead != nil {
		s.onLinearizableRead()
	}
	if !s.isLeader {
		return 0, ErrLeaderNotFound
	}
	return 0, s.linearizableErr
}

func TestLeaderRoutedAttemptProbeRequiresSuccessfulReadIndex(t *testing.T) {
	local := store.NewMVCCStore()
	coord := &stubLeaderCoordinator{isLeader: false}
	routed := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = routed.Close() })
	_, err := routed.CommittedVersionAtAuthoritative(t.Context(), []byte("k"), 20)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	_, err = routed.TxnAttemptCommitted(t.Context(), []byte("foreign-attempt!"), 20, []byte("k"))
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}

func TestLeaderRoutedStore_GlobalCommittedTimestampFloorWaitsForApply(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("hot"), []byte("old"), 10, 0))
	require.NoError(t, local.PutAt(ctx, []byte("other"), []byte("x"), 20, 0))
	var applyErr error
	coord := &stubLeaderCoordinator{isLeader: true}
	coord.onLinearizableRead = func() {
		applyErr = local.PutAt(ctx, []byte("hot"), []byte("new"), 15, 0)
	}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	ts, err := s.GlobalCommittedTimestampFloor(ctx)
	require.NoError(t, err)
	require.NoError(t, applyErr)
	require.Equal(t, 1, coord.linearizableCalls)
	require.Equal(t, uint64(20), ts)
	value, err := local.GetAt(ctx, []byte("hot"), ts)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), value)
}

func TestLeaderRoutedStore_GlobalCommittedTimestampFloorProxiesFencedLeader(t *testing.T) {
	t.Parallel()
	fake := &fakeRawKVServer{
		wantLatestGroupID: 1,
		latestResp:        &pb.RawLatestCommitTSResponse{Ts: 30, GroupId: 1, LeaderFenced: true},
	}
	addr := startRawKVServer(t, fake)
	coord := &stubLeaderCoordinator{leader: addr}
	s := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { _ = s.Close() })

	ts, err := s.GlobalCommittedTimestampFloor(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(30), ts)
	require.Equal(t, 0, coord.linearizableCalls)

	fake.mu.Lock()
	fake.latestResp.LeaderFenced = false
	fake.mu.Unlock()
	_, err = s.GlobalCommittedTimestampFloor(context.Background())
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
}

func (s *stubLeaderCoordinator) LinearizableReadForKey(ctx context.Context, _ []byte) (uint64, error) {
	return s.LinearizableRead(ctx)
}

func (s *stubLeaderCoordinator) LeaseRead(ctx context.Context) (uint64, error) {
	return s.LinearizableRead(ctx)
}

func (s *stubLeaderCoordinator) LeaseReadForKey(ctx context.Context, _ []byte) (uint64, error) {
	return s.LinearizableRead(ctx)
}

func (s *stubLeaderCoordinator) Clock() *HLC {
	if s.clock == nil {
		s.clock = NewHLC()
	}
	return s.clock
}

type fakeRawKVServer struct {
	pb.UnimplementedRawKVServer

	mu sync.Mutex

	getCalls    int
	scanCalls   int
	latestCalls int

	lastScanGroupID  uint64
	lastScanKeysOnly bool

	getResp    *pb.RawGetResponse
	scanResp   *pb.RawScanAtResponse
	latestResp *pb.RawLatestCommitTSResponse
	// wantLatestGroupID, when non-zero, makes the fake reject a watermark
	// request that is not pinned to the expected Raft group.
	wantLatestGroupID uint64

	lastGetReq    *pb.RawGetRequest
	lastScanReq   *pb.RawScanAtRequest
	lastLatestReq *pb.RawLatestCommitTSRequest
}

func (f *fakeRawKVServer) RawGet(_ context.Context, req *pb.RawGetRequest) (*pb.RawGetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	f.lastGetReq = req
	if f.getResp != nil {
		return f.getResp, nil
	}
	return &pb.RawGetResponse{}, nil
}

func (f *fakeRawKVServer) RawScanAt(_ context.Context, req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scanCalls++
	f.lastScanReq = req
	f.lastScanGroupID = req.GetGroupId()
	f.lastScanKeysOnly = req.GetKeysOnly()
	if f.scanResp != nil {
		return f.scanResp, nil
	}
	return &pb.RawScanAtResponse{}, nil
}

func (f *fakeRawKVServer) RawLatestCommitTS(_ context.Context, req *pb.RawLatestCommitTSRequest) (*pb.RawLatestCommitTSResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.latestCalls++
	if f.wantLatestGroupID != 0 && req.GetGroupId() != f.wantLatestGroupID {
		return nil, fmt.Errorf("watermark group_id=%d, want %d", req.GetGroupId(), f.wantLatestGroupID)
	}
	f.lastLatestReq = req
	if f.latestResp != nil {
		return f.latestResp, nil
	}
	return &pb.RawLatestCommitTSResponse{}, nil
}

func startRawKVServer(t *testing.T, svc pb.RawKVServer) string {
	t.Helper()
	return grpctest.Serve(t, func(server *grpc.Server) { pb.RegisterRawKVServer(server, svc) })
}

func TestLeaderRoutedStore_UsesLocalStoreWhenLeaderVerified(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 10, 0))

	coord := &stubLeaderCoordinator{
		isLeader: true,
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	val, err := s.GetAt(ctx, []byte("k"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), val)

	kvs, err := s.ScanAt(ctx, []byte("k"), []byte("kz"), 10, 10)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, []byte("k"), kvs[0].Key)

	ts, exists, err := s.LatestCommitTS(ctx, []byte("k"))
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(10), ts)
}

func TestLeaderRoutedStore_ScanAtWithReadFenceFiltersRouteBoundsLocally(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	rawPrefix := []byte("!redis|meta|")
	left := []byte("!redis|meta|a")
	right := []byte("!redis|meta|z")
	require.NoError(t, local.PutAt(ctx, left, []byte("left"), 1, 0))
	require.NoError(t, local.PutAt(ctx, right, []byte("right"), 2, 0))

	coord := &stubLeaderCoordinator{
		isLeader: true,
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	kvs, err := s.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, 2, false, 0, 7, []byte("m"), nil)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, right, kvs[0].Key)
	require.Equal(t, []byte("right"), kvs[0].Value)

	kvs, err = s.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, 2, true, 0, 7, []byte{}, []byte("m"))
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, left, kvs[0].Key)
	require.Equal(t, []byte("left"), kvs[0].Value)
}

func TestLeaderRoutedStore_PrefersLinearizableReadFence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 10, 0))

	coord := &stubLeaderCoordinator{
		isLeader: true,
		verify:   ErrLeaderNotFound,
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	val, err := s.GetAt(ctx, []byte("k"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), val)
	require.Equal(t, 1, coord.linearizableCalls)
}

func TestLeaderRoutedStore_ProxiesReadsWhenFollower(t *testing.T) {
	t.Parallel()

	fake := &fakeRawKVServer{
		getResp: &pb.RawGetResponse{
			Exists: true,
			Value:  []byte("remote-v"),
		},
		scanResp: &pb.RawScanAtResponse{
			Kv: []*pb.RawKVPair{
				{Key: []byte("a"), Value: []byte("1")},
				{Key: []byte("b"), Value: []byte("2")},
			},
		},
		latestResp: &pb.RawLatestCommitTSResponse{
			Ts:     42,
			Exists: true,
		},
	}
	addr := startRawKVServer(t, fake)

	coord := &stubLeaderCoordinator{
		isLeader: false,
		leader:   addr,
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { _ = s.Close() })

	ctx := context.Background()

	val, err := s.GetAt(ctx, []byte("k"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("remote-v"), val)

	kvs, err := s.ScanAt(ctx, []byte("a"), []byte("z"), 10, 10)
	require.NoError(t, err)
	require.Len(t, kvs, 2)
	require.Equal(t, []byte("a"), kvs[0].Key)
	require.Equal(t, []byte("1"), kvs[0].Value)
	require.Equal(t, []byte("b"), kvs[1].Key)
	require.Equal(t, []byte("2"), kvs[1].Value)

	ts, exists, err := s.LatestCommitTS(ctx, []byte("k"))
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(42), ts)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, 1, fake.getCalls)
	require.Equal(t, 1, fake.scanCalls)
	require.Equal(t, 1, fake.latestCalls)
}

func TestLeaderRoutedStore_ForwardsReadFenceStamps(t *testing.T) {
	t.Parallel()

	fake := &fakeRawKVServer{
		getResp: &pb.RawGetResponse{
			Exists: true,
			Value:  []byte("remote-v"),
		},
		scanResp: &pb.RawScanAtResponse{},
		latestResp: &pb.RawLatestCommitTSResponse{
			Ts:     42,
			Exists: true,
		},
	}
	addr := startRawKVServer(t, fake)

	coord := &stubLeaderCoordinator{
		isLeader: false,
		leader:   addr,
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { _ = s.Close() })

	ctx := context.Background()
	_, err := s.GetAtWithReadFence(ctx, []byte("k"), 10, 0, 77)
	require.NoError(t, err)
	_, _, err = s.LatestCommitTSWithReadFence(ctx, []byte("k"), 78)
	require.NoError(t, err)
	_, err = s.ScanAtWithReadFence(ctx, []byte("a"), []byte("z"), 10, 11, false, 0, 79, []byte("a"), []byte("m"))
	require.NoError(t, err)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, uint64(77), fake.lastGetReq.GetReadRouteVersion())
	require.Equal(t, uint64(78), fake.lastLatestReq.GetReadRouteVersion())
	require.Equal(t, uint64(79), fake.lastScanReq.GetReadRouteVersion())
	require.Equal(t, []byte("a"), fake.lastScanReq.GetRouteStart())
	require.Equal(t, []byte("m"), fake.lastScanReq.GetRouteEnd())
}

func TestLeaderRoutedStore_ForwardsKeyScanReadFenceWithoutValues(t *testing.T) {
	t.Parallel()

	fake := &fakeRawKVServer{
		scanResp: &pb.RawScanAtResponse{Kv: []*pb.RawKVPair{{Key: []byte("k")}}},
	}
	addr := startRawKVServer(t, fake)

	coord := &stubLeaderCoordinator{isLeader: false, leader: addr, clock: NewHLC()}
	mvcc := store.NewMVCCStore()
	s := NewLeaderRoutedStore(mvcc, coord)
	t.Cleanup(func() {
		require.NoError(t, s.Close())
		require.NoError(t, mvcc.Close())
	})

	keys, err := s.ScanKeysAtWithReadFence(context.Background(), []byte("a"), []byte("z"), 10, 11, 0, 83)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("k")}, keys)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.True(t, fake.lastScanKeysOnly)
	require.Equal(t, uint64(83), fake.lastScanReq.GetReadRouteVersion())
}

func TestLeaderRoutedStore_ForwardsReverseKeyScanWithRouteBounds(t *testing.T) {
	t.Parallel()

	fake := &fakeRawKVServer{scanResp: &pb.RawScanAtResponse{
		Kv: []*pb.RawKVPair{{Key: []byte("k"), Value: []byte("legacy value")}},
	}}
	addr := startRawKVServer(t, fake)
	coord := &stubLeaderCoordinator{isLeader: false, leader: addr, clock: NewHLC()}
	st := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	opts := ReverseKeyScanOptions{ReadRouteVersion: 83, RouteStart: []byte("a"), RouteEnd: []byte("m")}

	rows, err := st.ReverseScanKeyRowsAtWithReadFence(t.Context(), []byte("a"), []byte("z"), 2, 11, opts)
	require.NoError(t, err)
	require.Equal(t, []*store.KVPair{{Key: []byte("k")}}, rows)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.True(t, fake.lastScanReq.GetKeysOnly())
	require.True(t, fake.lastScanReq.GetReverse())
	require.True(t, fake.lastScanReq.GetRouteBoundsPresent())
	require.Equal(t, opts.RouteStart, fake.lastScanReq.GetRouteStart())
	require.Equal(t, opts.RouteEnd, fake.lastScanReq.GetRouteEnd())
	require.Equal(t, opts.ReadRouteVersion, fake.lastScanReq.GetReadRouteVersion())
}

func TestLeaderRoutedStore_ReturnsLeaderNotFoundWhenNoLeaderAddr(t *testing.T) {
	t.Parallel()

	coord := &stubLeaderCoordinator{
		isLeader: false,
		leader:   "",
		clock:    NewHLC(),
	}
	s := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { _ = s.Close() })

	ctx := context.Background()

	_, err := s.GetAt(ctx, []byte("k"), 1)
	require.ErrorIs(t, err, ErrLeaderNotFound)

	_, err = s.ScanAt(ctx, []byte("a"), []byte("z"), 10, 1)
	require.ErrorIs(t, err, ErrLeaderNotFound)

	_, _, err = s.LatestCommitTS(ctx, []byte("k"))
	require.ErrorIs(t, err, ErrLeaderNotFound)
}

func TestLeaderRoutedStore_GlobalLastCommitTS_OnLeader(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 42, 0))

	coord := &stubLeaderCoordinator{isLeader: true, clock: NewHLC()}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	ts := s.GlobalLastCommitTS(ctx)
	require.Equal(t, uint64(42), ts)
}

func TestLeaderRoutedStore_GlobalLastCommitTS_ProxiesToLeader(t *testing.T) {
	t.Parallel()

	fake := &fakeRawKVServer{
		latestResp: &pb.RawLatestCommitTSResponse{Ts: 99, Exists: true},
	}
	addr := startRawKVServer(t, fake)

	coord := &stubLeaderCoordinator{isLeader: false, leader: addr, clock: NewHLC()}
	s := NewLeaderRoutedStore(store.NewMVCCStore(), coord)
	t.Cleanup(func() { _ = s.Close() })

	// GlobalLastCommitTS gives the proxy RPC globalLastCommitTSTimeout and
	// falls back to the local value on timeout. Connect first so the dial
	// does not spend that budget under a loaded parallel -race run.
	conn, err := s.connCache.ConnFor(addr)
	require.NoError(t, err)
	conn.Connect()
	require.Eventually(t, func() bool { return conn.GetState() == connectivity.Ready }, 5*time.Second, 10*time.Millisecond)

	ts := s.GlobalLastCommitTS(context.Background())
	require.Equal(t, uint64(99), ts)

	fake.mu.Lock()
	require.Equal(t, 1, fake.latestCalls)
	fake.mu.Unlock()
}

func TestLeaderRoutedStore_GlobalLastCommitTS_FallsBackWhenNoLeader(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 7, 0))

	coord := &stubLeaderCoordinator{isLeader: false, leader: "", clock: NewHLC()}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	// No leader address available → falls back to local LastCommitTS.
	ts := s.GlobalLastCommitTS(ctx)
	require.Equal(t, uint64(7), ts)
}

func TestLeaderRoutedStore_ExportVersionsUsesLinearizableFence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 10, 0))

	coord := &stubLeaderCoordinator{isLeader: true, clock: NewHLC()}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	result, err := s.ExportVersions(ctx, store.ExportVersionsOptions{MaxVersions: 10})
	require.NoError(t, err)
	require.Len(t, result.Versions, 1)
	require.Equal(t, []byte("k"), result.Versions[0].Key)
	require.Equal(t, uint64(10), result.Versions[0].CommitTS)
	require.Equal(t, 1, coord.linearizableCalls)
}

func TestLeaderRoutedStore_ExportVersionsFailsClosedWithoutFence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(ctx, []byte("k"), []byte("v"), 10, 0))

	coord := &stubLeaderCoordinator{isLeader: false, clock: NewHLC()}
	s := NewLeaderRoutedStore(local, coord)
	t.Cleanup(func() { _ = s.Close() })

	result, err := s.ExportVersions(ctx, store.ExportVersionsOptions{MaxVersions: 10})
	require.ErrorIs(t, err, ErrLeaderNotFound)
	require.Empty(t, result.Versions)
	require.Equal(t, 1, coord.linearizableCalls)
}
