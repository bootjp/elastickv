package adapter

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep the production capability path, including the version on each probe.
type computeTestStore struct {
	store.MVCCStore
	version uint64
	check   func(context.Context, uint64, uint64)
}

func (s *computeTestStore) ReadFenceRouteVersion() uint64 { return s.version }

func (s *computeTestStore) GetAtWithReadFence(ctx context.Context, key []byte, ts, _, version uint64) ([]byte, error) {
	s.check(ctx, ts, version)
	return s.GetAt(ctx, key, ts)
}

func (s *computeTestStore) ScanAtWithReadFence(ctx context.Context, start, end []byte, limit int, ts uint64, _ bool, _, version uint64, _, _ []byte) ([]*store.KVPair, error) {
	s.check(ctx, ts, version)
	return s.ScanAt(ctx, start, end, limit, ts)
}

func (s *computeTestStore) ScanKeysAtWithReadFence(ctx context.Context, start, end []byte, limit int, ts, _, version uint64) ([][]byte, error) {
	s.check(ctx, ts, version)
	return s.ScanKeysAt(ctx, start, end, limit, ts)
}

type computeTestLeader struct {
	*stubAdapterCoordinator
	sample func() time.Time
}

func (c *computeTestLeader) LeaseReadTime(context.Context) (time.Time, error) { return c.sample(), nil }

func computeFixture(t *testing.T) (*computeReadServer, *computeTestStore, *computeTestLeader) {
	t.Helper()
	st := &computeTestStore{MVCCStore: store.NewMVCCStore(), version: 7}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	leader := &computeTestLeader{&stubAdapterCoordinator{}, func() time.Time { return time.UnixMilli(1000) }}
	tracker := kv.NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	st.check = func(ctx context.Context, ts, version uint64) {
		require.EqualValues(t, 7, version)
		require.Equal(t, ts, tracker.Oldest())
		_, ok := kv.ReadRequestFromContext(ctx)
		require.True(t, ok)
	}
	policy, err := NewComputeReadPolicy("cache:")
	require.NoError(t, err)
	server := newComputeReadServer(policy, st, leader, tracker, nil)
	return server, st, leader
}

func TestComputeProjectionSingleCut(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:key")
	require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), []byte("old"), 3, 0))
	check := st.check
	probes := 0
	st.check = func(ctx context.Context, ts, version uint64) {
		check(ctx, ts, version)
		require.EqualValues(t, 3, ts)
		probes++
		if probes == 1 {
			require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), []byte("new"), 4, 0))
		}
	}
	reply, err := server.Project(t.Context(), redisGetPlan(key))
	require.NoError(t, err)
	require.EqualValues(t, 1000, reply.UnixMillis)
	require.Equal(t, 2, probes, "primary hit must skip type fallback")
	require.Len(t, reply.Results, probes)
	require.False(t, reply.Results[0].Found)
	require.Equal(t, [][]byte{[]byte("old")}, reply.Results[1].Values)
	require.Zero(t, server.tracker.Oldest())
}

func TestComputeListShortCircuit(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:list")
	delta := store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})
	meta, err := store.MarshalListMeta(store.ListMeta{Len: 1})
	require.NoError(t, err)
	for i, tc := range []struct {
		key, value []byte
	}{
		{store.LegacyListMetaDeltaKey(key, 1, 0), delta},
		{store.ListMetaDeltaKey(key, 2, 0), delta},
		{store.ListMetaKey(key), meta},
	} {
		require.NoError(t, st.PutAt(t.Context(), tc.key, tc.value, uint64(i+1), 0))
		plan := redisGetPlan(key)
		response, err := server.Project(t.Context(), plan)
		require.NoError(t, err)
		require.NotEmpty(t, response.Results)
		last := len(response.Results) - 1
		require.True(t, response.Results[last].Found)
		require.True(t, bytes.HasPrefix(tc.key, plan.Probes[last].Key))
		require.Zero(t, server.tracker.Oldest())
	}
}

func TestComputeListPagingCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	key := []byte("cache:list")
	other := store.ListMetaKey(deltaLookingListMetaUserKey(key))
	meta, err := store.MarshalListMeta(store.ListMeta{Len: 1})
	require.NoError(t, err)
	scans := 0
	found, err := legacyListDeltaExists(ctx, key, store.LegacyListMetaDeltaScanPrefix(key), func([]byte, int) ([]*store.KVPair, error) {
		scans++
		cancel()
		return []*store.KVPair{{Key: other, Value: meta}}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 1, scans)
}

type computeLastProbeStore struct {
	store.MVCCStore
	hit bool
}

func (s *computeLastProbeStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	value, err := s.MVCCStore.GetAt(ctx, key, ts)
	if err == nil {
		s.hit = true
	}
	return value, err
}

func TestComputeRejectsLostSingleGroupFence(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:single")
	require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), []byte("value"), 1, 0))
	local := &computeLastProbeStore{MVCCStore: st.MVCCStore}
	engine := &redisIndexTestEngine{readFence: func(context.Context) error {
		// Both positions around the clock sample succeed. The leader becomes
		// unavailable only after the primary string probe has returned.
		if local.hit {
			return kv.ErrLeaderNotFound
		}
		return nil
	}}
	server.store = kv.NewShardStore(distribution.NewEngineWithDefaultRoute(), map[uint64]*kv.ShardGroup{
		1: {Store: local, Engine: engine},
	})
	reply, err := server.Project(t.Context(), redisGetPlan(key))
	require.True(t, local.hit)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Nil(t, reply)
	require.Zero(t, server.tracker.Oldest())
}

type computeIndexEngine struct {
	*redisIndexTestEngine
	index uint64
}

func (e *computeIndexEngine) LinearizableRead(context.Context) (uint64, error) {
	return e.index, nil
}

func TestComputeResamplesBeforeReading(t *testing.T) {
	t.Parallel()
	server, st, leader := computeFixture(t)
	key := []byte("cache:sample")
	ttl := time.UnixMilli(1500)
	require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), encodeRedisStr([]byte("v"), &ttl), 1, 0))
	engine := &computeIndexEngine{&redisIndexTestEngine{}, 1}
	shards := kv.NewShardStore(distribution.NewEngineWithDefaultRoute(), map[uint64]*kv.ShardGroup{
		1: {Store: st.MVCCStore, Engine: engine},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	server.store = shards
	samples := 0
	leader.sample = func() time.Time {
		require.Zero(t, server.tracker.Oldest())
		samples++
		if samples == 1 {
			engine.index++
			return time.UnixMilli(1000)
		}
		return time.UnixMilli(2000)
	}
	reply := RedisComputeCommand(t.Context(), computeCall(server.Project), [][]byte{[]byte("GET"), key})
	require.Equal(t, "$-1\r\n", string(reply), "expiry must use the second clock sample")
	require.Equal(t, 2, samples)
	require.Zero(t, server.tracker.Oldest())
}

func TestComputeProjectionRejectsStaleResults(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"route at sample", "route at probe", "revoked", "canceled", "quorum"} {
		t.Run(tc, func(t *testing.T) {
			server, st, leader := computeFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			owner := &redisTestOwnership{}
			server.admission = func(ctx context.Context) (RequestOwnership, error) {
				owner.ctx = ctx
				return owner, nil
			}
			check := st.check
			switch tc {
			case "route at sample":
				leader.sample = func() time.Time { st.version++; return time.UnixMilli(1000) }
				st.check = func(context.Context, uint64, uint64) { t.Fatal("probe after catalog change") }
			case "route at probe":
				st.check = func(ctx context.Context, ts, version uint64) { check(ctx, ts, version); st.version++ }
			case "revoked":
				owner.onFinish = func() { owner.revoked.Store(true) }
			case "canceled":
				st.check = func(context.Context, uint64, uint64) { cancel() }
			case "quorum":
				leader.verifyLeaderErr = kv.ErrLeaderNotFound
			}
			response, err := server.Project(ctx, redisGetPlan([]byte("cache:missing")))
			require.Error(t, err)
			require.Nil(t, response)
			require.Equal(t, 1, owner.finishes)
			require.Equal(t, 1, owner.joins)
			require.Zero(t, server.tracker.Oldest())
		})
	}
}

func TestComputeProjectionRejectsBeforeAdmission(t *testing.T) {
	t.Parallel()
	server, _, _ := computeFixture(t)
	server.admission = func(context.Context) (RequestOwnership, error) {
		t.Fatal("unexpected admission for unauthorized projection")
		return nil, errRequestRevoked
	}
	for _, req := range []*pb.ComputeReadRequest{redisGetPlan([]byte("other:k")), redisGetPlan([]byte("cache:k"))} {
		req.Probes[0].Key = []byte("!txn|")
		response, err := server.Project(t.Context(), req)
		require.Nil(t, response)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
}

func TestComputeProjectionLimits(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:large")
	plan := redisGetPlan(key)
	for range cap(server.slots) {
		server.slots <- struct{}{}
	}
	reply, err := server.Project(t.Context(), plan)
	require.Nil(t, reply)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	<-server.slots
	require.NoError(t, st.PutAt(t.Context(), redisStrKey(key), make([]byte, ComputeMaxReplyBytes), 1, 0))
	reply, err = server.Project(t.Context(), plan)
	require.Nil(t, reply)
	require.Equal(t, codes.OutOfRange, status.Code(err))
	require.Zero(t, server.tracker.Oldest())
}

func TestComputeBoundsDiscardedValues(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:budget")
	// Both reads fit on their own. The HLL probe only returns presence,
	// so the response-size check alone cannot enforce the read budget.
	value := make([]byte, ComputeMaxReplyBytes/2+1)
	require.NoError(t, st.PutAt(t.Context(), redisTTLKey(key), value, 1, 0))
	require.NoError(t, st.PutAt(t.Context(), redisHLLKey(key), value, 2, 0))
	reply, err := server.Project(t.Context(), redisGetPlan(key))
	require.Nil(t, reply)
	require.Equal(t, codes.OutOfRange, status.Code(err))
	require.Zero(t, server.tracker.Oldest())
}

func TestComputeForwardedReadBudget(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	for _, key := range []string{"a", "b"} {
		require.NoError(t, st.PutAt(t.Context(), []byte(key), []byte("abc"), 1, 0))
	}
	addr := grpctest.Serve(t, func(server *grpc.Server) {
		pb.RegisterRawKVServer(server, NewGRPCServer(st, newLocalAdapterCoordinator(st)))
	})
	follower := kv.NewLeaderRoutedStore(st, &stubAdapterCoordinator{leaderSet: true, raftLeader: addr})
	t.Cleanup(func() { require.NoError(t, follower.Close()) })
	ctx := store.WithReadByteBudget(t.Context(), 10)
	got, err := follower.GetAt(ctx, []byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got))
	require.Equal(t, 7, store.ReadBudgetFromContext(ctx).Remaining())
	rows, err := follower.ScanAt(ctx, []byte("a"), nil, 2, 1)
	require.ErrorIs(t, err, store.ErrReadBudgetExceeded)
	require.Empty(t, rows)
	rows, err = follower.ScanAt(store.WithReadByteBudget(t.Context(), 8), []byte("a"), nil, 2, 1)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	got, err = follower.GetAt(store.WithReadByteBudget(t.Context(), 2), []byte("b"), 1)
	require.ErrorIs(t, err, store.ErrReadBudgetExceeded)
	require.Nil(t, got)
	rows, err = follower.ScanAt(t.Context(), []byte("a"), nil, 2, 1)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}

// Model a presence proof that has to materialize a record before deciding
// whether the logical owner has a version. Generation reads do this even
// when an ordinary RawGet returns no visible value.
type computePresenceStore struct{ store.MVCCStore }

func (s computePresenceStore) VersionExistsAtOrBefore(ctx context.Context, _ []byte, ts uint64) (bool, error) {
	_, err := s.GetAt(ctx, []byte("proof"), ts)
	return false, err
}

func TestComputeForwardedPresenceBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, []byte("m"), 1)
	routes.UpdateRoute([]byte("m"), nil, 2)
	primary, replica, legacy := store.NewMVCCStore(), store.NewMVCCStore(), store.NewMVCCStore()
	for _, st := range []store.MVCCStore{primary, replica, legacy} {
		t.Cleanup(func() { require.NoError(t, st.Close()) })
	}
	key := store.HashMetaKey([]byte("zebra"))
	require.NoError(t, primary.PutAt(ctx, []byte("proof"), []byte("abc"), 1, 0))
	require.NoError(t, legacy.PutAt(ctx, key, []byte("old"), 1, 0))
	leader := kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{2: {Store: computePresenceStore{primary}}})
	t.Cleanup(func() { require.NoError(t, leader.Close()) })
	addr := grpctest.Serve(t, func(server *grpc.Server) {
		pb.RegisterRawKVServer(server, NewGRPCServer(leader, newLocalAdapterCoordinator(primary)))
	})
	engine := &casRPCFollower{leader: raftengine.LeaderInfo{ID: "owner", Address: addr}}
	shards := kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{
		1: {Store: legacy}, 2: {Store: replica, Engine: engine},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	got, err := shards.GetAt(ctx, key, 1)
	require.NoError(t, err)
	require.Equal(t, "old", string(got))
	limited := store.WithReadByteBudget(ctx, 6)
	got, err = shards.GetAt(limited, key, 1)
	require.NoError(t, err)
	require.Equal(t, "old", string(got))
	require.Zero(t, store.ReadBudgetFromContext(limited).Remaining())
	for _, limit := range []int{2, 5} {
		got, err = shards.GetAt(store.WithReadByteBudget(ctx, limit), key, 1)
		require.ErrorIs(t, err, store.ErrReadBudgetExceeded)
		require.Nil(t, got)
	}
}

func TestComputeRejectsTruncatedDeltas(t *testing.T) {
	t.Parallel()
	server, st, _ := computeFixture(t)
	key := []byte("cache:deltas")
	value := store.MarshalSetMetaDelta(store.SetMetaDelta{LenDelta: 1})
	for seq := range store.MaxDeltaScanLimit + 1 {
		require.NoError(t, st.PutAt(t.Context(), store.SetMetaDeltaKey(key, 1, uint32(seq)), value, 1, 0))
	}
	plan := redisGetPlan(key)
	reply, err := server.Project(t.Context(), plan)
	require.Nil(t, reply)
	require.Equal(t, codes.OutOfRange, status.Code(err))
	require.Zero(t, server.tracker.Oldest())
	// A visible member proves existence without materializing any deltas
	// or sending private member bytes to compute.
	require.NoError(t, st.PutAt(t.Context(), store.SetMemberKey(key, []byte("secret")), []byte("contents"), 2, 0))
	reply, err = server.Project(t.Context(), plan)
	require.NoError(t, err)
	for i, probe := range plan.Probes {
		if probe.Kind == pb.ComputeProbe_PREFIX_EXISTS || probe.Kind == pb.ComputeProbe_PREFIX_VALUES {
			require.Empty(t, reply.Results[i].Values)
		}
	}
}
