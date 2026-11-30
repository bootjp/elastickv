package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type promotingRawEngine struct {
	*testEngine
	stateChecks atomic.Int32
}

func (e *promotingRawEngine) State() raftengine.State {
	if e.stateChecks.Add(1) == 1 {
		return raftengine.StateFollower
	}
	return raftengine.StateLeader
}

func TestShardedRawWriteStampsAfterFollowerPromotion(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &promotingRawEngine{testEngine: newStubLeaderEngine()}
	proposed := make(chan []byte, 1)
	engine.ProposeFunc = func(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
		proposed <- append([]byte(nil), data...)
		return &raftengine.ProposalResult{CommitIndex: 1}, nil
	}
	group := &ShardGroup{Engine: engine, Store: st}
	proxy := NewLeaderProxyForShardGroup(group)
	t.Cleanup(proxy.tm.Close)
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(20 * time.Second).UnixMilli())
	coord := NewShardedCoordinator(distribution.NewEngine(), map[uint64]*ShardGroup{1: group}, 1, clock, st)
	// The first leadership check happens before the proxy selects its path.
	engine.stateChecks.Store(0)
	txn := &leaseRefreshingTxn{inner: proxy, g: group, coord: coord, groupID: 1}
	req := &pb.Request{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}}}
	_, err := txn.commitAdmitted(t.Context(), []*pb.Request{req})
	require.NoError(t, err)
	require.Greater(t, engine.stateChecks.Load(), int32(1))
	logs, err := decodeRaftRequests(<-proposed)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotZero(t, logs[0].Ts, "the promoted leader must stamp before proposing")
}

func TestShardedRawWriteChecksFloorAfterFollowerPromotion(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &promotingRawEngine{testEngine: newStubLeaderEngine()}
	var proposals atomic.Int32
	engine.ProposeFunc = func(context.Context, []byte) (*raftengine.ProposalResult, error) {
		proposals.Add(1)
		return &raftengine.ProposalResult{CommitIndex: 1}, nil
	}
	group := &ShardGroup{Engine: engine, Store: st}
	proxy := NewLeaderProxyForShardGroup(group)
	t.Cleanup(proxy.tm.Close)
	coord := NewShardedCoordinator(newMigrationFloorEngine(t, testTSOInitialBase),
		map[uint64]*ShardGroup{1: group}, 1, NewHLC(), st).
		WithTSOAllocator(&fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true})
	engine.stateChecks.Store(0)
	txn := &leaseRefreshingTxn{inner: proxy, g: group, coord: coord, groupID: 1}
	req := &pb.Request{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("z"), Value: []byte("v")}}}
	_, err := txn.commitAdmitted(t.Context(), []*pb.Request{req})
	require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
	require.Zero(t, proposals.Load(), "write below the route floor must not reach Raft")
}

func TestShardedRawRequestLeavesTimestampForGroupLeader(t *testing.T) {
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{{
			RouteID: 1, Start: []byte("a"), End: []byte("z"), GroupID: 1,
			State: distribution.RouteStateActive,
		}},
	}))
	st := store.NewMVCCStore()
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()
	groups := map[uint64]*ShardGroup{1: {Store: st}}
	ceiling := time.Now().UnixMilli()
	leaderClock := NewHLC()
	leaderClock.SetPhysicalCeiling(ceiling + 20_000)
	leader := NewShardedCoordinator(engine, groups, 1, leaderClock, st)
	previous := &pb.Request{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("3")}}}
	require.NoError(t, leader.stampRawRequestTimestamps(ctx, []*pb.Request{previous}))
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, applyFSMRequest(t, fsm, previous))

	// The resumed ingress node still has its older physical ceiling.
	ingressClock := NewHLC()
	ingressClock.SetPhysicalCeiling(ceiling + 10_000)
	ingress := NewShardedCoordinator(engine, groups, 1, ingressClock, st)
	logs, routedGroups, err := ingress.rawLogsWithGroups(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("k"), Value: []byte("4")}},
	})
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, routedGroups)
	require.Len(t, logs, 1)
	require.Zero(t, logs[0].Ts, "only the data-group leader may stamp a raw request")

	require.NoError(t, leader.stampRawRequestTimestamps(ctx, logs))
	require.Greater(t, logs[0].Ts, previous.Ts)
	require.NoError(t, applyFSMRequest(t, fsm, logs[0]))
	value, err := st.GetAt(ctx, []byte("k"), st.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, "4", string(value))
}
