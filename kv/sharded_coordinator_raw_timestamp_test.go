package kv

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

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
