package kv

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func markedFloorTransfer() error {
	// Match the private etcd engine's checkReadAdmission error shape.
	return errors.WithStack(errors.Mark(errors.New("etcd raft leadership transfer is in progress"),
		raftengine.ErrLeadershipTransferInProgress))
}

func TestFencedFloorReadIndexIdentity(t *testing.T) {
	transfer := raftengine.ErrLeadershipTransferInProgress
	generic := errors.New("read rejected")
	for _, tc := range []struct {
		name     string
		cause    error
		transfer bool
	}{
		{"wrapped sentinel", errors.Wrap(transfer, "read index"), true},
		{"marked transfer", markedFloorTransfer(), true},
		{"same text", errors.New(transfer.Error()), false},
		{"generic", generic, false},
		{"canceled", context.Canceled, false},
		{"deadline", context.DeadlineExceeded, false},
		{"EOF", io.EOF, false},
		{"network", net.ErrClosed, false},
		{"status", status.Error(codes.Aborted, "interrupted"), false},
		{"leadership lost", raftengine.ErrLeadershipLost, false},
		{"unknown", ErrTransactionOutcomeUnknown, false},
		{"unknown marked transfer", errors.Mark(ErrTransactionOutcomeUnknown, transfer), false},
		{"wrapped join", errors.Wrap(stderrors.Join(transfer, generic), "read index"), false},
		{"marked join", errors.Mark(stderrors.Join(generic, io.EOF), transfer), false},
		{"hidden secondary", errors.WithSecondaryError(markedFloorTransfer(), generic), false},
		{"secondary transfer", errors.WithSecondaryError(generic, transfer), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := store.NewMVCCStore()
			engine := &recordingTSOEngine{state: raftengine.StateLeader, readIndex: func(context.Context) (uint64, error) {
				return 0, tc.cause
			}}
			shards := NewShardStore(nil, map[uint64]*ShardGroup{1: {Engine: engine, Store: data}})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })
			require.NoError(t, data.PutAt(t.Context(), []byte("a"), []byte("v"), 42, 0))

			ts, err := shards.GroupCommittedTimestampFloor(t.Context(), 1)
			require.Zero(t, ts)
			require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
			require.Equal(t, tc.transfer, errors.Is(err, transfer))
			if tc.transfer {
				require.True(t, isolatedMutationFailure(err))
			} else {
				require.False(t, errors.Is(err, tc.cause))
				require.False(t, isTransientTSORouteError(err))
			}
			require.Equal(t, codes.Unknown, status.Code(err))
		})
	}
}

func TestFencedFloorFailedGroupReturnsNoProof(t *testing.T) {
	catalog := distribution.NewEngine()
	require.NoError(t, catalog.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
		{RouteID: 2, Start: []byte("m"), GroupID: 2, State: distribution.RouteStateActive},
	}}))
	rejecting := &recordingTSOEngine{state: raftengine.StateLeader, readIndex: func(context.Context) (uint64, error) {
		return 0, markedFloorTransfer()
	}}
	healthy := store.NewMVCCStore()
	shards := NewShardStore(catalog, map[uint64]*ShardGroup{
		1: {Engine: rejecting, Store: store.NewMVCCStore()},
		2: {Engine: &recordingTSOEngine{state: raftengine.StateLeader}, Store: healthy},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	require.NoError(t, healthy.PutAt(t.Context(), []byte("z"), []byte("v"), 99, 0))
	ts, targets, err := shards.CommittedTimestampFloorForKeysWithTargets(t.Context(), [][]byte{[]byte("z")})
	require.NoError(t, err)
	require.Equal(t, uint64(99), ts)
	require.Equal(t, []ReadFenceTarget{{GroupID: 2}}, targets)

	check := func(t *testing.T, ts uint64, err error) {
		t.Helper()
		require.Zero(t, ts)
		require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
		require.True(t, errors.Is(err, raftengine.ErrLeadershipTransferInProgress))
	}
	t.Run("keyed", func(t *testing.T) {
		ts, err := shards.CommittedTimestampFloorForKeys(t.Context(), [][]byte{[]byte("a")})
		check(t, ts, err)
	})
	t.Run("targets", func(t *testing.T) {
		ts, targets, err := shards.CommittedTimestampFloorForKeysWithTargets(t.Context(), [][]byte{[]byte("z"), []byte("a")})
		require.Nil(t, targets)
		check(t, ts, err)
	})
	t.Run("global", func(t *testing.T) {
		ts, err := shards.GlobalCommittedTimestampFloor(t.Context())
		check(t, ts, err)
	})
}

func TestFencedFloorTransferDoesNotRetryTSOReservation(t *testing.T) {
	calls := 0
	dataEngine := &recordingTSOEngine{state: raftengine.StateLeader, readIndex: func(context.Context) (uint64, error) {
		calls++
		if calls == 1 {
			return 0, markedFloorTransfer()
		}
		return 0, errors.New("unexpected second floor call")
	}}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{1: {Engine: dataEngine, Store: store.NewMVCCStore()}})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	clock := NewHLC()
	state := NewTSOStateMachine(clock)
	engine := &recordingTSOEngine{state: raftengine.StateLeader, term: 1}
	local, err := NewRaftTSOAllocator(&ShardGroup{Engine: engine, TSOState: state}, clock, WithTSOCutoverFloorProvider(shards))
	require.NoError(t, err)
	routed, err := NewLeaderRoutedTSOAllocator(local, engine)
	require.NoError(t, err)

	ts, err := routed.Next(t.Context())
	require.Zero(t, ts)
	require.Equal(t, 1, calls)
	require.Empty(t, engine.proposedPayloads())
	require.Zero(t, state.AllocationFloor())
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
	require.False(t, errors.Is(err, raftengine.ErrLeadershipTransferInProgress))
	require.False(t, isTransientTSORouteError(err))
}
