package kv

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestTimedOnePhaseRouteZero(t *testing.T) {
	t.Parallel()
	leader := waitRedisFenceGCLeader(t, newRedisFenceGCTestCluster(t), "")
	group := leader.group
	routes := distribution.NewEngineWithDefaultRoute()
	groups := map[uint64]*ShardGroup{1: group}
	shards := NewShardStore(routes, groups)
	coord := &timedDispatchRecorder{clockDuringRead: clockDuringRead{
		NewShardedCoordinator(routes, groups, 1, NewHLC(), shards), time.Now,
	}}
	write := func() error {
		r := NewReadRequest(t.Context(), coord, shards, nil)
		defer r.Close()
		snap, err := BeginTimedReadTimestamp(r.Context(), coord, shards, "version zero")
		require.NoError(t, err)
		_, err = snap.DispatchOnePhase(r.Context(), TimedMutation{
			Elems: []*Elem[OP]{{Op: Del, Key: []byte("k")}},
		})
		return err
	}
	require.ErrorIs(t, write(), ErrTxnAttemptInactive)
	require.Nil(t, coord.seen)
	require.NoError(t, group.activateAttempts(t.Context(), func(context.Context, string) error { return nil }))
	// The recorder returns an empty receipt. It must never confirm a commit.
	require.ErrorIs(t, write(), ErrTransactionOutcomeUnknown)
	require.NotNil(t, coord.seen)
	require.Equal(t, ObservedRouteVersionZero, coord.seen.ObservedRouteVersion)
	require.Empty(t, coord.seen.TxnAttemptID)
	require.Zero(t, coord.seen.CommitTS)
}

type observedOnePhase struct {
	clockDuringRead
	start   uint64
	reroute func(context.Context, *OperationGroup[OP]) context.Context
}

func (c *observedOnePhase) Dispatch(ctx context.Context, op *OperationGroup[OP]) (*CoordinateResponse, error) {
	c.start = op.StartTS
	if c.reroute != nil {
		ctx = c.reroute(ctx, op)
	}
	return c.ShardedCoordinator.Dispatch(ctx, op)
}

func TestTimedOnePhaseUsesParticipantWatermark(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	require.NoError(t, f.onePhase(t, 1, 1, 100, "a", "old"))
	require.NoError(t, f.onePhase(t, 2, 101, 1000, "b", "other"))
	coord := &observedOnePhase{clockDuringRead: clockDuringRead{
		NewShardedCoordinator(f.shards.engine, f.groups, 1, NewHLC(), f.shards), time.Now,
	}}
	r := NewReadRequest(t.Context(), coord, f.shards, nil)
	defer r.Close()
	snap, err := BeginTimedReadTimestamp(r.Context(), coord, f.shards, "write")
	require.NoError(t, err)
	require.EqualValues(t, 1000, snap.Timestamp())

	key := []byte("a")
	resp, err := snap.DispatchOnePhase(r.Context(), TimedMutation{
		ReadKeys: [][]byte{key},
		Elems:    []*Elem[OP]{{Op: Put, Key: key, Value: []byte("new")}},
	})
	require.NoError(t, err)
	require.EqualValues(t, 100, coord.start)
	require.NotZero(t, resp.CommitIndex)
	require.Greater(t, resp.CommitTS, uint64(100))
	got, err := f.stores[1].GetAt(t.Context(), key, resp.CommitTS)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got)
	require.EqualValues(t, 1000, f.stores[2].LastCommitTS())
}

func TestTimedOnePhaseRejectsOtherGroups(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	require.NoError(t, f.shards.engine.ApplySnapshot(distribution.CatalogSnapshot{Version: 2, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, Start: nil, End: []byte("a"), GroupID: 2, State: distribution.RouteStateActive},
		{RouteID: 2, Start: []byte("a"), End: []byte("b"), GroupID: 1, State: distribution.RouteStateActive},
		{RouteID: 3, Start: []byte("b"), GroupID: 2, State: distribution.RouteStateActive},
	}}))
	coord := &timedDispatchRecorder{clockDuringRead: clockDuringRead{NewShardedCoordinator(f.shards.engine, f.groups, 1, NewHLC(), f.shards), time.Now}}
	key := []byte("a")
	for _, tc := range []struct {
		name   string
		read   []byte
		ranges []ReadFenceRange
	}{
		{"foreign point", []byte("b"), nil},
		{"legacy point fallback", store.HashMetaKey(key), nil},
		{"empty range across split", key, []ReadFenceRange{{Start: key, End: []byte("c")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReadRequest(t.Context(), coord, f.shards, nil)
			defer r.Close()
			snap, err := BeginTimedReadTimestamp(r.Context(), coord, f.shards, "mixed")
			require.NoError(t, err)
			_, err = snap.DispatchOnePhase(r.Context(), TimedMutation{ReadKeys: [][]byte{tc.read}, ReadRanges: tc.ranges,
				Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("no")}}})
			require.ErrorIs(t, err, ErrReadSnapshotScope)
			require.Nil(t, coord.seen)
		})
	}
}

func TestTimedOnePhaseRequiresCurrentSnapshot(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	now := time.UnixMilli(1000)
	coord := &timedDispatchRecorder{clockDuringRead: clockDuringRead{
		NewShardedCoordinator(f.shards.engine, f.groups, 1, NewHLC(), f.shards),
		func() time.Time { return now },
	}}
	r := NewReadRequest(t.Context(), coord, f.shards, nil)
	defer r.Close()
	snap, err := BeginTimedReadTimestamp(r.Context(), coord, f.shards, "time")
	require.NoError(t, err)
	op := TimedMutation{
		Elems:       []*Elem[OP]{{Op: Put, Key: []byte("a"), Value: []byte("v")}},
		ValidBefore: time.UnixMilli(1100),
	}
	rejected := func(ctx context.Context) {
		t.Helper()
		_, err := snap.DispatchOnePhase(ctx, op)
		require.ErrorIs(t, err, ErrTimedMutationNotSubmitted)
		require.Nil(t, coord.seen)
	}
	now = time.UnixMilli(1100)
	rejected(r.Context())
	now = time.UnixMilli(999)
	rejected(r.Context())
	now = time.UnixMilli(1001)
	rejected(t.Context())
	require.NoError(t, f.onePhase(t, 1, 1, 100, "a", "concurrent"))
	rejected(r.Context())
	r.Close()
	rejected(r.Context())
}

// Inject a different final grouping after the snapshot checks. The router
// must reject it before allocating a timestamp or proposing to any group.
func TestTimedOnePhaseFinalParticipantGuard(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	const initial = uint64(100)
	require.NoError(t, f.onePhase(t, 1, 1, initial, "a", "original"))
	require.NoError(t, f.onePhase(t, 2, 1, initial, "b", "original"))
	coord := &observedOnePhase{clockDuringRead: clockDuringRead{
		NewShardedCoordinator(f.shards.engine, f.groups, 1, NewHLC(), f.shards), time.Now,
	}}
	for _, tc := range []struct {
		name   string
		change func(context.Context, *OperationGroup[OP]) context.Context
	}{
		{"moved", func(ctx context.Context, op *OperationGroup[OP]) context.Context {
			op.Elems[0].Key = []byte("b")
			return ctx
		}},
		{"second write group", func(ctx context.Context, op *OperationGroup[OP]) context.Context {
			op.Elems = append(op.Elems, &Elem[OP]{Op: Put, Key: []byte("b"), Value: []byte("no")})
			return ctx
		}},
		{"second read group", func(ctx context.Context, op *OperationGroup[OP]) context.Context {
			op.ReadKeys = append(op.ReadKeys, []byte("b"))
			return ctx
		}},
		{"missing leader issuance", func(ctx context.Context, _ *OperationGroup[OP]) context.Context {
			return context.WithValue(ctx, leaderIssuedCommitTSContextKey{}, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord.start = 0
			coord.reroute = tc.change
			r := NewReadRequest(t.Context(), coord, f.shards, nil)
			defer r.Close()
			snap, err := BeginTimedReadTimestamp(r.Context(), coord, f.shards, "participant guard")
			require.NoError(t, err)
			_, err = snap.DispatchOnePhase(r.Context(), TimedMutation{Elems: []*Elem[OP]{{Op: Put, Key: []byte("a"), Value: []byte("no")}}})
			require.ErrorIs(t, err, ErrReadSnapshotScope)
			require.NotErrorIs(t, err, ErrTimedMutationNotSubmitted)
			require.NotZero(t, coord.start)
			for _, st := range f.stores {
				require.Equal(t, initial, st.LastCommitTS())
			}
		})
	}
}
