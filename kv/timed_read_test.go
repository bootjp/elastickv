package kv

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestTimedSnapshotReadCapability(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	shards := NewShardStore(f.shards.engine, f.groups)
	coord := clockDuringRead{NewShardedCoordinator(shards.engine, f.groups, 1, NewHLC(), shards), time.Now}
	require.NoError(t, f.onePhase(t, 1, 1, 100, "a", "before"))
	tracker := NewActiveTimestampTracker()
	defer tracker.Close()
	r := NewReadRequest(t.Context(), coord, shards, tracker)
	defer r.Close()
	timed, err := BeginTimedReadTimestamp(r.Context(), coord, shards, "compute read")
	require.NoError(t, err)
	snapshot := timed.ReadSnapshot()
	require.Equal(t, timed.Timestamp(), tracker.Oldest())
	value, err := r.Get(r.Context(), snapshot, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, []byte("before"), value)
	other := NewReadRequest(t.Context(), coord, shards, nil)
	defer other.Close()
	_, err = other.Get(other.Context(), snapshot, []byte("a"))
	require.ErrorIs(t, err, ErrReadSnapshotScope)
	r.Close()
	require.Zero(t, tracker.Oldest())
	_, err = r.Get(r.Context(), snapshot, []byte("a"))
	require.ErrorIs(t, err, ErrReadRequestClosed)
}

func TestTimedSnapshotSingleGroupValidation(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	groups := map[uint64]*ShardGroup{1: f.groups[1]}
	shards := NewShardStore(distribution.NewEngineWithDefaultRoute(), groups)
	coord := clockDuringRead{NewShardedCoordinator(shards.engine, groups, 1, NewHLC(), shards), time.Now}
	r := NewReadRequest(t.Context(), coord, shards, nil)
	defer r.Close()
	snap, err := BeginTimedReadTimestamp(r.Context(), coord, shards, "single group")
	require.NoError(t, err)
	require.NoError(t, snap.ValidateAllGroups(r.Context()))
	require.NoError(t, f.onePhase(t, 1, 1, 100, "a", "new"))
	require.NoError(t, snap.Validate(r.Context()), "a local script retains its original single-group contract")
	require.ErrorIs(t, snap.ValidateAllGroups(r.Context()), store.ErrWriteConflict)
}

type timedDispatchRecorder struct {
	clockDuringRead
	seen *OperationGroup[OP]
}

func (c *timedDispatchRecorder) Dispatch(_ context.Context, op *OperationGroup[OP]) (*CoordinateResponse, error) {
	c.seen = op
	return &CoordinateResponse{}, nil
}

func TestTimedSnapshotSingleGroupMutationRoute(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	groups := map[uint64]*ShardGroup{1: f.groups[1]}
	routes := distribution.NewEngineWithDefaultRoute()
	shards := NewShardStore(routes, groups)
	coord := &timedDispatchRecorder{clockDuringRead: clockDuringRead{
		NewShardedCoordinator(routes, groups, 1, NewHLC(), shards), time.Now,
	}}
	for _, version := range []uint64{0, 1} {
		read := NewReadRequest(t.Context(), coord, shards, nil)
		defer read.Close()
		snap, err := BeginTimedReadTimestamp(read.Context(), coord, shards, "lua")
		require.NoError(t, err)
		require.EqualValues(t, 1, snap.Timestamp(), "empty group")
		op := &OperationGroup[OP]{IsTxn: true, StartTS: snap.Timestamp(),
			ReadKeys: [][]byte{[]byte("a")}, Elems: []*Elem[OP]{{Op: Put, Key: []byte("a")}}}
		_, err = snap.Dispatch(read.Context(), coord, op)
		require.NoError(t, err)
		require.NotNil(t, coord.seen)
		require.Equal(t, snap.Timestamp(), coord.seen.StartTS)
		require.Equal(t, EncodeObservedRouteVersion(version), coord.seen.ObservedRouteVersion)
		require.Zero(t, op.ObservedRouteVersion)

		coord.seen = nil
		op.ObservedRouteVersion = version + 1
		_, err = snap.Dispatch(read.Context(), coord, op)
		require.ErrorIs(t, err, ErrReadSnapshotScope)
		require.Nil(t, coord.seen)
		op.ObservedRouteVersion = 0
		require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{
			Version: version + 1,
			Routes:  []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}},
		}))
		_, err = snap.Dispatch(read.Context(), coord, op)
		require.ErrorIs(t, err, store.ErrWriteConflict)
		require.Nil(t, coord.seen)
	}
}

type scriptedTimedStore struct {
	store.MVCCStore
	remaining [][]timedReadPosition
}

func (s *scriptedTimedStore) timedReadPositions(context.Context) ([]timedReadPosition, error) {
	if len(s.remaining) == 0 {
		return nil, ErrLeaderNotFound
	}
	positions := s.remaining[0]
	s.remaining = s.remaining[1:]
	return positions, nil
}

func TestTimedSnapshotResampleLimits(t *testing.T) {
	t.Parallel()
	first := []timedReadPosition{{1, 5, 100}, {2, 3, 50}}
	moved := []timedReadPosition{{1, 5, 100}, {2, 4, 50}}
	later := []timedReadPosition{{1, 6, 100}, {2, 4, 50}}
	for _, tc := range []struct {
		name      string
		positions [][]timedReadPosition
		samples   int
		wantErr   error
	}{
		{"stable", [][]timedReadPosition{first, first}, 1, nil},
		{"one advance", [][]timedReadPosition{first, moved, moved}, 2, nil},
		{"two advances", [][]timedReadPosition{first, moved, later}, 2, store.ErrWriteConflict},
		{"lower group write", [][]timedReadPosition{first, {{1, 5, 100}, {2, 4, 51}}}, 1, store.ErrWriteConflict},
		{"regression", [][]timedReadPosition{first, {{1, 4, 100}, {2, 4, 50}}}, 1, store.ErrWriteConflict},
		{"group order", [][]timedReadPosition{first, {{2, 5, 100}, {1, 4, 50}}}, 1, store.ErrWriteConflict},
		{"group removed", [][]timedReadPosition{first, {{1, 6, 100}}}, 1, store.ErrWriteConflict},
		{"first fence error", nil, 0, ErrLeaderNotFound},
		{"second fence error", [][]timedReadPosition{first}, 1, ErrLeaderNotFound},
		{"third fence error", [][]timedReadPosition{first, moved}, 2, ErrLeaderNotFound},
		{"cancel", [][]timedReadPosition{first, moved}, 1, context.Canceled},
		{"script", [][]timedReadPosition{first, moved}, 1, store.ErrWriteConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			st := &scriptedTimedStore{remaining: tc.positions}
			samples := 0
			coord := clockDuringRead{ShardedCoordinator: &ShardedCoordinator{clock: NewHLC()}, sample: func() time.Time {
				samples++
				if tc.name == "cancel" {
					cancel()
				}
				return time.UnixMilli(int64(samples))
			}}
			r := NewReadRequest(ctx, coord, st, nil)
			defer r.Close()
			begin := BeginTimedReadTimestampWithResample
			if tc.name == "script" {
				begin = BeginTimedReadTimestamp
			}
			snapshot, err := begin(r.Context(), coord, st, "test read")
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.samples, samples)
			if err == nil {
				require.EqualValues(t, tc.samples, snapshot.Instant.UnixMilli())
				require.EqualValues(t, 100, snapshot.Timestamp())
				st.remaining = [][]timedReadPosition{later}
				require.ErrorIs(t, snapshot.ValidateAllGroups(r.Context()), store.ErrWriteConflict)
				require.Equal(t, tc.samples, samples)
			}
		})
	}
}
