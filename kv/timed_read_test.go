package kv

import (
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
