package kv

import (
	"testing"
	"time"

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
