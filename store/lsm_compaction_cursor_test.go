package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func persistedCompactionCursor(t *testing.T, st MVCCStore, through uint64) pebbleCompactionCursor {
	t.Helper()
	ps, ok := st.(*pebbleStore)
	require.True(t, ok)
	snapshot := ps.db.NewSnapshot()
	defer snapshot.Close()
	cursor, err := ps.keys.readCompactionCursor(snapshot, through)
	require.NoError(t, err)
	return cursor
}

func TestPebbleStore_CompactResumesWithinVersionRunAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()

	key := []byte("key")
	for ts := uint64(1); ts <= 40; ts++ {
		require.NoError(t, st.PutAt(ctx, key, []byte{byte(ts)}, ts, 0))
	}
	const floor = 35
	var previous []byte
	var finished bool
	for attempt := 0; attempt < 12; attempt++ {
		slice := &cancelAfterErrCallsContext{Context: ctx, maxNilErrCalls: 8}
		err := st.Compact(slice, floor)
		if err == nil {
			finished = true
			break
		}
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, requirePebbleRetentionController(t, st).MinRetainedTS())
		cursor := persistedCompactionCursor(t, st, floor)
		require.Positive(t, bytes.Compare(cursor.position, previous))
		previous = cursor.position

		require.NoError(t, st.Close())
		st, err = NewPebbleStore(dir)
		require.NoError(t, err)
		require.Zero(t, requirePebbleRetentionController(t, st).MinRetainedTS())
		require.Equal(t, cursor, persistedCompactionCursor(t, st, floor))
		val, err := st.GetAt(ctx, key, floor)
		require.NoError(t, err)
		require.Equal(t, []byte{floor}, val)
		_, err = st.GetAt(ctx, key, floor-1)
		require.ErrorIs(t, err, ErrReadTSCompacted)
	}
	require.True(t, finished, "the same short budget must eventually complete")
	require.Equal(t, uint64(floor), requirePebbleRetentionController(t, st).MinRetainedTS())
	require.Empty(t, persistedCompactionCursor(t, st, floor).position)
	require.Equal(t, 6, countPebbleVersions(t, st))
}

func TestPebbleStore_CompactResumedAnchorRemoved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer st.Close()

	key := []byte("key")
	for ts := uint64(1); ts <= 20; ts++ {
		require.NoError(t, st.PutAt(ctx, key, []byte{byte(ts)}, ts, 0))
	}
	const floor = 20
	slice := &cancelAfterErrCallsContext{Context: ctx, maxNilErrCalls: 5}
	require.ErrorIs(t, st.Compact(slice, floor), context.Canceled)
	cursor := persistedCompactionCursor(t, st, floor)
	require.Equal(t, pebbleMemComparableKeys.point(key, floor), cursor.anchor)
	_, nextTS := decodeKeyView(cursor.position)
	// Simulate another maintenance operation physically retiring the anchor.
	ps, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, ps.db.Delete(cursor.anchor, pebble.Sync))

	require.NoError(t, st.Compact(ctx, floor))
	value, err := st.GetAt(ctx, key, floor)
	require.NoError(t, err)
	require.Equal(t, []byte{byte(nextTS)}, value)
	require.Equal(t, 1, countPebbleVersions(t, st))
}

func TestPebbleStore_CompactionCursorIsLocalToSnapshotSource(t *testing.T) {
	for _, format := range []string{"native"} {
		t.Run(format, func(t *testing.T) {
			ctx := context.Background()
			source, err := NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			defer source.Close()
			dest, err := NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			defer dest.Close()

			key := []byte("key")
			for ts := uint64(1); ts <= 20; ts++ {
				require.NoError(t, source.PutAt(ctx, key, []byte{byte(ts)}, ts, 0))
			}
			const floor = 20
			slice := &cancelAfterErrCallsContext{Context: ctx, maxNilErrCalls: 5}
			require.ErrorIs(t, source.Compact(slice, floor), context.Canceled)
			require.NotEmpty(t, persistedCompactionCursor(t, source, floor).position)

			snapshot, err := source.Snapshot()
			require.NoError(t, err)
			var encoded bytes.Buffer
			_, err = snapshot.WriteTo(&encoded)
			require.NoError(t, err)
			require.NoError(t, snapshot.Close())
			require.NoError(t, dest.Restore(&encoded))

			require.Empty(t, persistedCompactionCursor(t, dest, floor).position)
			require.Zero(t, requirePebbleRetentionController(t, dest).MinRetainedTS())
			_, err = dest.GetAt(ctx, key, floor-1)
			require.ErrorIs(t, err, ErrReadTSCompacted)
			require.NoError(t, dest.Compact(ctx, floor))
			require.Equal(t, uint64(floor), requirePebbleRetentionController(t, dest).MinRetainedTS())
			require.Equal(t, 1, countPebbleVersions(t, dest))
		})
	}
}

func TestPebbleStore_CompactCheckpointsBeforeAnyDeletes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer st.Close()

	for i := byte(1); i <= 12; i++ {
		require.NoError(t, st.PutAt(ctx, []byte{i}, []byte("new"), 30, 0))
	}
	for ts := uint64(1); ts <= 3; ts++ {
		require.NoError(t, st.PutAt(ctx, []byte("z"), []byte{byte(ts)}, ts, 0))
	}
	const floor = 10
	for range 2 {
		slice := &cancelAfterErrCallsContext{Context: ctx, maxNilErrCalls: 4}
		require.ErrorIs(t, st.Compact(slice, floor), context.Canceled)
		require.Zero(t, requirePebbleRetentionController(t, st).MinRetainedTS())
		require.NotEmpty(t, persistedCompactionCursor(t, st, floor).position)
		require.Equal(t, 15, countPebbleVersions(t, st))
	}
	require.NoError(t, st.Compact(ctx, floor))
	require.Equal(t, uint64(floor), requirePebbleRetentionController(t, st).MinRetainedTS())
	require.Equal(t, 13, countPebbleVersions(t, st))
}

func TestPebbleStore_CompactPhysicalScanLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()

	key := []byte("!key")
	for ts := uint64(1); ts <= 40; ts++ {
		require.NoError(t, st.PutAt(ctx, key, []byte{byte(ts)}, ts, 0))
	}
	const floor, limit = 35, 8
	ps, ok := st.(*pebbleStore)
	require.True(t, ok)
	// The two metadata rows sort before all versions in v2.
	require.ErrorIs(t, ps.compact(ctx, floor, limit+2), errCompactionScanLimit)
	cursor := persistedCompactionCursor(t, st, floor)
	require.Equal(t, pebbleMemComparableKeys.point(key, 32), cursor.position)
	require.Equal(t, pebbleMemComparableKeys.point(key, floor), cursor.anchor)
	require.Zero(t, ps.MinRetainedTS())
	require.Equal(t, 38, countPebbleVersions(t, st))

	require.NoError(t, st.Close())
	st, err = NewPebbleStore(dir)
	require.NoError(t, err)
	ps, ok = st.(*pebbleStore)
	require.True(t, ok)
	require.Equal(t, cursor, persistedCompactionCursor(t, st, floor))
	require.ErrorIs(t, ps.compact(ctx, floor, limit), errCompactionScanLimit)
	require.Equal(t, pebbleMemComparableKeys.point(key, 24), persistedCompactionCursor(t, st, floor).position)
	require.Zero(t, ps.MinRetainedTS())
	require.NoError(t, st.Compact(ctx, floor))
	require.Equal(t, uint64(floor), ps.MinRetainedTS())
	require.Empty(t, persistedCompactionCursor(t, st, floor).position)
	require.Equal(t, 6, countPebbleVersions(t, st))
}
