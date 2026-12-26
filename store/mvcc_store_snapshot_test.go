package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCStore_SnapshotRestoreRoundTrip(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		ctx := context.Background()
		src := newStore(t)
		require.NoError(t, src.PutAt(ctx, []byte("k1"), []byte("v1"), 10, 0))
		require.NoError(t, src.PutAt(ctx, []byte("k2"), []byte("v2"), 20, 0))

		snap, err := src.Snapshot()
		require.NoError(t, err)
		defer func() { require.NoError(t, snap.Close()) }()

		raw := snapshotBytes(t, snap)

		// Mutate source after snapshot so restore must reflect snapshot point-in-time.
		require.NoError(t, src.PutAt(ctx, []byte("k1"), []byte("v3"), 30, 0))

		dst := newStore(t)
		require.NoError(t, dst.Restore(bytes.NewReader(raw)))
		require.Equal(t, uint64(20), dst.LastCommitTS())

		v, err := dst.GetAt(ctx, []byte("k1"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("v1"), v)

		v, err = dst.GetAt(ctx, []byte("k2"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("v2"), v)
	})
}

func TestMVCCStore_SnapshotRestoreMaxStoredKey(t *testing.T) {
	t.Parallel()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		ctx := context.Background()
		src := newStore(t)
		key := bytes.Repeat([]byte("k"), MaxSnapshotStoredKeySize)
		require.NoError(t, src.PutAt(ctx, key, []byte("v"), 10, 0))

		snap, err := src.Snapshot()
		require.NoError(t, err)
		defer func() { require.NoError(t, snap.Close()) }()
		raw := snapshotBytes(t, snap)

		dst := newStore(t)
		require.NoError(t, dst.Restore(bytes.NewReader(raw)))

		got, err := dst.GetAt(ctx, key, 10)
		require.NoError(t, err)
		require.Equal(t, []byte("v"), got)
	})
}

func TestMVCCStore_RestoreRejectsInvalidChecksum(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v"), 10, 0))

	snap, err := st.Snapshot()
	require.NoError(t, err)
	defer snap.Close()

	raw := snapshotBytes(t, snap)
	require.NotEmpty(t, raw)
	raw[len(raw)-1] ^= 0xFF

	// Always use the streaming MVCC payload; Pebble Snapshot normally emits
	// its native format, which has a different restore path.
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		require.ErrorIs(t, newStore(t).Restore(bytes.NewReader(raw)), ErrInvalidChecksum)
	})
}

func TestMemoryMVCCRestoreRejectsUnsortedHistory(t *testing.T) {
	t.Parallel()
	// Produce a snapshot with a valid checksum but a decreasing timestamp.
	src := newTestMVCCStore(t)
	src.tree.ReplaceOrInsert([]byte("bad"), []VersionedValue{{TS: 3}, {TS: 1}})
	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()

	dst := newTestMVCCStore(t)
	ctx := t.Context()
	require.NoError(t, dst.PutAt(ctx, []byte("existing"), []byte("value"), 10, 0))
	require.ErrorContains(t, dst.Restore(bytes.NewReader(snapshotBytes(t, snap))), "out-of-order versions")
	value, err := dst.GetAt(ctx, []byte("existing"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)
	require.Equal(t, uint64(10), dst.LastCommitTS())
}

func TestMVCCStore_RestoreClearsMigrationMetadata(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)
	promoter, ok := any(st).(MigrationPromoter)
	require.True(t, ok)
	stateReader, ok := any(st).(MigrationPromotionStateReader)
	require.True(t, ok)

	prefix := []byte("stage|")
	stage := func(raw string) []byte {
		return append([]byte("stage|"), []byte(raw)...)
	}
	targetKey := func(staged []byte) ([]byte, bool) {
		return bytes.TrimPrefix(staged, prefix), bytes.HasPrefix(staged, prefix)
	}

	require.NoError(t, st.PutAt(ctx, []byte("base"), []byte("v1"), 10, 0))

	snap, err := st.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	raw := snapshotBytes(t, snap)

	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("stale"),
		Versions:  []MVCCVersion{{Key: []byte("imported"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)
	floor, err := st.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(50), floor)

	require.NoError(t, st.PutAt(ctx, stage("stale"), []byte("old"), 70, 0))
	promoted, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       7,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, promoted.Done)
	state, ok, err := stateReader.MigrationPromotionState(ctx, 7)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, state.Done)

	require.NoError(t, st.Restore(bytes.NewReader(raw)))
	floor, err = st.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Zero(t, floor)
	_, ok, err = stateReader.MigrationPromotionState(ctx, 7)
	require.NoError(t, err)
	require.False(t, ok)
	_, err = st.GetAt(ctx, []byte("imported"), 50)
	require.ErrorIs(t, err, ErrKeyNotFound)

	require.NoError(t, st.PutAt(ctx, stage("fresh"), []byte("new"), 80, 0))
	promoted, err = promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       7,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, promoted.Done)
	require.Equal(t, uint64(1), promoted.PromotedRows)
	got, err := st.GetAt(ctx, []byte("fresh"), 80)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got)

	res, err := st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("fresh"),
		Versions:  []MVCCVersion{{Key: []byte("imported"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)
	require.False(t, res.Duplicate)
	require.Equal(t, []byte("fresh"), res.AckedCursor)
}

func TestMVCCStore_SnapshotRestorePreservesMigrationMetadata(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)
	res, err := st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("snap-cursor"),
		Versions:  []MVCCVersion{{Key: []byte("imported"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)
	require.False(t, res.Duplicate)
	require.Equal(t, uint64(50), res.MaxImportedTS)

	snap, err := st.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	raw := snapshotBytes(t, snap)

	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  2,
		Cursor:    []byte("post-snapshot-cursor"),
		Versions:  []MVCCVersion{{Key: []byte("post-snapshot"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)

	require.NoError(t, st.Restore(bytes.NewReader(raw)))
	floor, err := st.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(50), floor)

	_, err = st.GetAt(ctx, []byte("post-snapshot"), 60)
	require.ErrorIs(t, err, ErrKeyNotFound)

	res, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("ignored"),
		Versions:  []MVCCVersion{{Key: []byte("duplicate"), CommitTS: 70, Value: []byte("v70")}},
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("snap-cursor"), res.AckedCursor)
	_, err = st.GetAt(ctx, []byte("duplicate"), 70)
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestMVCCStore_SnapshotRestorePreservesMigrationPromotionState(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)
	promoter, ok := any(st).(MigrationPromoter)
	require.True(t, ok)
	stateReader, ok := any(st).(MigrationPromotionStateReader)
	require.True(t, ok)

	prefix := []byte("stage|")
	targetKey := func(staged []byte) ([]byte, bool) {
		return bytes.TrimPrefix(staged, prefix), bytes.HasPrefix(staged, prefix)
	}
	require.NoError(t, st.PutAt(ctx, []byte("stage|a"), []byte("va"), 100, 0))
	require.NoError(t, st.PutAt(ctx, []byte("stage|b"), []byte("vb"), 110, 0))

	first, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       11,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 1,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.False(t, first.Done)
	require.Equal(t, uint64(1), first.TotalPromotedRows)
	require.Equal(t, uint64(100), first.MaxPromotedTS)

	snap, err := st.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	raw := snapshotBytes(t, snap)

	rest, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       11,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, rest.Done)
	require.Equal(t, uint64(2), rest.TotalPromotedRows)

	require.NoError(t, st.Restore(bytes.NewReader(raw)))
	state, ok, err := stateReader.MigrationPromotionState(ctx, 11)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, state.Done)
	require.Equal(t, first.NextCursor, state.Cursor)
	require.Equal(t, uint64(1), state.PromotedRows)
	require.Equal(t, uint64(100), state.MaxPromotedTS)

	restored, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       11,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, restored.Done)
	require.Equal(t, uint64(1), restored.PromotedRows)
	require.Equal(t, uint64(2), restored.TotalPromotedRows)
	require.Equal(t, uint64(110), restored.MaxPromotedTS)
}

func TestMVCCStore_ApplyMutations_WriteConflict(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v1"), 20, 0))

	err := st.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: []byte("k"), Value: []byte("v2")},
	}, nil, 10, 30)
	require.ErrorIs(t, err, ErrWriteConflict)
}

func TestMVCCStore_ApplyMutations_UnknownOp(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := newTestMVCCStore(t)

	err := st.ApplyMutations(ctx, []*KVPairMutation{
		{Op: OpType(99), Key: []byte("k"), Value: []byte("v")},
	}, nil, 10, 20)
	require.ErrorIs(t, err, ErrUnknownOp)
}

func snapshotBytes(t *testing.T, snap Snapshot) []byte {
	t.Helper()

	var buf bytes.Buffer
	_, err := snap.WriteTo(&buf)
	require.NoError(t, err)
	return buf.Bytes()
}

func TestMVCCStore_SnapshotRestorePreservesTargetReadiness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := newTestMVCCStore(t)

	stale := TargetStagedReadinessState{
		JobID:                  8,
		RouteStart:             []byte("old"),
		RouteEnd:               []byte("oldz"),
		ExpectedCutoverVersion: 1,
		MigrationJobID:         8,
		MinWriteTSExclusive:    80,
		Armed:                  true,
	}
	require.NoError(t, src.ApplyTargetStagedReadiness(ctx, stale))

	snapState := TargetStagedReadinessState{
		JobID:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 12,
		MigrationJobID:         9,
		MinWriteTSExclusive:    100,
		Armed:                  true,
	}
	require.NoError(t, src.ApplyTargetStagedReadiness(ctx, snapState))

	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	raw := snapshotBytes(t, snap)
	require.Equal(t, mvccSnapshotVersionV4, binary.LittleEndian.Uint32(raw[len(mvccSnapshotMagic):]))

	dst := newTestMVCCStore(t)
	require.NoError(t, dst.ApplyTargetStagedReadiness(ctx, TargetStagedReadinessState{
		JobID:                  77,
		RouteStart:             []byte("dst-only"),
		RouteEnd:               []byte("dst-z"),
		ExpectedCutoverVersion: 2,
		MigrationJobID:         77,
		MinWriteTSExclusive:    700,
		Armed:                  true,
	}))

	require.NoError(t, dst.Restore(bytes.NewReader(raw)))
	states, err := dst.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []TargetStagedReadinessState{stale, snapState}, states)

	states[0].RouteStart[0] = 'x'
	states, err = dst.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), states[0].RouteStart)
}

func TestMVCCStore_SnapshotRestorePreservesMigrationImportMetadata(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := newTestMVCCStore(t)
	res, err := src.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("c1"),
		Versions:  []MVCCVersion{{Key: []byte("snapshotted"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)
	require.False(t, res.Duplicate)

	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	raw := snapshotBytes(t, snap)
	require.Equal(t, mvccSnapshotVersionV2, binary.LittleEndian.Uint32(raw[len(mvccSnapshotMagic):]))

	dst := newTestMVCCStore(t)
	require.NoError(t, dst.Restore(bytes.NewReader(raw)))
	val, err := dst.GetAt(ctx, []byte("snapshotted"), 50)
	require.NoError(t, err)
	require.Equal(t, []byte("v50"), val)
	floor, err := dst.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(50), floor)
	present, err := dst.MigrationImportMetadataPresent(ctx, 7)
	require.NoError(t, err)
	require.True(t, present)

	res, err = dst.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("fresh"),
		Versions:  []MVCCVersion{{Key: []byte("fresh"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("c1"), res.AckedCursor)
	_, err = dst.GetAt(ctx, []byte("fresh"), 60)
	require.ErrorIs(t, err, ErrKeyNotFound)

	res, err = dst.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  2,
		Cursor:    []byte("c2"),
		Versions:  []MVCCVersion{{Key: []byte("fresh"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)
	require.False(t, res.Duplicate)
	require.Equal(t, []byte("c2"), res.AckedCursor)
	val, err = dst.GetAt(ctx, []byte("fresh"), 60)
	require.NoError(t, err)
	require.Equal(t, []byte("v60"), val)
}
