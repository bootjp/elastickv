package store

import (
	"bytes"
	"context"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestGenerationVerificationCacheIsolation(t *testing.T) {
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	s, ok := st.(*pebbleStore)
	require.True(t, ok)
	other, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, other.Close()) })
	otherDB, ok := other.(*pebbleStore)
	require.True(t, ok)

	cache := &s.generationVerification
	key := generationVerificationKey{ownerIndex: 8, catalogVersion: 9}
	pinned := &raftEntryScope{db: s.db, generationRevision: cache.revision.Load()}
	cache.remember(pinned, key)
	require.True(t, cache.contains(pinned, key))
	require.False(t, cache.contains(pinned, generationVerificationKey{ownerIndex: 10, catalogVersion: 11}))
	require.False(t, cache.contains(&raftEntryScope{db: otherDB.db}, key))

	require.NoError(t, s.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		return stageV4Metadata(ctx, s, []byte("migration-v4/test"), []byte("update"))
	}))
	require.False(t, cache.contains(pinned, key))
	cache.remember(pinned, key)
	require.False(t, cache.contains(pinned, key), "a pinned read cannot republish a stale verification")
	fresh := &raftEntryScope{db: s.db, generationRevision: cache.revision.Load()}
	require.False(t, cache.contains(fresh, key))
	cache.remember(fresh, key)
	require.True(t, cache.contains(fresh, key))
}

func TestGenerationVerificationCacheAfterSnapshotRestore(t *testing.T) {
	ctx := t.Context()
	st := openSSTSnapshotTestStore(t, t.TempDir())
	source := openSSTSnapshotTestStore(t, t.TempDir())
	require.NoError(t, st.SetDurableAppliedIndex(8))
	require.NoError(t, source.SetDurableAppliedIndex(8))
	cache := &st.generationVerification
	key := generationVerificationKey{ownerIndex: 8, catalogVersion: 9}
	pinned, err := st.pinGeneration(ctx)
	require.NoError(t, err)
	cache.remember(pinned, key)
	hit := cache.contains(pinned, key)
	err = pinned.generationSnapshot.Close()
	st.dbMu.RUnlock()
	require.NoError(t, err)
	require.True(t, hit)

	raw, snapshot := snapshotBytesForTest(t, source)
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	require.NoError(t, st.Restore(bytes.NewReader(raw)))
	restored, err := st.pinGeneration(ctx)
	require.NoError(t, err)
	defer st.dbMu.RUnlock()
	defer func() { require.NoError(t, restored.generationSnapshot.Close()) }()
	require.Equal(t, pinned.appliedIndex, restored.appliedIndex)
	require.NotSame(t, pinned.db, restored.db)
	require.False(t, cache.contains(restored, key))
}

func TestGenerationVerificationRequiresProjectedAbsenceMarker(t *testing.T) {
	event := &v4.Event{Kind: v4.Absent, OriginalTS: 10}
	require.False(t, matchesGenerationEvent(VersionedValue{}, ErrKeyNotFound, event))
	require.True(t, matchesGenerationEvent(VersionedValue{TS: 10}, errProjectedGenerationAbsence, event))
}
