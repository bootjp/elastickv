package store

import (
	"context"
	"testing"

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
