package distribution

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4ActivationFenceCanonicalCatalogBinding(t *testing.T) {
	snap := CatalogSnapshot{Version: 1, ReadTS: 5, Routes: []RouteDescriptor{{RouteID: 1, GroupID: 2}}}
	ids := []V4ActivationGroup{{Group: 2, Cluster: [16]byte{2}}, {Group: 1, Cluster: [16]byte{1}}}
	raw, err := canonicalV4ActivationFence(snap, ids)
	require.NoError(t, err)
	ids[0], ids[1] = ids[1], ids[0]
	snap.ReadTS++
	retry, err := canonicalV4ActivationFence(snap, ids)
	require.NoError(t, err)
	require.Equal(t, raw, retry)
	snap.Version++
	changed, err := canonicalV4ActivationFence(snap, ids)
	require.NoError(t, err)
	require.NotEqual(t, raw, changed)
	snap.Version--
	snap.Routes[0].RouteID++
	changed, err = canonicalV4ActivationFence(snap, ids)
	require.NoError(t, err)
	require.NotEqual(t, raw, changed)
	_, err = canonicalV4ActivationFence(snap, ids[:1])
	require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
}

func TestV4ActivationFenceRejectsUsedCatalog(t *testing.T) {
	job := sampleSplitJob(1)
	live, err := EncodeSplitJob(job)
	require.NoError(t, err)
	job.Phase = SplitJobPhaseDone
	job.TerminalAtMs = 5000
	done, err := EncodeSplitJob(job)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		key, value []byte
	}{
		{"live", CatalogSplitJobKey(1), live},
		{"completed", CatalogSplitJobHistoryKey(5000, 1), done},
		{"allocator only", CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(2)},
		{"orphan fence", CatalogV4ActivationFenceKey(), []byte("invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			catalog := NewCatalogStore(db)
			ctx := t.Context()
			_, err := catalog.Save(ctx, 0, []RouteDescriptor{{RouteID: 1, GroupID: 2}})
			require.NoError(t, err)
			require.NoError(t, db.PutAt(ctx, tc.key, tc.value, db.LastCommitTS()+1, 0))
			snap, err := catalog.Snapshot(ctx)
			require.NoError(t, err)
			_, _, err = catalog.V4ActivationFenceValue(ctx, snap, []V4ActivationGroup{{Cluster: [16]byte{1}, Group: 2}})
			require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
		})
	}
}
