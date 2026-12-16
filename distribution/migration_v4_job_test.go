package distribution

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4JobEnvelope(t *testing.T) {
	j := sampleSplitJob(7)
	j.SourceGroupID = 1
	legacy, err := EncodeSplitJob(j)
	require.NoError(t, err)
	j.V4Attempt = [32]byte{1, 2, 3}
	_, err = BeginSplitJobAbandon(j, 42)
	require.ErrorIs(t, err, ErrCatalogSplitJobCannotAbandon)
	raw, err := EncodeSplitJob(j)
	require.NoError(t, err)
	require.NotEqual(t, legacy[0], raw[0])
	require.Equal(t, legacy[1:], raw[33:])
	got, err := DecodeSplitJob(raw)
	require.NoError(t, err)
	require.True(t, SplitJobsEquivalent(CloneSplitJob(j), got))
	for n := 1; n <= 33; n++ {
		_, err = DecodeSplitJob(raw[:n])
		require.ErrorIs(t, err, ErrCatalogInvalidSplitJobRecord)
	}
	clear(raw[1:33])
	_, err = DecodeSplitJob(raw)
	require.ErrorIs(t, err, ErrCatalogInvalidSplitJobRecord)
	db := store.NewMVCCStore()
	defer func() { require.NoError(t, db.Close()) }()
	catalog := NewCatalogStore(db)
	old := sampleSplitJob(8)
	require.NoError(t, catalog.CreateSplitJob(t.Context(), old))
	require.NoError(t, catalog.CheckLegacySplitAt(t.Context(), old, db.LastCommitTS()))
	abandon, err := BeginSplitJobAbandon(old, 42)
	require.NoError(t, err)
	keys, err := catalog.SplitJobUpdateReadKeys(t.Context(), old, abandon, db.LastCommitTS())
	require.NoError(t, err)
	require.Contains(t, keys, CatalogV4PrepareKey(old.JobID))
	require.NoError(t, db.PutAt(t.Context(), CatalogV4PrepareKey(old.JobID), []byte("unreadable"), db.LastCommitTS()+1, 0))
	require.ErrorIs(t, catalog.CheckLegacySplitAt(t.Context(), old, db.LastCommitTS()), ErrCatalogSplitJobConflict)
	require.ErrorIs(t, catalog.SaveSplitJob(t.Context(), old, abandon), ErrCatalogSplitJobConflict)
	require.NoError(t, catalog.CreateSplitJob(t.Context(), j))
	for _, other := range [][32]byte{{}, {2}} {
		changed := j
		changed.V4Attempt = other
		require.False(t, SplitJobsEquivalent(j, changed))
		require.ErrorIs(t, catalog.SaveSplitJob(t.Context(), j, changed), ErrCatalogSplitJobConflict)
	}
}
