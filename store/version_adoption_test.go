package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func activateVersionAdoptionForTest(t *testing.T, st MVCCStore) {
	t.Helper()
	require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		if _, err := StageRaftEntryProgress(ctx, 1); err != nil {
			return err
		}
		return retirementStoreForTest(t, st).StageVersionAdoptionActivation(ctx)
	}))
}

func stageAdoptionRowsForTest(t *testing.T, st MVCCStore, jobID, index uint64) {
	t.Helper()
	_, err := st.ImportVersionsRaft(t.Context(), ImportVersionsOptions{
		JobID: jobID, AppliedIndex: index, BatchSeq: 1, AllowRetiredStaging: true,
		LogicalKey: func(key []byte) []byte { return bytes.TrimPrefix(key, []byte("staging/")) },
		Versions: []MVCCVersion{
			{Key: []byte("staging/n"), CommitTS: 10, Value: []byte("unchanged"), ExpireAt: 1000},
			{Key: []byte("staging/n-deleted"), CommitTS: 12, Tombstone: true},
		},
	})
	require.NoError(t, err)
}

func adoptionPromotionForTest(jobID, index uint64) PromoteVersionsOptions {
	return PromoteVersionsOptions{JobID: jobID, AppliedIndex: index, MaxVersions: 10,
		StartKey: []byte("staging/"), EndKey: PrefixScanEnd([]byte("staging/")),
		TargetKey: func(key []byte) ([]byte, bool) { return bytes.TrimPrefix(key, []byte("staging/")), true },
	}
}

func adoptRowsForTest(t *testing.T, st MVCCStore, jobID, index uint64) {
	t.Helper()
	opts := adoptionPromotionForTest(jobID, index)
	var authorized int
	opts.AdoptionAuthority = func(version MVCCVersion, record VersionRetirement) error {
		require.NotEqual(t, jobID, record.JobID)
		require.LessOrEqual(t, version.CommitTS, record.CommitCeiling)
		authorized++
		return nil
	}
	promoter, ok := st.(MigrationPromoter)
	require.True(t, ok)
	result, err := promoter.PromoteVersions(t.Context(), opts)
	require.NoError(t, err)
	require.True(t, result.Done)
	require.Equal(t, uint64(2), result.PromotedRows)
	require.Positive(t, authorized)
}

func assertAdoptedRowsForTest(t *testing.T, st MVCCStore, epoch uint64) {
	t.Helper()
	value, err := GetVersionAt(t.Context(), st, []byte("n"), 30)
	require.NoError(t, err)
	require.Equal(t, uint64(10), value.TS)
	require.Equal(t, uint64(1000), value.ExpireAt)
	require.Equal(t, []byte("unchanged"), value.Value)
	_, err = st.GetAt(t.Context(), []byte("n-deleted"), 30)
	require.ErrorIs(t, err, ErrKeyNotFound)
	rows, err := st.ExportVersions(t.Context(), ExportVersionsOptions{StartKey: []byte("n"), EndKey: []byte("o"), MaxVersions: 10})
	require.NoError(t, err)
	require.Len(t, rows.Versions, 2)
	for _, row := range rows.Versions {
		require.Equal(t, epoch, row.adoptionEpoch)
	}
}

func TestVersionAdoptionRequiresAuthorityAndPreservesOriginalVersion(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		activateVersionAdoptionForTest(t, st)
		require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("unchanged"), 10, 1000))
		require.NoError(t, st.DeleteAt(t.Context(), []byte("n-deleted"), 12))
		applyRetirementForTest(t, st, 2)
		stageAdoptionRowsForTest(t, st, 8, 3)
		_, err := st.GetAt(t.Context(), []byte("n"), 30)
		require.ErrorIs(t, err, ErrKeyNotFound)
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		_, err = promoter.PromoteVersions(t.Context(), adoptionPromotionForTest(8, 4))
		require.ErrorIs(t, err, ErrMigrationRetired)
		adoptRowsForTest(t, st, 8, 4)
		assertAdoptedRowsForTest(t, st, 3)
		require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 5, func(ctx context.Context) error {
			record := retirementTestRecord()
			result, err := StageRaftEntryMigrationCleanup(ctx, CleanupVersionsOptions{
				Retirement: &record, JobID: 7, AppliedIndex: 5, StartKey: []byte("n"), EndKey: []byte("o"),
				MaxCommitTS: 20, MaxVersions: 10,
			})
			if err == nil {
				require.Zero(t, result.DeletedRows, "an old indexed cleanup must preserve the adopted epoch")
			}
			return err
		}))
		assertAdoptedRowsForTest(t, st, 3)
		require.ErrorIs(t, st.DeletePrefixAt(t.Context(), []byte("n"), nil, 15), ErrMigrationRetired)
		require.ErrorIs(t, st.ExpireAt(t.Context(), []byte("n"), 2000, 15), ErrMigrationRetired)
		assertAdoptedRowsForTest(t, st, 3)
		result, err := retirementStoreForTest(t, st).ReclaimVersionRetirement(t.Context(), 7, retirementTestRecord().ID)
		require.NoError(t, err)
		require.True(t, result.Done)
		require.Zero(t, result.DeletedRows, "old GC cannot delete returned rows at the same MVCC timestamp")
		assertAdoptedRowsForTest(t, st, 3)
		// A subsequent migration retires the adopted generation, not just legacy rows.
		require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 6, func(ctx context.Context) error {
			record := retirementTestRecord()
			record.ID, record.JobID = "job/9/user", 9
			return retirementStoreForTest(t, st).StageVersionRetirement(ctx, record)
		}))
		_, err = st.GetAt(t.Context(), []byte("n"), 30)
		require.ErrorIs(t, err, ErrKeyNotFound)
		result, err = retirementStoreForTest(t, st).ReclaimVersionRetirement(t.Context(), 9, "job/9/user")
		require.NoError(t, err)
		require.Equal(t, uint64(2), result.DeletedRows)
		stageAdoptionRowsForTest(t, st, 10, 7)
		adoptRowsForTest(t, st, 10, 8)
		assertAdoptedRowsForTest(t, st, 5)
	})
}

func TestVersionAdoptionSurvivesSnapshotsAndOldGC(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		activateVersionAdoptionForTest(t, st)
		applyRetirementForTest(t, st, 2)
		stageAdoptionRowsForTest(t, st, 8, 3)
		adoptRowsForTest(t, st, 8, 4)
		snapshot, err := st.Snapshot()
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Close()) }()
		var payload bytes.Buffer
		_, err = snapshot.WriteTo(&payload)
		require.NoError(t, err)
		destinations := []MVCCStore{openSSTSnapshotTestStore(t, t.TempDir())}
		if _, memory := st.(*mvccStore); memory {
			dest := NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, dest.Close()) })
			destinations = append(destinations, dest)
		}
		for _, destination := range destinations {
			require.NoError(t, destination.Restore(bytes.NewReader(payload.Bytes())))
			retirement := retirementStoreForTest(t, destination)
			require.NoError(t, retirement.ConfigureVersionRetirement(retirementTestCompiler))
			require.NoError(t, retirement.VersionAdoptionReady(t.Context()))
			assertAdoptedRowsForTest(t, destination, 3)
			result, err := retirement.ReclaimVersionRetirement(t.Context(), 7, retirementTestRecord().ID)
			require.NoError(t, err)
			require.True(t, result.Done)
			require.Zero(t, result.DeletedRows)
			assertAdoptedRowsForTest(t, destination, 3)
		}
	})
}

func TestVersionAdoptionImportDoesNotTrustForeignEpoch(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		activateVersionAdoptionForTest(t, st)
		applyRetirementForTest(t, st, 2)
		_, err := st.ImportVersions(t.Context(), ImportVersionsOptions{JobID: 8, BatchSeq: 1,
			Versions: []MVCCVersion{{Key: []byte("n"), CommitTS: 10, Value: []byte("forged"), adoptionEpoch: 999}}})
		require.ErrorIs(t, err, ErrMigrationRetired)
		_, err = st.ImportVersions(t.Context(), ImportVersionsOptions{JobID: 9, BatchSeq: 1,
			Versions: []MVCCVersion{{Key: []byte("outside"), CommitTS: 10, Value: []byte("safe"), adoptionEpoch: 999}}})
		require.NoError(t, err)
		rows, err := st.ExportVersions(t.Context(), ExportVersionsOptions{StartKey: []byte("outside"), MaxVersions: 10})
		require.NoError(t, err)
		require.Len(t, rows.Versions, 1)
		require.Zero(t, rows.Versions[0].adoptionEpoch)
	})
}
