package store

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLocalReclaimPausesBetweenPagesForHistoryHold(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			ctx := t.Context()
			st := openTestMemComparableStore(t, format)
			require.NoError(t, st.ConfigureVersionRetirement(retirementTestCompiler))
			activateVersionAdoptionForTest(t, st)
			for i := range retirementReclaimPageVersions + 1 {
				require.NoError(t, st.PutAt(ctx, fmt.Appendf(nil, "n%04d", i), []byte("old"), 10, 0))
			}
			applyRetirementForTest(t, st, 2)
			// Recover the descriptor and epoch from this format's physical keys.
			require.NoError(t, st.loadVersionRetirements())
			require.NoError(t, st.VersionAdoptionReady(ctx))
			record := retirementTestRecord()
			reclaim := func() (CleanupVersionsResult, error) {
				return st.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
			}
			first, err := reclaim()
			require.NoError(t, err)
			require.EqualValues(t, retirementReclaimPageVersions, first.DeletedRows)
			require.False(t, first.Done)
			hold := prepareTestHistoryHoldRange(t, st, []byte("x"), []byte("z"))
			assertHeld := func() {
				t.Helper()
				_, err := reclaim()
				require.ErrorIs(t, err, ErrMVCCHistoryHeld)
				require.Equal(t, first, st.versionRetirement.reclamation[record.ID])
			}
			assertHeld()
			hold.Floor = 2
			_, err = st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)
			assertHeld()
			_, err = st.ApplyMVCCHistoryHold(ctx, 14, hold, MVCCHistoryRelease)
			require.NoError(t, err)
			last, err := reclaim()
			require.NoError(t, err)
			require.True(t, last.Done)
			require.EqualValues(t, 1, last.DeletedRows)
		})
	}
}

func TestLocalReclaimRequiresKnownRowEpoch(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			ctx := t.Context()
			st := openTestMemComparableStore(t, format)
			require.NoError(t, st.ConfigureVersionRetirement(retirementTestCompiler))
			activateVersionAdoptionForTest(t, st)
			for _, key := range []string{"n1", "n2"} {
				require.NoError(t, st.PutAt(ctx, []byte(key), []byte("value"), 10, 0))
			}
			applyRetirementForTest(t, st, 2)
			record := retirementTestRecord()
			physical := format.point([]byte("n2"), 10)
			// A row from an unproven adoption must abort the entire page.
			require.NoError(t, st.db.Set(physical, encodeAdoptedValue([]byte("value"), false, 0, 0, 3), nil))
			_, err := st.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
			require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
			require.Empty(t, st.versionRetirement.reclamation)
			// Advance the committed epoch in a disjoint range. The same key and
			// timestamp now have a proven adoption newer than the old retirement.
			require.NoError(t, st.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
				next := retirementTestRecord()
				next.ID, next.JobID = "job/8/user", 8
				next.StartKey, next.EndKey = []byte("x"), []byte("z")
				return st.StageVersionRetirement(tx, next)
			}))
			page, err := st.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
			require.NoError(t, err)
			require.True(t, page.Done)
			require.EqualValues(t, 1, page.DeletedRows)
			found, err := st.CommittedVersionAt(ctx, []byte("n2"), 10)
			require.NoError(t, err)
			require.True(t, found)
		})
	}
}

func TestLocalReclaimRejectsChangedDescriptor(t *testing.T) {
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.ConfigureVersionRetirement(retirementTestCompiler))
	require.NoError(t, st.PutAt(ctx, []byte("p"), []byte("outside"), 10, 0))
	applyRetirementForTest(t, st, 1)
	record := st.versionRetirement.records[0].record
	record.EndKey[0] = 'z'
	_, err := st.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
	require.ErrorIs(t, err, ErrVersionRetirementConflict)
	require.Empty(t, st.versionRetirement.reclamation)
	require.NoError(t, st.ConfigureVersionRetirement(retirementTestCompiler))
	page, err := st.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
	require.NoError(t, err)
	require.Zero(t, page.DeletedRows)
	value, err := st.GetAt(ctx, []byte("p"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("outside"), value)
}

func TestVersionRetirementLocalReclaimIsBoundedAndRequiresCommittedAuthority(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		retirement := retirementStoreForTest(t, st)
		_, err := retirement.ReclaimVersionRetirement(t.Context(), 7, "missing")
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		for i := range 600 {
			key := fmt.Appendf(nil, "n%04d", i)
			require.NoError(t, st.PutAt(t.Context(), key, []byte("old"), 10, 0))
			require.NoError(t, st.PutAt(t.Context(), key, []byte("new"), 30, 0))
		}
		applyRetirementForTest(t, st, 1)
		record := retirementTestRecord()
		var payload bytes.Buffer
		snapshot, err := st.Snapshot()
		require.NoError(t, err)
		_, err = snapshot.WriteTo(&payload)
		require.NoError(t, err)
		require.NoError(t, snapshot.Close())
		_, err = retirement.ReclaimVersionRetirement(t.Context(), 8, record.ID)
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		var deleted uint64
		var completed bool
		for range 10 {
			result, err := retirement.ReclaimVersionRetirement(t.Context(), record.JobID, record.ID)
			require.NoError(t, err)
			require.LessOrEqual(t, result.DeletedRows, uint64(retirementReclaimPageVersions))
			deleted += result.DeletedRows
			if result.Done {
				completed = true
				break
			}
		}
		require.True(t, completed)
		require.Equal(t, uint64(600), deleted)
		rows, err := st.ExportVersions(t.Context(), ExportVersionsOptions{StartKey: []byte("n"), EndKey: []byte("o"), MaxVersions: 1000, includeRetired: true})
		require.NoError(t, err)
		require.True(t, rows.Done)
		require.Len(t, rows.Versions, 600)
		for _, row := range rows.Versions {
			require.Equal(t, uint64(30), row.CommitTS)
		}
		// Snapshot restore discards cached local completion. A snapshot may
		// contain retired physical rows that another member already collected.
		require.NoError(t, st.Restore(bytes.NewReader(payload.Bytes())))
		result, err := retirement.ReclaimVersionRetirement(t.Context(), record.JobID, record.ID)
		require.NoError(t, err)
		require.False(t, result.Done)
		require.Equal(t, uint64(retirementReclaimPageVersions), result.DeletedRows, "restored physical rows invalidate a cached local completion")
		require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
			_, err := retirement.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
			require.ErrorIs(t, err, ErrRaftControlScopeRequired)
			return nil
		}))
	})
}
