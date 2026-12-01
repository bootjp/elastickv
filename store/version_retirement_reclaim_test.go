package store

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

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
