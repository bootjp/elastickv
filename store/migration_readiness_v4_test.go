package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanV4TxnLocksResumesAfterInvisibleCandidates(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	disk, ok := st.(*pebbleStore)
	require.True(t, ok)

	deleted := []byte("!txn|lock|a")
	first := []byte("!txn|lock|a\x00")
	second := []byte("!txn|lock|a\x00\x00")
	require.NoError(t, st.PutAt(ctx, deleted, []byte("old"), 1, 0))
	require.NoError(t, st.DeleteAt(ctx, deleted, 2))
	require.NoError(t, st.PutAt(ctx, first, []byte("stale"), 3, 0))
	require.NoError(t, st.PutAt(ctx, first, []byte("current"), 4, 0))
	require.NoError(t, st.PutAt(ctx, second, []byte("next"), 5, 0))
	require.NoError(t, st.PutAt(ctx, []byte("!txn|lock}"), []byte("outside"), 6, 0))

	// A tombstone consumes the page even though it returns no row.
	rows, cursor, err := disk.ScanV4TxnLocks(ctx, nil, 1)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Equal(t, first, cursor)

	rows, cursor, err = disk.ScanV4TxnLocks(ctx, cursor, 1)
	require.NoError(t, err)
	require.Equal(t, []*KVPair{{Key: first, Value: []byte("current")}}, rows)
	require.Equal(t, second, cursor)

	rows, cursor, err = disk.ScanV4TxnLocks(ctx, cursor, 1)
	require.NoError(t, err)
	require.Equal(t, []*KVPair{{Key: second, Value: []byte("next")}}, rows)
	require.Nil(t, cursor)
}

func TestV4ReadinessBudgetCreditsMatchingReplacement(t *testing.T) {
	rows := make([]TargetStagedReadinessState, maxV4ReadinessRecords)
	for i := range rows {
		rows[i].JobID = uint64(i + 1)
	}
	s := &pebbleStore{migrationReadinessCache: rows}
	require.True(t, s.v4ReadinessCacheFits(nil))
	require.True(t, s.v4ReadinessCacheFits(&TargetStagedReadinessState{JobID: rows[0].JobID}))
	require.False(t, s.v4ReadinessCacheFits(&TargetStagedReadinessState{JobID: maxV4ReadinessRecords + 1}))

	floors := make(map[uint64]uint64)
	job := uint64(1)
	for len(encodeMigrationHLCFloors(floors)) <= maxV4ReadinessFloorBytes {
		floors[job] = 1
		job++
	}
	// Keep the largest existing floor map that fits the admission budget.
	delete(floors, job-1)
	raw := encodeMigrationHLCFloors(floors)
	require.NoError(t, checkV4ReadinessFloorBudget(raw, &TargetStagedReadinessState{JobID: 1, MinWriteTSExclusive: 2}))
	require.ErrorIs(t, checkV4ReadinessFloorBudget(raw, &TargetStagedReadinessState{JobID: job, MinWriteTSExclusive: 2}), ErrMigrationOwnership)
}
