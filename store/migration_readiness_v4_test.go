package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
