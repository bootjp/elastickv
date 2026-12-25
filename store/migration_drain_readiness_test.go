package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrationDrainBeforeOnlineManifest(t *testing.T) {
	for _, layout := range []struct {
		name   string
		format pebbleKeyFormat
	}{
		{"legacy", pebbleMemComparableKeys},
		{"memcomparable", pebbleMemComparableKeys},
	} {
		t.Run(layout.name, func(t *testing.T) {
			for _, tc := range []struct {
				name       string
				armed      bool
				tracks     bool
				writeFence bool
				want       error
			}{
				{"armed tracker", true, true, false, ErrMVCCHistoryNotDrained},
				{"armed source fence", true, false, true, ErrMVCCHistoryNotDrained},
				{"disarmed tracker", false, true, false, nil},
				{"target readiness", true, false, false, ErrMVCCHistoryNotDrained},
			} {
				t.Run(tc.name, func(t *testing.T) {
					s, inventory := newDrainInventoryFixture(t, layout.format)
					state := TargetStagedReadinessState{
						JobID: 7, MigrationJobID: 7, MinWriteTSExclusive: 100, RetentionPinTS: 90,
						Armed: tc.armed, TrackWrites: tc.tracks, SourceWriteFence: tc.writeFence,
					}
					require.NoError(t, s.ApplyTargetStagedReadinessAt(t.Context(), state, 10))
					inventory.Jobs = []MigrationDrainJob{completeDrainJob(state.JobID)}
					require.NoError(t, publishDrainInventory(t, s, inventory))
					require.ErrorIs(t, checkDrainInventory(t, s, 21), tc.want)
					require.NoError(t, s.ClearMigrationState(t.Context(), state.JobID, 22))
					inventory.Index = 23
					require.NoError(t, publishDrainInventory(t, s, inventory))
					require.NoError(t, checkDrainInventory(t, s, 24))
				})
			}
		})
	}
}
