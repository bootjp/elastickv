package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrationDrainInventoryCannotOverrideHistoryHold(t *testing.T) {
	for _, tc := range []struct {
		name string
		jobs []MigrationDrainJob
	}{
		{"empty inventory", []MigrationDrainJob{}},
		{"terminal job", []MigrationDrainJob{completeDrainJob(7)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
			hold := MVCCHistoryHold{Source: captureTestIdentity(8), ConfigurationIndex: 1, PrepareIndex: 10}
			hold.Source.JobID = 7
			_, err := s.ApplyMVCCHistoryHold(t.Context(), 10, hold, MVCCHistoryPrepare)
			require.NoError(t, err)
			inventory.Jobs = tc.jobs
			require.NoError(t, publishDrainInventory(t, s, inventory))
			require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMVCCHistoryNotDrained)

			hold.Floor = 100
			_, err = s.ApplyMVCCHistoryHold(t.Context(), 21, hold, MVCCHistoryConfirm)
			require.NoError(t, err)
			inventory.Index = 22
			require.NoError(t, publishDrainInventory(t, s, inventory))
			require.ErrorIs(t, checkDrainInventory(t, s, 23), ErrMVCCHistoryNotDrained)

			_, err = s.ApplyMVCCHistoryHold(t.Context(), 23, hold, MVCCHistoryRelease)
			require.NoError(t, err)
			inventory.Index = 24
			require.NoError(t, publishDrainInventory(t, s, inventory))
			require.NoError(t, checkDrainInventory(t, s, 25))
		})
	}
}

func TestMemoryMigrationDrainReadsCommittedHistoryHold(t *testing.T) {
	s, ok := NewMVCCStore().(*mvccStore)
	require.True(t, ok)
	require.NoError(t, s.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		return s.StageRaftControlMetadata(ctx, mvccHistoryHoldKey, nil)
	}))
	require.ErrorIs(t, s.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
		return checkMigrationDrainHistoryHold(ctx, s)
	}), ErrMVCCHistoryNotDrained)
	require.NoError(t, s.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
		return s.DeleteRaftControlMetadata(ctx, mvccHistoryHoldKey)
	}))
	require.NoError(t, s.ApplyRaftEntry(t.Context(), 3, func(ctx context.Context) error {
		return checkMigrationDrainHistoryHold(ctx, s)
	}))
}
