package store

import (
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV4ActivationFence(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	ctx := t.Context()
	fence := [32]byte{2}
	require.Error(t, db.CheckV4ActivationFence(ctx, f.local, fence))
	p, _ := f.seedLayout(t, v4SourceRole, 5, true)
	require.NoError(t, db.CheckV4ActivationFence(ctx, p.Source, fence))
	require.Error(t, db.CheckV4ActivationFence(ctx, p.Source, [32]byte{3}))
	other := p.Source
	other.Group++
	require.Error(t, db.CheckV4ActivationFence(ctx, other, fence))
	other = p.Source
	other.Cluster[0]++
	require.Error(t, db.CheckV4ActivationFence(ctx, other, fence))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, db.CheckV4ActivationFence(canceled, p.Source, fence), context.Canceled)
}

func TestV4ActivationFenceRequiresDedicatedControl(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	p, _ := f.seedLayout(t, v4SourceRole, 5, false)
	require.ErrorIs(t, db.CheckV4ActivationFence(t.Context(), p.Source, [32]byte{2}), ErrNotSupported)
}

func TestV4ActivationFenceChecksPersistedInventory(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), v4SourceRole)
	db, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	p, _ := f.seedLayout(t, v4SourceRole, 5, true)
	ctx := t.Context()
	inventory, err := db.readDrainInventory(ctx)
	require.NoError(t, err)
	record, err := db.routeRecord(db.db)
	require.NoError(t, err)
	writeControl := func(key string, raw []byte) {
		t.Helper()
		require.NoError(t, db.db.Set(db.keys.meta([]byte(RaftControlMetadataPrefix+key)), encodeValue(raw, false, 0, 0), pebble.Sync))
	}

	// Republish the same fence and empty roster with a different attempt.
	inventory.CatalogIndex++
	raw, err := encodeMigrationDrainInventory(inventory)
	require.NoError(t, err)
	writeControl(migrationDrainInventoryKey, raw)
	require.ErrorIs(t, db.CheckV4ActivationFence(ctx, p.Source, inventory.FenceDigest), ErrMigrationDrainEvidenceUnavailable)

	// Even a matching activation attempt with only completed jobs is ineligible.
	inventory.Jobs = []MigrationDrainJob{completeDrainJob(1)}
	raw, err = encodeMigrationDrainInventory(inventory)
	require.NoError(t, err)
	writeControl(migrationDrainInventoryKey, raw)
	record.Attempt, err = inventory.ActivationAttempt()
	require.NoError(t, err)
	raw, err = record.MarshalBinary()
	require.NoError(t, err)
	writeControl(migrationMarker, raw)
	require.NoError(t, db.CheckV4SplitActivation(ctx, p.Source))
	require.ErrorIs(t, db.CheckV4ActivationFence(ctx, p.Source, inventory.FenceDigest), ErrMigrationDrainEvidenceUnavailable)
}
