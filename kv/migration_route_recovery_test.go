package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedActivationRecovery(t *testing.T) {
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	f := newGuardedApplyFSM(t, st)
	policy := guardedNewPolicy()
	seedGuardedNewPolicy(t, st, policy, 10)
	logical := store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster, Index: 11, Term: 1, ConfigurationIndex: 5, EntryDigest: [32]byte{1}}
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	activation, ok := st.(store.MVCCActivationStore)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error { return activation.StageMVCCActivation(ctx, logical) }))
	f.SetApplyIndex(12)
	require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
	inventory := store.MigrationDrainInventory{Group: logical.Group, Lineage: logical.Lineage, Index: 13, CatalogIndex: 1, FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{}}
	drains, ok := st.(store.MigrationDrainInventoryStore)
	require.True(t, ok)
	publish := func(ctx context.Context) error { return drains.StageMigrationDrainInventory(ctx, inventory) }
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	conf := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "node1:9000"}}}
	frame, err := MarshalRouteScopedMigrationActivation(RouteScopedMigrationActivation{
		Group: logical.Group, Lineage: logical.Lineage, Configuration: conf, LogicalActivation: logical,
		Attempt: attempt, DrainFence: inventory.FenceDigest, Manifest: RouteScopedMigrationManifest(), Authorization: []byte{1}})
	require.NoError(t, err)
	WithRouteActivationAuthorizer(func(RouteScopedMigrationActivation, raftengine.NativeConfiguration, [32]byte, store.MVCCActivation) error {
		return nil
	})(f)
	cmd, err := DecodeRouteScopedMigrationActivation(frame)
	require.NoError(t, err)
	request := RouteDrainRequest{Activation: cmd, Inventory: inventory}
	drain, err := request.MarshalFrame()
	require.NoError(t, err)
	next, done, err := NextRouteActivationFrame(t.Context(), st, request)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, drain, next)
	request.Inventory.CatalogIndex++
	_, err = request.MarshalFrame()
	require.ErrorIs(t, err, ErrMVCCActivationUnauthorized)
	require.NoError(t, f.PreflightRouteActivation(t.Context(), conf, 12, 2, drain))
	requireGuardedNewIndex(t, st, 12)
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(13, 2, 0, drain))
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(drain))
	request.Inventory = inventory
	next, done, err = NextRouteActivationFrame(t.Context(), st, request)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, frame, next)
	require.Error(t, f.PreflightRouteActivation(t.Context(), conf, 13, 2, drain))
	identity := raftengine.NewAppliedEntryIdentity(14, 2, 0, frame)
	require.Error(t, f.PreflightRouteActivation(t.Context(), conf, 12, 2, frame))
	require.NoError(t, f.PreflightRouteActivation(t.Context(), conf, 13, 2, frame))
	requireGuardedNewIndex(t, st, 13)
	before, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, 13)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyAdoptionVersion, before.Version)
	f.SetApplyEntryIdentity(identity)
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(frame))
	next, done, err = NextRouteActivationFrame(t.Context(), st, request)
	require.NoError(t, err)
	require.True(t, done)
	require.Nil(t, next)
	inventory.Index = 15
	require.ErrorIs(t, applier.ApplyRaftEntry(t.Context(), 15, publish), store.ErrMigrationDrainEvidenceUnavailable)
	control, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	require.ErrorIs(t, applier.ApplyRaftEntry(t.Context(), 15, func(ctx context.Context) error {
		return control.DeleteRaftControlMetadata(ctx, migrationVersionIdentityKey)
	}), store.ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, applier.ApplyRaftEntry(t.Context(), 15, func(ctx context.Context) error {
		return control.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, []byte{3})
	}), store.ErrMigrationDrainEvidenceUnavailable)
	check := func(s store.MVCCStore) {
		requireGuardedNewIndex(t, s, 14)
		version, err := migrationVersionIdentityVersion(t.Context(), s)
		require.NoError(t, err)
		require.Equal(t, store.RouteScopedVersion, version)
		p, err := LoadAppliedBootstrapPolicy(t.Context(), s, policy.Identity, 14)
		require.NoError(t, err)
		require.Equal(t, raftbootstrap.PolicyRouteVersion, p.Version)
		require.NoError(t, ValidateMigrationReaderFloor(t.Context(), s, p.Identity))
	}
	check(st)
	require.NoError(t, st.Close())
	reopened, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	check(reopened)
	snap, err := reopened.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	target, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	require.NoError(t, target.Restore(&image))
	check(target)
}
