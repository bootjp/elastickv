package kv

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedActivationRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, digest string
		manifest     [32]byte
	}{
		{"V9", "e4254002bbd00dab9037d9d16b4eaa5c9a978e96d17b6bc304902fe86dc11f3c", store.LegacyRouteScopedMigrationManifest()},
		{"V10", "62a464eff45a55138c0812c0a460562f7b855cfba340c18e957a567cc67c30c3", store.DataOnlyRouteScopedMigrationManifest()},
		{"V11", "9e4746e22dea430247b97ccb773637e38c41107daaeb3326f7afa9cefc27d970", RouteScopedMigrationManifest()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.digest, hex.EncodeToString(tc.manifest[:]))
			testRouteScopedActivationRecovery(t, tc.manifest)
		})
	}
}

func testRouteScopedActivationRecovery(t *testing.T, manifest [32]byte) {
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
	cmd := RouteScopedMigrationActivation{
		Group: logical.Group, Lineage: logical.Lineage, Configuration: conf, LogicalActivation: logical,
		Attempt: attempt, DrainFence: inventory.FenceDigest, Manifest: manifest}
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	unsigned, err := MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	cmd.Authorization = ed25519.Sign(private, unsigned)
	frame, err := MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	WithRouteActivationAuthorizer(func(got RouteScopedMigrationActivation, _ raftengine.NativeConfiguration, _ [32]byte, _ store.MVCCActivation) error {
		signature := got.Authorization
		got.Authorization = nil
		body, err := MarshalRouteScopedMigrationActivation(got)
		if err != nil || !ed25519.Verify(public, body, signature) {
			return ErrMVCCActivationUnauthorized
		}
		return nil
	})(f)
	request := RouteDrainRequest{Activation: cmd, Inventory: inventory}
	drain, err := request.MarshalFrame()
	require.NoError(t, err)
	current := manifest == RouteScopedMigrationManifest()
	checkNext := func(want []byte) {
		t.Helper()
		next, done, err := NextRouteActivationFrame(t.Context(), st, request)
		if current {
			require.NoError(t, err)
			require.Equal(t, want == nil, done)
			require.Equal(t, want, next)
		} else {
			require.ErrorIs(t, err, ErrMVCCActivationUnauthorized)
			require.False(t, done)
			require.Nil(t, next)
		}
	}
	checkPreflight := func(applied uint64, data []byte) {
		t.Helper()
		err := f.PreflightRouteActivation(t.Context(), conf, applied, 2, data)
		if current {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, ErrMVCCActivationUnauthorized)
		}
	}
	checkNext(drain)
	request.Inventory.CatalogIndex++
	_, err = request.MarshalFrame()
	require.ErrorIs(t, err, ErrMVCCActivationUnauthorized)
	checkPreflight(12, drain)
	requireGuardedNewIndex(t, st, 12)
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(13, 2, 0, drain))
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(drain))
	request.Inventory = inventory
	checkNext(frame)
	require.Error(t, f.PreflightRouteActivation(t.Context(), conf, 13, 2, drain))
	identity := raftengine.NewAppliedEntryIdentity(14, 2, 0, frame)
	require.Error(t, f.PreflightRouteActivation(t.Context(), conf, 12, 2, frame))
	checkPreflight(13, frame)
	requireGuardedNewIndex(t, st, 13)
	before, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, 13)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyAdoptionVersion, before.Version)
	f.SetApplyEntryIdentity(identity)
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(frame))
	checkNext(nil)
	if !current {
		request.Activation.Manifest = RouteScopedMigrationManifest()
		checkNext(nil)
	}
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
		metadata, ok := s.(store.RaftControlMetadataStore)
		require.True(t, ok)
		raw, err := metadata.ReadRaftControlMetadata(t.Context(), migrationVersionIdentityKey)
		require.NoError(t, err)
		record, err := store.DecodeRouteActivationRecord(raw)
		require.NoError(t, err)
		require.Equal(t, manifest != store.LegacyRouteScopedMigrationManifest(), record.DedicatedData)
		require.Equal(t, current, record.DedicatedControl)
		encoded, err := record.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, raw, encoded)
		if current {
			record.DedicatedData = false
			_, err = record.MarshalBinary()
			require.ErrorIs(t, err, store.ErrMigrationDrainEvidenceUnavailable)
		}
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
