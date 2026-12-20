package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedApprovalBoundToDrainPublication(t *testing.T) {
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newGuardedApplyFSM(t, st)
	policy := guardedNewPolicy()
	seedGuardedNewPolicy(t, st, policy, 10)
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	activation, ok := st.(store.MVCCActivationStore)
	require.True(t, ok)
	drains, ok := st.(store.MigrationDrainInventoryStore)
	require.True(t, ok)
	logical := store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster,
		Index: 11, Term: 1, ConfigurationIndex: 5, EntryDigest: [32]byte{1}}
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error {
		meta, ok := st.(store.RaftControlMetadataStore)
		require.True(t, ok)
		require.NoError(t, meta.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, migrationVersionIdentityValue))
		return activation.StageMVCCActivation(ctx, logical)
	}))
	inventory := store.MigrationDrainInventory{Group: logical.Group, Lineage: logical.Lineage, Index: 12,
		CatalogIndex: 1, FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{}}
	publish := func(ctx context.Context) error { return drains.StageMigrationDrainInventory(ctx, inventory) }
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), inventory.Index, publish))
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	conf := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "node1:9000"}}}
	cmd := RouteScopedMigrationActivation{
		Group: logical.Group, Lineage: logical.Lineage, Configuration: conf, LogicalActivation: logical,
		Attempt: attempt, DrainFence: inventory.FenceDigest, Manifest: RouteScopedMigrationManifest(), Authorization: []byte{1}}
	verify := func(t *testing.T, cmd RouteScopedMigrationActivation) error {
		frame, err := MarshalRouteScopedMigrationActivation(cmd)
		require.NoError(t, err)
		index := inventory.Index + 1
		f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(index, 1, 0, frame))
		f.SetApplyNativeConfiguration(conf)
		halt, ok := f.Apply(frame).(*haltApplyResponse)
		require.True(t, ok)
		requireGuardedNewIndex(t, st, inventory.Index)
		return halt.HaltApply()
	}
	require.ErrorContains(t, verify(t, cmd), ErrMVCCActivationUnauthorized.Error())
	WithRouteActivationAuthorizer(func(RouteScopedMigrationActivation, raftengine.NativeConfiguration, [32]byte, store.MVCCActivation) error {
		return ErrMVCCActivationUnauthorized
	})(f)
	require.ErrorContains(t, verify(t, cmd), ErrMVCCActivationUnauthorized.Error())
	calls := 0
	WithRouteActivationAuthorizer(func(_ RouteScopedMigrationActivation, actual raftengine.NativeConfiguration, got [32]byte, predecessor store.MVCCActivation) error {
		calls++
		require.Equal(t, conf, actual)
		require.Equal(t, attempt, got)
		require.Equal(t, logical, predecessor)
		return nil
	})(f)
	for name, change := range map[string]func(*store.MVCCActivation){
		"term":          func(a *store.MVCCActivation) { a.Term++ },
		"digest":        func(a *store.MVCCActivation) { a.EntryDigest[0]++ },
		"configuration": func(a *store.MVCCActivation) { a.ConfigurationIndex-- },
		"index":         func(a *store.MVCCActivation) { a.Index-- },
	} {
		t.Run(name, func(t *testing.T) {
			changed := cmd
			change(&changed.LogicalActivation)
			require.ErrorContains(t, verify(t, changed), ErrMVCCActivationUnauthorized.Error())
			require.Zero(t, calls)
		})
	}
	require.ErrorContains(t, verify(t, cmd), errRouteActivationDisabled.Error())
	inventory.Index++
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), inventory.Index, publish))
	require.ErrorContains(t, verify(t, cmd), ErrMVCCActivationUnauthorized.Error())
	require.Equal(t, 1, calls)

	fence := EncodeCommitTSFenceActivation()
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(14, 1, 0, fence))
	require.Nil(t, f.Apply(fence))
	inventory.Index = 15
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), inventory.Index, publish))
	attempt, err = inventory.ActivationAttempt()
	require.NoError(t, err)
	cmd.Attempt = attempt
	frame, err := MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	changes, err := f.ApplyChangesAdmission(frame)
	require.NoError(t, err)
	require.True(t, changes)
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(16, 2, 0, frame))
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(frame))
	requireGuardedNewIndex(t, st, 16)
	activated, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, 16)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRouteVersion, activated.Version)
	require.Equal(t, policy.Generation+1, activated.Generation)
	require.NotZero(t, activated.RouteActivation)
	inventory.Index = 17
	require.Error(t, applier.ApplyRaftEntry(t.Context(), 17, publish))
	checkRouteActivationReplay(t, f, st, conf, frame)
	old := seedScopedOwnershipReturn(t, st)
	require.NoError(t, st.Close())
	st, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	recovered, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, 20)
	require.NoError(t, err)
	require.Equal(t, activated, recovered)
	t.Run("restored owner", func(t *testing.T) { testRestoredScopedCAS(t, st, old) })
}

func checkRouteActivationReplay(t *testing.T, f *kvFSM, st store.MVCCStore, conf raftengine.NativeConfiguration, frame []byte) {
	t.Helper()
	for _, cut := range []struct{ index, term uint64 }{{16, 3}, {17, 1}} {
		f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(cut.index, cut.term, 0, frame))
		f.SetApplyNativeConfiguration(conf)
		response, ok := f.Apply(frame).(*haltApplyResponse)
		require.True(t, ok)
		require.ErrorIs(t, response.HaltApply(), ErrMVCCActivationUnauthorized)
		requireGuardedNewIndex(t, st, 16)
	}
	for _, cut := range []struct{ index, term uint64 }{{16, 2}, {17, 3}} {
		changes, err := f.ApplyChangesAdmission(frame)
		require.NoError(t, err)
		require.False(t, changes)
		f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(cut.index, cut.term, 0, frame))
		f.SetApplyNativeConfiguration(conf)
		require.Nil(t, f.Apply(frame))
		requireGuardedNewIndex(t, st, cut.index)
	}
	conflicting := append(append([]byte(nil), frame...), 0)
	_, err := f.ApplyChangesAdmission(conflicting)
	require.ErrorIs(t, err, ErrMVCCActivationUnauthorized)
}
