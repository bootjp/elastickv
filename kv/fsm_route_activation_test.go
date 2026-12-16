package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedApprovalBoundToDrainPublication(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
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
}
