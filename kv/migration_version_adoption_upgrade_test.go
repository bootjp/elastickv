package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationVersionAdoptionRejectsRetiredCleanupBeforeProposal(t *testing.T) {
	f, st, req := prepareRetiredVersionTwoCleanup(t)
	f.SetApplyIndex(14)
	require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
	requireCASProgress(t, f, 14)
	ctx := t.Context()
	before, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)

	require.ErrorIs(t, CheckMigrationCleanupAuthority(ctx, st, f.shardGroupID, req), store.ErrMigrationRetired)
	requireCASProgress(t, f, 14)
	after, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)
	require.Equal(t, before, after)
	value, err := st.GetAt(ctx, []byte("n"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
}

func prepareRetiredVersionTwoCleanup(t *testing.T) (*kvFSM, store.MVCCStore, *pb.CleanupMigrationRequest) {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	f.SetApplyIndex(1)
	require.Nil(t, f.Apply([]byte(raftengine.RetirementMigrationVersionIdentityFrame)))
	version, err := migrationVersionIdentityVersion(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, migrationIdentityRetirementVersion, version)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, err := readAppliedBootstrapPolicy(t.Context(), metadata, f.raftBootstrapIdentity, 1)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRetirementVersion, policy.Version)
	require.NoError(t, f.VersionRetirementReady())
	installSourceOwnershipForTest(t, f, 0)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	cutover := installCleanupCutoverForTest(t, f)
	return f, st, &pb.CleanupMigrationRequest{
		KeyFamily: distribution.MigrationFamilyUser, JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: []byte("n"), RangeEnd: []byte("o"), MaxCommitTs: 20,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), Ownership: cutover,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
	}
}

func TestRouteScopedActivationFencedAfterHistoricalReplay(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	for i, frame := range []string{"\x06MVI\x01", "\x06MVI\x02", "\x06MVI\x03"} {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply([]byte(frame)))
		version, err := migrationVersionIdentityVersion(t.Context(), st)
		require.NoError(t, err)
		require.EqualValues(t, i+1, version)
		active, err := MigrationVersionAdoptionEnabled(t.Context(), st)
		require.NoError(t, err)
		require.Equal(t, i == 2, active)
	}
	f.SetApplyIndex(4)
	candidate, err := MarshalRouteScopedMigrationActivation(RouteScopedMigrationActivation{
		DrainFence: [32]byte{2},
		Group:      f.shardGroupID, Lineage: [16]byte{1}, Attempt: [32]byte{1}, LogicalActivation: store.MVCCActivation{Group: f.shardGroupID, Lineage: [16]byte{1}, ConfigurationIndex: 1, Index: 2, Term: 1, EntryDigest: [32]byte{1}},
		Configuration: raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "a"}}},
		Manifest:      RouteScopedMigrationManifest(), Authorization: []byte("[]"),
	})
	require.NoError(t, err)
	for _, frame := range []string{string(candidate), raftengine.RouteScopedMigrationFrame, raftengine.RouteScopedMigrationFrame + "{}", "\x06MVI\x05", "\x06MVI\x03junk"} {
		require.IsType(t, (*haltApplyResponse)(nil), f.Apply([]byte(frame)))
		requireCASProgress(t, f, 3)
		version, err := migrationVersionIdentityVersion(t.Context(), st)
		require.NoError(t, err)
		require.EqualValues(t, 3, version)
		policy, err := LoadAppliedBootstrapPolicy(t.Context(), st, f.raftBootstrapIdentity, 3)
		require.NoError(t, err)
		require.Equal(t, raftbootstrap.PolicyAdoptionVersion, policy.Version)
	}
}

func TestMigrationMarkerRejectsUnsupportedGenerations(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	for _, value := range [][]byte{{}, {0}, {4}, {5}, {3, 0}} {
		require.NoError(t, metadata.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			return metadata.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, value)
		}))
		for _, check := range []func(context.Context, store.MVCCStore) (bool, error){MigrationVersionIdentityEnabled, MigrationVersionRetirementEnabled, MigrationVersionAdoptionEnabled} {
			active, err := check(t.Context(), st)
			require.Error(t, err)
			require.False(t, active)
		}
	}
}

func TestRouteScopedActivationDurableReadiness(t *testing.T) {
	for _, tc := range []struct{ name, rejection string }{
		{"reserved", errMigrationRetirementActivationBusy.Error()},
		{"stale address", raftbootstrap.ErrInconsistent.Error()},
		{"wrong logical activation", ErrMVCCActivationUnauthorized.Error()},
		{"missing inventory", store.ErrMigrationDrainEvidenceUnavailable.Error()},
		{"wrong fence", "activation drain fence mismatch"},
		{"ready inventory", "route-scoped migration activation unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			f := newGuardedApplyFSM(t, st)
			policy := guardedNewPolicy()
			policy.Version = raftbootstrap.PolicyAdoptionVersion
			if tc.name == "reserved" {
				cmd := guardedReserveCommand(t, policy, 10)
				policy, err = raftbootstrap.ParsePolicyRecord(cmd.Inner)
				require.NoError(t, err)
			}
			seedGuardedNewPolicy(t, st, policy, 10)
			applier, ok := st.(store.RaftEntryApplier)
			require.True(t, ok)
			activationStore, ok := st.(store.MVCCActivationStore)
			require.True(t, ok)
			control, ok := st.(store.RaftControlMetadataStore)
			require.True(t, ok)
			logical := store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster,
				Index: 11, Term: 1, ConfigurationIndex: 5, EntryDigest: [32]byte{1}}
			require.NoError(t, applier.ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error {
				if err := activationStore.StageMVCCActivation(ctx, logical); err != nil {
					return err
				}
				return control.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, []byte{3})
			}))
			applied := logical.Index
			attempt := [32]byte{1}
			WithRouteActivationAuthorizer(func(RouteScopedMigrationActivation, raftengine.NativeConfiguration, [32]byte, store.MVCCActivation) error {
				return nil
			})(f)
			if tc.name == "ready inventory" || tc.name == "wrong fence" {
				applied++
				inventory, ok := st.(store.MigrationDrainInventoryStore)
				require.True(t, ok)
				cut := store.MigrationDrainInventory{
					Group: logical.Group, Lineage: logical.Lineage, Index: applied, CatalogIndex: 1,
					FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{},
				}
				attempt, err = cut.ActivationAttempt()
				require.NoError(t, err)
				require.NoError(t, applier.ApplyRaftEntry(t.Context(), applied, func(ctx context.Context) error {
					return inventory.StageMigrationDrainInventory(ctx, cut)
				}))
			}
			conf := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "node1:9000"}}}
			if tc.name == "stale address" {
				conf.Members[0].Address = "old:9000"
			}
			signedLogical := logical
			if tc.name == "wrong logical activation" {
				signedLogical.EntryDigest[0]++
			}
			fence := [32]byte{1}
			if tc.name == "wrong fence" {
				fence[0]++
			}
			frame, err := MarshalRouteScopedMigrationActivation(RouteScopedMigrationActivation{
				DrainFence: fence,
				Group:      logical.Group, Lineage: logical.Lineage, LogicalActivation: signedLogical, Configuration: conf,
				Manifest: RouteScopedMigrationManifest(), Attempt: attempt, Authorization: []byte{1},
			})
			require.NoError(t, err)
			before, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, applied)
			require.NoError(t, err)
			f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(applied+1, 1, 0, frame))
			f.SetApplyNativeConfiguration(conf)
			result := f.Apply(frame)
			halt, ok := result.(*haltApplyResponse)
			require.True(t, ok)
			require.ErrorContains(t, halt.HaltApply(), tc.rejection)
			requireCASProgress(t, f, applied)
			version, err := migrationVersionIdentityVersion(t.Context(), st)
			require.NoError(t, err)
			require.EqualValues(t, 3, version)
			got, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, applied)
			require.NoError(t, err)
			require.Equal(t, before, got)
		})
	}
}
