package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestGuardedV4CatalogReservationAndAbort(t *testing.T) {
	ctx := t.Context()
	f, st := newV4CatalogFSM(t)
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	job, err := catalog.NextSplitJobIDAt(ctx, before.ReadTS)
	require.NoError(t, err)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, _, err := store.ReadRoutePolicy(ctx, metadata)
	require.NoError(t, err)

	legacy := guardedNewCommand(t, policy, raftbootstrap.ControlGuardedCatalog)
	got := applyGuardedNewCommand(t, f, legacy, 15)
	receipt, ok := got.(raftbootstrap.GuardedReceipt)
	require.True(t, ok, "%+v", got)
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedFixedCatalog, receipt.Verdict)

	parentHash, err := distribution.OwnershipPartitionDescriptorHash(before.Routes[0])
	require.NoError(t, err)
	reserve := MigrationV4CatalogCommand{ParentDigest: [32]byte(parentHash), ExpectedVersion: before.Version, CommitTS: before.ReadTS + 10,
		CatalogRouteID: before.Routes[0].RouteID, ParentRouteID: before.Routes[0].RouteID, TargetGroupID: 8, SplitKey: []byte("m")}
	f.ClearApplyNativeConfiguration()
	command := makeGuardedV4Catalog(t, policy, reserve, 16)
	got = applyGuardedNewCommand(t, f, command, 16)
	receipt, ok = got.(raftbootstrap.GuardedReceipt)
	require.True(t, ok, "%+v", got)
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedStaleWitness, receipt.Verdict)

	now := applyGuardedV4Catalog(t, f, policy, reserve, 17)
	require.Equal(t, raftbootstrap.GuardedReceiptApplied, now.Verdict)
	require.Equal(t, now, applyGuardedV4Catalog(t, f, policy, reserve, 17))
	config := guardedV4CatalogTestConfiguration()
	f.SetApplyNativeConfiguration(config)
	sameOperation := makeGuardedV4Catalog(t, policy, reserve, 17)
	duplicate, ok := applyGuardedNewCommand(t, f, sameOperation, 18).(raftbootstrap.GuardedReceipt)
	require.True(t, ok)
	require.Equal(t, raftbootstrap.GuardedReceiptApplied, duplicate.Verdict)
	altered := reserve
	altered.SplitKey = []byte("n")
	f.SetApplyNativeConfiguration(config)
	conflicting, ok := applyGuardedNewCommand(t, f, makeGuardedV4Catalog(t, policy, altered, 17), 19).(raftbootstrap.GuardedReceipt)
	require.True(t, ok)
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedCatalogState, conflicting.Verdict)
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedCatalogState, applyGuardedV4Catalog(t, f, policy, reserve, 20).Verdict)
	cut, decision, err := catalog.RecoverMigrationAt(ctx, job, reserve.CommitTS)
	require.NoError(t, err)
	require.Nil(t, decision)
	require.Equal(t, distribution.RouteStateWriteFenced, cut.Source.State)
	require.Equal(t, reserve.TargetGroupID, cut.TargetGroup)
	split, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	abort := MigrationV4CatalogCommand{CatalogRouteID: split.Routes[0].RouteID, ExpectedVersion: cut.Version, CommitTS: reserve.CommitTS + 1, AbortJobID: job}
	require.Equal(t, raftbootstrap.GuardedReceiptApplied, applyGuardedV4Catalog(t, f, policy, abort, 21).Verdict)
	_, _, err = catalog.RecoverMigrationAt(ctx, job, abort.CommitTS)
	require.ErrorIs(t, err, distribution.ErrMigrationAborted)
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, cut.Version+1, after.Version)
	require.Len(t, after.Routes, 2)
	for _, route := range after.Routes {
		require.Equal(t, policy.Identity.Group, route.GroupID)
		require.Equal(t, distribution.RouteStateActive, route.State)
	}
}

func TestGuardedV4CatalogRejectsPreparedCatalogLock(t *testing.T) {
	ctx := t.Context()
	f, st := newV4CatalogFSM(t)
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, _, err := store.ReadRoutePolicy(ctx, metadata)
	require.NoError(t, err)
	locked := distribution.CatalogNextSplitJobIDKey()
	ts := st.LastCommitTS() + 1
	lock := txnLock{StartTS: ts, CommitTS: ts + 1, PrimaryKey: locked, IsPrimaryKey: true, TTLExpireAt: ts + 100}
	require.NoError(t, st.PutAt(ctx, txnLockKey(locked), encodeTxnLock(lock), ts, 0))
	parent := snapshot.Routes[0]
	hash, err := distribution.OwnershipPartitionDescriptorHash(parent)
	require.NoError(t, err)
	command := MigrationV4CatalogCommand{ExpectedVersion: snapshot.Version, CatalogRouteID: parent.RouteID,
		ParentRouteID: parent.RouteID, ParentDigest: [32]byte(hash), CommitTS: ts + 2, TargetGroupID: 8, SplitKey: []byte("m")}
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedCatalogState, applyGuardedV4Catalog(t, f, policy, command, 15).Verdict)
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, snapshot.Version, after.Version)
	require.Equal(t, snapshot.Routes, after.Routes)
}

func TestGuardedV4CatalogRejectsAbortOfSupersededCommit(t *testing.T) {
	ctx := t.Context()
	f, st := newV4CatalogFSM(t)
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, _, err := store.ReadRoutePolicy(ctx, metadata)
	require.NoError(t, err)

	catalogRoute := snapshot.Routes[0].RouteID
	cut, reserve, err := catalog.BuildMigrationSplitFenceAt(ctx, snapshot.ReadTS, snapshot.ReadTS+1,
		snapshot.Version, 8, snapshot.Routes[0], []byte("m"))
	require.NoError(t, err)
	at := snapshot.ReadTS + 1
	require.NoError(t, st.ApplyMutations(ctx, reserve, nil, at-1, at))
	decision := v4CatalogTestDecision(t, cut, at)
	commit, err := catalog.BuildMigrationCommitAt(ctx, at, decision, decision)
	require.NoError(t, err)
	require.NoError(t, st.ApplyMutations(ctx, commit, nil, at, at+1))
	decision.CommitVersion = cut.Version + 1
	// An older catalog may already contain a superseded COMMIT.
	superseded := decision.Target()
	superseded.State = distribution.RouteStateWriteFenced
	raw, err := distribution.EncodeRouteDescriptorForCatalogWrite(superseded, true)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, distribution.CatalogRouteKey(superseded.RouteID), raw, at+2, 0))
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, at+2)
	require.ErrorIs(t, err, distribution.ErrMigrationDecision)

	current, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.NotEqual(t, catalogRoute, current.Routes[0].RouteID)
	abort := MigrationV4CatalogCommand{CatalogRouteID: current.Routes[0].RouteID, ExpectedVersion: current.Version,
		CommitTS: at + 3, AbortJobID: cut.JobID}
	receipt := applyGuardedV4Catalog(t, f, policy, abort, 15)
	require.Equal(t, raftbootstrap.GuardedReceiptRejectedCatalogState, receipt.Verdict)
	require.Equal(t, receipt, applyGuardedV4Catalog(t, f, policy, abort, 15))
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, current, after)
}

func v4CatalogTestDecision(t *testing.T, cut distribution.MigrationCut, at uint64) distribution.MigrationDecision {
	t.Helper()
	cut.FenceTS, cut.TargetWatermark = at, at
	cut.SourcePrepare, cut.TargetPrepare = [32]byte{1}, [32]byte{2}
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	require.NoError(t, err)
	d := distribution.MigrationDecision{Cut: cut, Manifest: manifest.Digest()}
	for _, b := range manifest.Entries() {
		if b.Disposition == distribution.MigrationV4Export {
			d.Exports = append(d.Exports, distribution.MigrationSeal{BracketID: b.BracketID, Header: [32]byte{1}, Seal: [32]byte{2}})
		}
	}
	return d
}

func newV4CatalogFSM(t *testing.T) (*kvFSM, store.MVCCStore) {
	t.Helper()
	return newV4ParticipantFSM(t, guardedNewPolicy())
}

func newV4ParticipantFSM(t *testing.T, policy raftbootstrap.PolicyRecord) (*kvFSM, store.MVCCStore) {
	t.Helper()
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	machine := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, policy.Identity.Group),
		WithRaftBootstrapIdentity(policy.Identity.Cluster, policy.Identity.Group))
	f, ok := machine.(*kvFSM)
	require.True(t, ok)
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	_, err = catalog.Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: policy.Identity.Group, State: distribution.RouteStateActive}})
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, distribution.CatalogNextSplitJobIDKey(), distribution.EncodeCatalogNextSplitJobID(1), st.LastCommitTS()+1, 0))
	seedGuardedNewPolicy(t, st, policy, 10)
	logical := store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster,
		Index: 11, Term: 1, ConfigurationIndex: 5, EntryDigest: [32]byte{1}}
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	activation, ok := st.(store.MVCCActivationStore)
	require.True(t, ok)
	drain, ok := st.(store.MigrationDrainInventoryStore)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		if err := metadata.StageRaftControlMetadata(tx, migrationVersionIdentityKey, migrationVersionIdentityValue); err != nil {
			return err
		}
		return activation.StageMVCCActivation(tx, logical)
	}))
	fence := EncodeCommitTSFenceActivation()
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(12, 1, 0, fence))
	require.Nil(t, f.Apply(fence))
	inventory := store.MigrationDrainInventory{Group: logical.Group, Lineage: logical.Lineage,
		Index: 13, CatalogIndex: 10, FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{}}
	require.NoError(t, applier.ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
		return drain.StageMigrationDrainInventory(tx, inventory)
	}))
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	conf := guardedV4CatalogTestConfiguration()
	cmd := RouteScopedMigrationActivation{Group: logical.Group, Lineage: logical.Lineage, Configuration: conf,
		LogicalActivation: logical, Attempt: attempt, DrainFence: inventory.FenceDigest,
		Manifest: RouteScopedMigrationManifest(), Authorization: []byte{1}}
	payload, err := MarshalRouteScopedMigrationActivation(cmd)
	require.NoError(t, err)
	WithRouteActivationAuthorizer(func(RouteScopedMigrationActivation, raftengine.NativeConfiguration, [32]byte, store.MVCCActivation) error {
		return nil
	})(f)
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(14, 2, 0, payload))
	f.SetApplyNativeConfiguration(conf)
	require.Nil(t, f.Apply(payload))
	return f, st
}

func guardedV4CatalogTestConfiguration() raftengine.NativeConfiguration {
	return raftengine.NativeConfiguration{Index: 5, Voters: []uint64{1},
		Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "node1:9000"}}}
}

func makeGuardedV4Catalog(t *testing.T, policy raftbootstrap.PolicyRecord, cmd MigrationV4CatalogCommand, operation uint8) raftbootstrap.GuardedCommand {
	t.Helper()
	guard := guardedNewCommand(t, policy, raftbootstrap.ControlGuardedCatalog)
	var err error
	guard.Inner, err = MarshalMigrationV4CatalogCommand(cmd)
	require.NoError(t, err)
	guard.OperationID[0] = operation
	return guard
}

func applyGuardedV4Catalog(t *testing.T, f *kvFSM, policy raftbootstrap.PolicyRecord, cmd MigrationV4CatalogCommand, index uint64) raftbootstrap.GuardedReceipt {
	t.Helper()
	guard := makeGuardedV4Catalog(t, policy, cmd, uint8(index)) // test indexes are below 256
	f.SetApplyNativeConfiguration(guardedV4CatalogTestConfiguration())
	got := applyGuardedNewCommand(t, f, guard, index)
	if halt, ok := got.(*haltApplyResponse); ok {
		t.Fatalf("protected catalog apply halted: %+v", halt.HaltApply())
	}
	receipt, ok := got.(raftbootstrap.GuardedReceipt)
	require.True(t, ok, "%+v", got)
	return receipt
}
