package kv

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4SourcePrepareDrainsBoundedPagesAndPersistsReceipt(t *testing.T) {
	ctx := t.Context()
	f, st := newV4CatalogFSM(t)
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, activation, err := store.ReadRoutePolicy(ctx, meta)
	require.NoError(t, err)
	witness, err := policy.Witness()
	require.NoError(t, err)
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	route := before.Routes[0]
	hash, err := distribution.OwnershipPartitionDescriptorHash(route)
	require.NoError(t, err)
	cmd := MigrationV4CatalogCommand{ExpectedVersion: before.Version, CatalogRouteID: route.RouteID,
		ParentRouteID: route.RouteID, ParentDigest: [32]byte(hash), CommitTS: before.ReadTS + 1, TargetGroupID: 11, SplitKey: []byte("m")}
	require.Equal(t, raftbootstrap.GuardedReceiptApplied, applyGuardedV4Catalog(t, f, policy, cmd, 15).Verdict)
	job := uint64(1)
	cut, _, err := catalog.RecoverMigrationAt(ctx, job, cmd.CommitTS)
	require.NoError(t, err)
	hold := applyTestV4ParticipantHold(t, f, st, cut, witness, activation)
	setupV4SourcePrepareState(t, st, hold)
	command := V4SourcePrepareCommand{Cut: cut, Witness: witness, Term: 3, TargetWatermark: hold.Floor}
	apply := func(index uint64, c V4SourcePrepareCommand) any {
		raw, err := MarshalV4SourcePrepare(c)
		require.NoError(t, err)
		f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(index, 3, 0, raw))
		f.SetApplyNativeConfiguration(guardedV4CatalogTestConfiguration())
		return f.Apply(raw)
	}
	frozen, ok := apply(18, command).(V4SourcePreparation)
	require.True(t, ok)
	require.EqualValues(t, 18, frozen.Frozen.Index)
	require.Zero(t, frozen.CutEntry.Index)
	checkpoint, err := ScanV4SourceDrainCheckpoint(ctx, st, frozen)
	require.NoError(t, err)
	require.NotEmpty(t, checkpoint.Next)
	command.Checkpoint = checkpoint
	progress, ok := apply(19, command).(V4SourcePreparation)
	require.True(t, ok)
	require.Equal(t, checkpoint.Next, progress.Cursor)
	require.Zero(t, progress.CutEntry.Index)
	_, err = ScanV4SourceDrainCheckpoint(ctx, st, progress)
	require.ErrorIs(t, err, errV4SourcePreparePending)
	replay, ok := apply(19, command).(error)
	require.True(t, ok)
	require.ErrorIs(t, replay, errV4SourcePrepareReplay)
	stored, err := ReadV4SourcePreparation(ctx, meta, job)
	require.NoError(t, err)
	require.Equal(t, progress, stored)
	resolution := st.LastCommitTS() + 1
	require.NoError(t, st.DeleteAt(ctx, txnLockKey([]byte("z")), resolution))

	command.Checkpoint, err = ScanV4SourceDrainCheckpoint(ctx, st, progress)
	require.NoError(t, err)
	prepared, ok := apply(20, command).(V4SourcePreparation)
	require.True(t, ok)
	require.EqualValues(t, 20, prepared.CutEntry.Index)
	require.NotZero(t, prepared.CutEntry.Digest)
	require.Empty(t, prepared.Cursor)
	require.GreaterOrEqual(t, prepared.FenceTS, resolution)
	require.Equal(t, prepared, apply(20, command))
	require.Equal(t, prepared, apply(21, command))
	testV4SourcePlanTargetActivationOrder(t, command, prepared)
	assertRestoredSourcePrepare(t, st, prepared)
}

func testV4SourcePlanTargetActivationOrder(t *testing.T, command V4SourcePrepareCommand, source V4SourcePreparation) {
	t.Helper()
	hold := source.Hold
	identity := raftbootstrap.Identity{Cluster: command.Witness.Cluster, Group: command.Cut.TargetGroup}
	hold.Source.SourceGroupID = identity.Group
	hold.Source.Lineage = V4ParticipantHoldLineage(identity, source.Reservation)
	for _, tc := range []struct {
		name       string
		activation uint64
		valid      bool
	}{
		{name: "missing"},
		{name: "at configuration", activation: hold.ConfigurationIndex},
		{name: "at prepare", activation: hold.PrepareIndex},
		{name: "between configuration and prepare", activation: hold.PrepareIndex - 1, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := hold
			target.Source.Index = tc.activation
			err := checkV4SourceExportBindingForPlan(command, source, target)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, store.ErrMigrationOwnership)
			}
		})
	}
}

func applyTestV4ParticipantHold(t *testing.T, f *kvFSM, st store.MVCCStore, cut distribution.MigrationCut,
	witness raftbootstrap.Witness, activation uint64,
) store.MVCCHistoryHold {
	t.Helper()
	reservation, err := cut.ReservationDigest()
	require.NoError(t, err)
	id := raftbootstrap.Identity{Group: witness.Group, Cluster: witness.Cluster}
	hold := store.MVCCHistoryHold{
		Source: store.MigrationCaptureIdentity{SourceGroupID: id.Group, JobID: cut.JobID, Generation: cut.Version,
			Lineage: V4ParticipantHoldLineage(id, reservation), Index: activation},
		ConfigurationIndex: witness.ConfigurationIndex, Start: cut.Source.Start, End: cut.Source.End,
	}
	conf := guardedV4CatalogTestConfiguration()
	apply := func(index uint64, history MVCCHistoryHoldCommand) {
		raw, err := MarshalV4ParticipantHold(V4ParticipantHoldCommand{Cut: cut, Witness: witness, Term: 3, History: history})
		require.NoError(t, err)
		f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(index, 3, 0, raw))
		f.SetApplyNativeConfiguration(conf)
		result := f.Apply(raw)
		require.IsType(t, store.MVCCHistoryWatermarks{}, result, "%+v", result)
	}
	apply(16, MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryPrepare})
	hold.PrepareIndex = 16
	hold.Floor = max(1, st.LastCommitTS())
	apply(17, MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: hold.Floor,
		Acknowledgments: []MVCCHistoryAcknowledgment{{Replica: 1, PrepareIndex: hold.PrepareIndex}}})
	retainer, ok := st.(store.MVCCHistoryRetainer)
	require.True(t, ok)
	got, report, present, err := retainer.ReadMVCCHistoryHold(t.Context())
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, hold, got)
	require.Equal(t, hold.Floor, report.Committed)
	return hold
}

func TestV4ParticipantHoldsBindIndependentLocalGroups(t *testing.T) {
	sourcePolicy := guardedNewPolicy()
	targetPolicy := guardedNewPolicy()
	targetPolicy.Identity.Group = 11
	source, sourceStore := newV4ParticipantFSM(t, sourcePolicy)
	target, targetStore := newV4ParticipantFSM(t, targetPolicy)
	cut := distribution.MigrationCut{JobID: 6, Version: 18, TargetGroup: targetPolicy.Identity.Group,
		Source: distribution.RouteDescriptor{RouteID: 3, GroupID: sourcePolicy.Identity.Group, State: distribution.RouteStateWriteFenced, Start: []byte("m")}}
	apply := func(f *kvFSM, st store.MVCCStore) store.MVCCHistoryHold {
		meta, ok := st.(store.RaftControlMetadataStore)
		require.True(t, ok)
		policy, activation, err := store.ReadRoutePolicy(t.Context(), meta)
		require.NoError(t, err)
		witness, err := policy.Witness()
		require.NoError(t, err)
		return applyTestV4ParticipantHold(t, f, st, cut, witness, activation)
	}
	sourceHold, targetHold := apply(source, sourceStore), apply(target, targetStore)
	require.Equal(t, sourcePolicy.Identity.Group, sourceHold.Source.SourceGroupID)
	require.Equal(t, targetPolicy.Identity.Group, targetHold.Source.SourceGroupID)
	require.NotEqual(t, sourceHold.Source.Lineage, targetHold.Source.Lineage)
}

func setupV4SourcePrepareState(t *testing.T, st store.MVCCStore, hold store.MVCCHistoryHold) {
	t.Helper()
	ctx := t.Context()
	for j := range lockPageLimit {
		key := []byte(fmt.Sprintf("a%06d", j))
		require.NoError(t, st.PutAt(ctx, txnLockKey(key), []byte("outside the moving range"), hold.Floor+1, 0))
		require.NoError(t, st.DeleteAt(ctx, txnLockKey(key), hold.Floor+2))
	}
	key := []byte("z")
	require.NoError(t, st.PutAt(ctx, txnLockKey(key),
		encodeTxnLock(txnLock{StartTS: hold.Floor + 1, CommitTS: hold.Floor + 2, PrimaryKey: key, IsPrimaryKey: true}), hold.Floor+1, 0))

}

func assertRestoredSourcePrepare(t *testing.T, st store.MVCCStore, prepared V4SourcePreparation) {
	t.Helper()
	snap, err := st.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snap.Close()) }()
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	restored, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, restored.Close()) }()
	require.NoError(t, restored.Restore(&raw))
	meta, ok := restored.(store.RaftControlMetadataStore)
	require.True(t, ok)
	got, err := ReadV4SourcePreparation(t.Context(), meta, prepared.Hold.Source.JobID)
	require.NoError(t, err)
	require.Equal(t, prepared, got)
}

func TestV4OwnershipRejectsUnboundRedisFenceFloor(t *testing.T) {
	ctx := t.Context()
	_, st := newV4CatalogFSM(t)
	applier, ok := st.(v4OwnershipStore)
	require.True(t, ok)
	progress, ok := st.(store.RedisFenceGCStateReader)
	require.True(t, ok)

	const retired, sourceCut = 8, 10
	cmd := V4OwnershipCommand{Decision: distribution.MigrationDecision{Cut: distribution.MigrationCut{FenceTS: sourceCut}}}
	apply := func(index uint64, floor uint64) error {
		return applier.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			return cmd.stageV4TargetRedisFenceFloor(tx, applier, V4TargetPreparation{RedisFenceFloor: floor})
		})
	}

	require.ErrorIs(t, apply(15, retired), store.ErrMigrationOwnership, "historical ownership payload cannot install a new receipt field")
	cmd.InheritRedisFenceFloor = true
	require.ErrorIs(t, apply(15, 0), store.ErrMigrationOwnership)
	require.ErrorIs(t, apply(15, sourceCut+1), store.ErrMigrationOwnership)
	before, err := progress.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.Zero(t, before.ReadFloor)

	require.NoError(t, apply(15, retired))
	require.NoError(t, apply(16, retired-1))
	after, err := progress.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	require.EqualValues(t, retired, after.ReadFloor)
	require.Equal(t, before.Sequence, after.Sequence)
}
