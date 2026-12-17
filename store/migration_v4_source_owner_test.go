package store

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV4PreparedSourceOwnership(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	p, _ := f.seed(t, "source")
	receipt := v4ParticipantReceipt{Index: 9, Prepare: p}
	checkV4PreparedOwner(t, f, receipt, fixtureV4SourceOwner(p))
}

func fixtureV4SourceOwner(p v4ParticipantPrepare) MigrationOwnershipState {
	return MigrationOwnershipState{
		JobID: p.JobID, LocalGroupID: p.Source.Group, OwnerGroupID: p.Source.Group,
		Role: MigrationOwner, Generation: p.OwnershipGeneration, WriteFloorKnown: true,
		ConfigurationIndex: p.ConfigurationIndex, CatalogVersion: p.CatalogVersion, AppliedIndex: 5,
		SourceTrackerVersion: 2, SourceAppliedIndex: 5, RouteID: p.ChildRouteID, ParentRouteID: p.ParentRouteID,
		RouteStart: p.ChildStart, RouteEnd: p.ChildEnd, DescriptorHash: p.ChildHash[:],
		Receipts: []MigrationOwnershipReceipt{{Operation: MigrationOwnershipAcquire,
			CatalogVersion: p.CatalogVersion, ConfigurationIndex: p.ConfigurationIndex,
			AppliedIndex: 5, DescriptorHash: p.ChildHash[:]}},
	}
}

func checkV4PreparedOwner(t *testing.T, f participantFixture, receipt v4ParticipantReceipt, owner MigrationOwnershipState) {
	t.Helper()
	s, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	write := func(ledger ...MigrationOwnershipState) {
		raw, err := encodeMigrationOwnership(ledger)
		require.NoError(t, err)
		require.NoError(t, s.db.Set(s.keys.meta(migrationOwnershipMetaKeyBytes), raw, pebble.Sync))
	}
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	write(owner)
	checkRefreshedSourceOwner(t, owner, receipt)
	view := s.db.NewSnapshot()
	defer func() { require.NoError(t, view.Close()) }()
	require.NoError(t, s.verifyV4SourceOwner(view, receipt))
	next := owner
	next.Generation += "-new"
	write(next)
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	require.NoError(t, s.verifyV4SourceOwner(view, receipt))

	next = owner
	next.JobID++
	next.RouteStart = []byte("p")
	write(owner, next)
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	next.CatalogVersion++
	write(owner, next)
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	next.RouteStart, next.RouteEnd = owner.RouteEnd, nil
	write(owner, next)
	require.NoError(t, s.verifyV4SourceOwner(s.db, receipt))

	next = owner
	next.JobID++
	next.CatalogVersion--
	next.Receipts = nil
	write(owner, next)
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	write(owner)

	receipt.Index = owner.AppliedIndex
	require.ErrorIs(t, s.verifyV4SourceOwner(s.db, receipt), errV4ParticipantEvidence)
	receipt.Prepare.Role = v4TargetRole
	require.NoError(t, s.verifyV4SourceOwner(s.db, receipt))
}

func checkRefreshedSourceOwner(t *testing.T, owner MigrationOwnershipState, receipt v4ParticipantReceipt) {
	t.Helper()
	ref, err := MigrationOwnershipLegacyReferenceFor(owner)
	require.NoError(t, err)
	tx := MigrationOwnershipPartitionTransition{
		OperationID: "source/adopt", Operation: MigrationOwnershipPartitionSplit,
		RootManifestHash: owner.DescriptorHash, Generation: owner.Generation, LocalGroupID: owner.LocalGroupID,
		CatalogVersion: owner.CatalogVersion + 1, ConfigurationIndex: owner.ConfigurationIndex,
		Before: []MigrationOwnershipPartitionReference{ref}, After: []MigrationOwnershipPartition{partitionFromLegacy(owner)},
	}
	finalizePartitionTransition(t, &tx)
	ledger := []MigrationOwnershipState{owner}
	state, err := applyPartitionTransition(MigrationOwnershipPartitionState{}, ledger, tx, 6, tx.ConfigurationIndex)
	require.NoError(t, err)
	ref, err = MigrationOwnershipPartitionReferenceFor(state.Partitions[0])
	require.NoError(t, err)
	tx.OperationID, tx.Operation = "source/refresh", MigrationOwnershipPartitionRefresh
	tx.CatalogVersion++
	tx.ConfigurationIndex++
	tx.Before, tx.After = []MigrationOwnershipPartitionReference{ref}, []MigrationOwnershipPartition{state.Partitions[0]}
	finalizePartitionTransition(t, &tx)
	state, err = applyPartitionTransition(state, ledger, tx, 7, tx.ConfigurationIndex)
	require.NoError(t, err)
	require.ErrorIs(t, receipt.checkSourceOwner(ledger, state), errV4ParticipantEvidence)
	receipt.Prepare.CatalogVersion, receipt.Prepare.ConfigurationIndex = tx.CatalogVersion, tx.ConfigurationIndex
	require.NoError(t, receipt.checkSourceOwner(ledger, state))
}
