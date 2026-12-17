package store

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV4BoundSourcePartition(t *testing.T) {
	ctx := t.Context()
	prepare := func(role string) (*pebbleStore, v4ParticipantPrepare) {
		f := openParticipantFixture(t, "pebble", t.TempDir(), role)
		p, e := f.seedHistory(t, role, 5, true, true)
		p.DrainedBracketID = 42
		e.Fence, e.Capacity.Applied = p.v4ParticipantFence, 9
		f.putEvidence(t, 9, e)
		_, err := applyV4ParticipantPrepare(ctx, f, 10, p)
		require.NoError(t, err)
		db, ok := f.MVCCStore.(*pebbleStore)
		require.True(t, ok)
		return db, p
	}
	src, p := prepare(v4SourceRole)
	dst, q := prepare(v4TargetRole)
	target, err := dst.ReadV4PreparedCut(ctx, q.Target, q.JobID)
	require.NoError(t, err)
	readSource := func() (V4PreparedCut, error) { return src.ReadV4PreparedCut(ctx, p.Source, p.JobID) }
	_, err = readSource()
	require.ErrorIs(t, err, errV4ParticipantEvidence)

	owner := MigrationOwnershipState{
		JobID: p.JobID, LocalGroupID: p.Source.Group, OwnerGroupID: p.Source.Group,
		Role: MigrationOwner, Generation: p.OwnershipGeneration, WriteFloorKnown: true,
		ConfigurationIndex: p.ConfigurationIndex, CatalogVersion: p.CatalogVersion, AppliedIndex: 5,
		SourceTrackerVersion: 2, SourceAppliedIndex: 5, RouteID: p.ChildRouteID, ParentRouteID: p.ParentRouteID,
		RouteStart: p.ChildStart, RouteEnd: p.ChildEnd, DescriptorHash: p.ChildHash[:],
		Receipts: []MigrationOwnershipReceipt{{Operation: MigrationOwnershipAcquire,
			CatalogVersion: p.CatalogVersion, ConfigurationIndex: p.ConfigurationIndex,
			AppliedIndex: 5, DescriptorHash: p.ChildHash[:]}},
	}
	writeOwner := func() {
		raw, err := encodeMigrationOwnership([]MigrationOwnershipState{owner})
		require.NoError(t, err)
		require.NoError(t, src.db.Set(src.keys.meta(migrationOwnershipMetaKeyBytes), raw, pebble.Sync))
	}
	writeOwner()
	source, err := readSource()
	require.NoError(t, err)
	d, err := V4DecisionFromCuts(source, target, p.JobID, p.Attempt)
	require.NoError(t, err)
	require.NoError(t, source.VerifyV4SourcePartition(d, 0))
	left, right, err := d.V4TransferHolds(source, target, 0, 42)
	require.NoError(t, err)
	require.Equal(t, p.Hold, left)
	require.Equal(t, q.Hold, right)
	_, _, err = d.V4TransferHolds(source, target, 0, 41)
	require.ErrorIs(t, err, errV4ParticipantEvidence)
	_, _, err = d.V4TransferHolds(source, source, 0, 42)
	require.ErrorIs(t, err, errV4ParticipantEvidence)
	require.ErrorIs(t, target.VerifyV4SourcePartition(d, 0), errV4ParticipantEvidence)
	receiptOnly := V4PreparedCut{participant: source.participant}
	require.ErrorIs(t, receiptOnly.VerifyV4SourcePartition(d, 0), errV4ParticipantEvidence)
	for _, change := range []func(*V4PrepareDecision){
		func(d *V4PrepareDecision) { d.JobID++ },
		func(d *V4PrepareDecision) { d.Attempt[0]++ },
		func(d *V4PrepareDecision) { d.ChildStart = []byte("n") },
		func(d *V4PrepareDecision) { d.Source.Group++ },
		func(d *V4PrepareDecision) { d.OwnershipGeneration += "x" },
		func(d *V4PrepareDecision) { d.PairDigest = [32]byte{} },
	} {
		bad := d
		change(&bad)
		require.ErrorIs(t, source.VerifyV4SourcePartition(bad, 0), errV4ParticipantEvidence)
	}

	owner.MinWriteTSExclusive = 7
	writeOwner()
	next, err := readSource()
	require.NoError(t, err)
	require.NoError(t, next.VerifyV4SourcePartition(d, 7))
	require.ErrorIs(t, next.VerifyV4SourcePartition(d, 0), errV4ParticipantEvidence)
	require.ErrorIs(t, source.VerifyV4SourcePartition(d, 7), errV4ParticipantEvidence)
	require.NoError(t, source.VerifyV4SourcePartition(d, 0))
}
