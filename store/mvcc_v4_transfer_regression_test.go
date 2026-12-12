package store

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestV4TransferRejectsUnauthenticatedPage(t *testing.T) {
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("d", "m", 12, 40)
	h.JobId, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, limits, v4TestPageAuthority(job, limits, nil))
		require.NoError(t, err)
		_, err = target.StagePage(raw, sha256.Sum256(raw))
		require.ErrorIs(t, err, ErrMigrationOwnership)
		_, err = dst.ReadRaftControlMetadata(tx, job.key('h', 0))
		require.ErrorIs(t, err, ErrKeyNotFound)
		return nil
	}))
}

func TestV4TransferMoveBackExportsSelectedAbsence(t *testing.T) {
	for _, name := range []string{"memory", "pebble-v1", "pebble-v2"} {
		t.Run(name, func(t *testing.T) {
			var src projectionTestStore
			switch name {
			case "memory":
				src = newMVCCStore()
			case "pebble-v1":
				src = openTestMemComparableStore(t, pebbleLegacyKeys)
			case "pebble-v2":
				src = openTestMemComparableStore(t, pebbleMemComparableKeys)
			}
			checkV4MoveBackTransfer(t, src)
		})
	}
}

func checkV4MoveBackTransfer(t *testing.T, src projectionTestStore) {
	t.Helper()
	ctx := t.Context()
	origin := newMVCCStore()
	applier := raftEntryApplier(t, src)
	meta := raftMetadata(t, src)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, origin.PutAt(ctx, key, []byte("base"), 10, 0))
	require.NoError(t, origin.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
	require.NoError(t, src.PutAt(ctx, key, []byte("old owner"), 8, 0))
	h := projectionHeader("d", "m", 12, 40)
	h.JobId, h.OwnershipGeneration = 1, "private"
	old, _ := v4StageFixture(t, h)
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	_, pages := projectionPages(t, origin, h, limits)
	seal, err := v4SourceSeal(t, old, origin, limits)
	require.NoError(t, err)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		for _, raw := range pages {
			_, err := old.stagePage(tx, meta, raw, sha256.Sum256(raw))
			require.NoError(t, err)
		}
		return old.stageSeal(tx, meta, v4Wire(t, seal))
	}))
	next := proto.CloneOf(h)
	next.JobId, next.OwnershipGeneration = 2, "move-back"
	next.SourceGroupId, next.TargetGroupId = h.TargetGroupId, h.SourceGroupId
	next.SourceLineage, next.TargetLineage = h.TargetLineage, h.SourceLineage
	header := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: next, AuthorityProof: []byte("fixture")})
	live := MigrationV4TransferAuthority{
		VerifyHeader: verifyV4Fixture,
		PageProfile: func(context.Context, [32]byte) (MigrationV4PageLimits, error) {
			return limits, nil
		},
		ResolveSource: func(context.Context, *pb.MigrationV4JobHeader) (MigrationV4SourceSelection, error) {
			return MigrationV4SourceSelection{ImportedHeader: h}, nil
		},
	}
	require.NoError(t, applier.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		noSource := MigrationV4TransferAuthority{VerifyHeader: verifyV4Fixture}
		_, err := OpenMigrationV4Transfer(tx, meta, next.SourceGroupId, header, limits, noSource)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		stale := proto.CloneOf(h)
		stale.OwnershipGeneration = "different"
		staleAuthority := live
		staleAuthority.ResolveSource = func(context.Context, *pb.MigrationV4JobHeader) (MigrationV4SourceSelection, error) {
			return MigrationV4SourceSelection{ImportedHeader: stale}, nil
		}
		_, err = OpenMigrationV4Transfer(tx, meta, next.SourceGroupId, header, limits, staleAuthority)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		laterCut := proto.CloneOf(next)
		laterCut.FencedCut++
		laterHeader := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: laterCut, AuthorityProof: []byte("fixture")})
		_, err = OpenMigrationV4Transfer(tx, meta, next.SourceGroupId, laterHeader, limits, live)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		source, err := OpenMigrationV4Transfer(tx, meta, next.SourceGroupId, header, limits, live)
		require.NoError(t, err)
		raw, _, err := source.ExportPage(1, nil)
		require.NoError(t, err)
		var page pb.MigrationV4Page
		require.NoError(t, pb.UnmarshalMigrationV4(raw, &page))
		require.Len(t, page.OrderedEvents.Events, 1)
		require.Equal(t, v4Absent, page.OrderedEvents.Events[0].Kind)
		require.EqualValues(t, 20, page.OrderedEvents.Events[0].OriginalTs)
		actual, err := source.SourceSeal()
		require.NoError(t, err)
		require.Equal(t, seal.EventCount, actual.EventCount)
		require.Equal(t, seal.StreamDigest, actual.StreamDigest)
		return nil
	}))
}

func TestV4IndexedMemoryPageDoesNotCopyBaseTree(t *testing.T) {
	ctx := t.Context()
	src := newMVCCStore()
	h := projectionHeader("d", "m", 12, 40)
	h.JobId, h.OwnershipGeneration = 1, "private"
	job, _ := v4StageFixture(t, h)
	for i := range 4096 {
		require.NoError(t, src.PutAt(ctx, []byte(fmt.Sprintf("unrelated/%04d", i)), []byte("v"), 10, 0))
	}
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, src.PutAt(ctx, key, []byte("published"), 10, 0))
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		require.NoError(t, src.ApplyMutationsRaftAt(tx, []*KVPairMutation{{Op: OpTypePut, Key: key, Value: []byte("indexed")}}, nil, 15, 20, 1))
		allocs := testing.AllocsPerRun(3, func() {
			page, err := job.page(tx, src, 1, nil, limits)
			require.NoError(t, err)
			require.Len(t, page.OrderedEvents.Events, 1)
			require.Equal(t, []byte("indexed"), page.OrderedEvents.Events[0].Payload)
		})
		require.Less(t, allocs, float64(512))
		page, err := job.page(tx, src, 2, &pb.MigrationV4Cursor{RawKey: key, OriginalTs: 20}, limits)
		require.NoError(t, err)
		require.Len(t, page.OrderedEvents.Events, 1)
		require.Equal(t, []byte("published"), page.OrderedEvents.Events[0].Payload)
		seal, err := job.sourceSeal(tx, src, limits)
		require.NoError(t, err)
		require.EqualValues(t, 2, seal.EventCount)
		return nil
	}))
}

func TestV4TransferAuthenticatesScanOnlyCursor(t *testing.T) {
	ctx := t.Context()
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("w", "z", 12, 40)
	h.JobId, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	other := LegacyListMetaDeltaKey([]byte("a"), 20, 0)
	require.NoError(t, src.PutAt(ctx, other, []byte("outside route"), 20, 0))
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	digest := sha256.Sum256(raw)
	var changed pb.MigrationV4Page
	require.NoError(t, pb.UnmarshalMigrationV4(raw, &changed))
	require.Empty(t, changed.OrderedEvents.Events)
	require.EqualValues(t, 20, changed.NextCursor.GetOriginalTs())
	authority := v4TestPageAuthority(job, limits, map[uint64]MigrationV4PageEvidence{1: {Digest: digest, Skipped: []*pb.MigrationV4Cursor{proto.CloneOf(changed.NextCursor)}}})
	changed.NextCursor.OriginalTs--
	forged := v4Wire(t, &changed)
	require.NoError(t, pb.UnmarshalMigrationV4(forged, &pb.MigrationV4Page{}))
	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, limits, authority)
		require.NoError(t, err)
		ack, err := target.StagePage(forged, sha256.Sum256(forged))
		require.ErrorIs(t, err, errV4Stream)
		require.Nil(t, ack)
		_, err = dst.ReadRaftControlMetadata(tx, job.key('h', 0))
		require.ErrorIs(t, err, ErrKeyNotFound)
		ack, err = target.StagePage(raw, digest)
		require.NoError(t, err)
		require.Equal(t, digest[:], ack.PageDigest)
		return nil
	}))
}

func TestV4TransferRejectsForgedSkippedCharge(t *testing.T) {
	ctx := t.Context()
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("w", "z", 5, 30)
	h.JobId, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	// Two hidden positions precede the only event. Neither position is in
	// the wire page, whose last examined position equals the event cursor.
	skippedKey := LegacyListMetaDeltaKey([]byte("a"), 20, 0)
	eventKey := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	for _, ts := range []uint64{10, 20} {
		require.NoError(t, src.PutAt(ctx, skippedKey, []byte("outside"), ts, 0))
	}
	require.NoError(t, src.PutAt(ctx, eventKey, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))

	profile := MigrationV4PageLimits{3, 1, 1024, 2048}
	sourceAuthority := v4TestPageAuthority(job, profile, nil)
	sourceAuthority.ResolveSource = ordinaryV4Fixture
	var raw []byte
	var receipt MigrationV4PageEvidence
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupId, header, MigrationV4PageLimits{}, sourceAuthority)
		require.NoError(t, err)
		raw, receipt, err = source.ExportPageEvidence(1, nil)
		return err
	}))
	require.Len(t, receipt.Skipped, 2)
	var page pb.MigrationV4Page
	require.NoError(t, pb.UnmarshalMigrationV4(raw, &page))
	require.Len(t, page.OrderedEvents.Events, 1)
	require.Equal(t, eventKey, page.NextCursor.RawKey)

	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		for _, budget := range []MigrationV4PageLimits{
			{2, 1, 1024, 2048},
			{3, 1, len(eventKey) + len(skippedKey), 2048},
		} {
			// A digest over just the wire page still matches after an
			// intermediary drops one skipped position from its claim.
			forged := receipt
			forged.Skipped = receipt.Skipped[1:]
			require.Equal(t, receipt.Digest, forged.Digest)
			digestOnly := v4TestPageAuthority(job, budget, nil)
			target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, profile, digestOnly)
			require.NoError(t, err)
			ack, err := target.StagePage(raw, forged.Digest)
			require.ErrorIs(t, err, ErrMigrationOwnership)
			require.Nil(t, ack)

			// When the authority supplies all positions, the same page
			// exceeds the authenticated budget in spite of local limits.
			authority := v4TestPageAuthority(job, budget, map[uint64]MigrationV4PageEvidence{1: receipt})
			target, err = OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, profile, authority)
			require.NoError(t, err)
			ack, err = target.StagePage(raw, forged.Digest)
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			require.Nil(t, ack)
		}
		_, err := dst.ReadRaftControlMetadata(tx, job.key('l', 0))
		require.ErrorIs(t, err, ErrKeyNotFound)
		valid := v4TestPageAuthority(job, profile, map[uint64]MigrationV4PageEvidence{1: receipt})
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, MigrationV4PageLimits{}, valid)
		require.NoError(t, err)
		_, err = target.StagePage(raw, receipt.Digest)
		return err
	}))
}
