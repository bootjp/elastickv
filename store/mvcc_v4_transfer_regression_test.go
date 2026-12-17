package store

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4TransferRejectsUnauthenticatedPage(t *testing.T) {
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("d", "m", 12, 40)
	h.JobID, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	commitV4Opening(t, dst, job, v4TestPageAuthority(job, limits, nil))
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 2, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, limits, v4TestPageAuthority(job, limits, nil))
		require.NoError(t, err)
		_, err = target.StageHeader()
		require.NoError(t, err)
		before := maps.Clone(dst.memoryEntryScope(tx).staged.controlOverlay)
		_, err = target.StagePage(raw, sha256.Sum256(raw))
		require.ErrorIs(t, err, ErrMigrationOwnership)
		require.Equal(t, before, dst.memoryEntryScope(tx).staged.controlOverlay)
		_, err = dst.ReadRaftControlMetadata(tx, job.key('p', 1))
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
	h.JobID, h.OwnershipGeneration = 1, "private"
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
	next := h.Clone()
	next.JobID, next.OwnershipGeneration = 2, "move-back"
	next.SourceGroupID, next.TargetGroupID = h.TargetGroupID, h.SourceGroupID
	next.SourceLineage, next.TargetLineage = h.TargetLineage, h.SourceLineage
	header := v4Wire(t, &v4.AuthenticatedHeader{Header: next, AuthorityProof: []byte("fixture")})
	live := MigrationV4TransferAuthority{
		Codec:        testV4Codec,
		VerifyHeader: verifyV4Fixture,
		PageProfile: func(context.Context, [32]byte) (MigrationV4PageLimits, error) {
			return limits, nil
		},
		ResolveSource: func(context.Context, *v4.JobHeader) (MigrationV4SourceSelection, error) {
			return MigrationV4SourceSelection{ImportedHeader: h}, nil
		},
	}
	require.NoError(t, applier.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		noSource := MigrationV4TransferAuthority{Codec: testV4Codec, VerifyHeader: verifyV4Fixture}
		_, err := OpenMigrationV4Transfer(tx, meta, next.SourceGroupID, header, limits, noSource)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		stale := h.Clone()
		stale.OwnershipGeneration = "different"
		staleAuthority := live
		staleAuthority.ResolveSource = func(context.Context, *v4.JobHeader) (MigrationV4SourceSelection, error) {
			return MigrationV4SourceSelection{ImportedHeader: stale}, nil
		}
		_, err = OpenMigrationV4Transfer(tx, meta, next.SourceGroupID, header, limits, staleAuthority)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		laterCut := next.Clone()
		laterCut.FencedCut++
		laterHeader := v4Wire(t, &v4.AuthenticatedHeader{Header: laterCut, AuthorityProof: []byte("fixture")})
		_, err = OpenMigrationV4Transfer(tx, meta, next.SourceGroupID, laterHeader, limits, live)
		require.ErrorIs(t, err, ErrMigrationOwnership)

		source, err := OpenMigrationV4Transfer(tx, meta, next.SourceGroupID, header, limits, live)
		require.NoError(t, err)
		raw, _, err := source.ExportPage(1, nil)
		require.NoError(t, err)
		var page v4.Page
		require.NoError(t, testV4Codec.DecodePage(raw, &page))
		require.Len(t, page.OrderedEvents.Events, 1)
		require.Equal(t, v4Absent, page.OrderedEvents.Events[0].Kind)
		require.EqualValues(t, 20, page.OrderedEvents.Events[0].OriginalTS)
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
	h.JobID, h.OwnershipGeneration = 1, "private"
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
		page, err := job.page(tx, src, 2, &v4.Cursor{RawKey: key, OriginalTS: 20}, limits)
		require.NoError(t, err)
		require.Len(t, page.OrderedEvents.Events, 1)
		require.Equal(t, []byte("published"), page.OrderedEvents.Events[0].Payload)
		seal, err := job.sourceSeal(tx, src, limits)
		require.NoError(t, err)
		require.EqualValues(t, 2, seal.EventCount)
		return nil
	}))
}

func TestV4TransferRequiresExactScanOnlyEvidence(t *testing.T) {
	ctx := t.Context()
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("w", "z", 12, 40)
	h.JobID, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	other := LegacyListMetaDeltaKey([]byte("a"), 20, 0)
	require.NoError(t, src.PutAt(ctx, other, []byte("outside route"), 20, 0))
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	digest := sha256.Sum256(raw)
	var changed v4.Page
	require.NoError(t, testV4Codec.DecodePage(raw, &changed))
	require.Empty(t, changed.OrderedEvents.Events)
	require.True(t, changed.Terminal)
	changed.Terminal = false
	changed.NextCursor = &v4.Cursor{RawKey: other, OriginalTS: 20}
	forged := v4Wire(t, &changed)
	forgedDigest := sha256.Sum256(forged)
	receipts := map[uint64]MigrationV4PageEvidence{1: {Digest: forgedDigest}}
	authority := v4TestPageAuthority(job, limits, receipts)
	commitV4Opening(t, dst, job, authority)
	require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, limits, authority)
		require.NoError(t, err)
		_, err = target.StageHeader()
		require.NoError(t, err)
		before := maps.Clone(dst.memoryEntryScope(tx).staged.controlOverlay)
		ack, err := target.StagePage(forged, forgedDigest)
		require.ErrorIs(t, err, errV4Stream)
		require.Nil(t, ack)
		owned := &v4.Cursor{RawKey: LegacyListMetaDeltaKey([]byte("x"), 20, 0), OriginalTS: 20}
		receipts[1] = MigrationV4PageEvidence{Digest: digest, Skipped: []*v4.Cursor{owned}}
		_, err = target.StagePage(raw, digest)
		require.ErrorIs(t, err, errV4Stream)
		require.Equal(t, before, dst.memoryEntryScope(tx).staged.controlOverlay)
		receipts[1] = MigrationV4PageEvidence{Digest: forgedDigest, Skipped: []*v4.Cursor{changed.NextCursor}}
		ack, err = target.StagePage(forged, forgedDigest)
		require.NoError(t, err)
		require.Equal(t, forgedDigest[:], ack.PageDigest)
		return nil
	}))
}

func TestV4TransferSparseScanFailsClosed(t *testing.T) {
	ctx := t.Context()
	src := newMVCCStore()
	h := projectionHeader("w", "z", 5, 30)
	h.JobID, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	for _, name := range []string{"a", "b", "x"} {
		key := LegacyListMetaDeltaKey([]byte(name), 20, 0)
		require.NoError(t, src.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
	}
	profile := MigrationV4PageLimits{2, 1, 1024, 2048}
	authority := v4TestPageAuthority(job, profile, nil)
	authority.ResolveSource = ordinaryV4Fixture
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, header, profile, authority)
		require.NoError(t, err)
		raw, receipt, err := source.ExportPageEvidence(1, nil)
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, raw)
		require.Zero(t, receipt)
		seal, err := source.SourceSeal()
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, seal)
		return nil
	}))
}
