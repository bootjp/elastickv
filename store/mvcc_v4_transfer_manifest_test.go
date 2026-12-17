package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func ordinaryManifestHeader() *v4.JobHeader {
	return &v4.JobHeader{
		JobID: 1, BracketID: 1, SourceGroupID: 3, TargetGroupID: 4, OwnershipGeneration: "generation",
		SourceLineage: []byte("source"), TargetLineage: []byte("target"), SourceConfigurationIndex: 11, TargetConfigurationIndex: 12,
		RouteStart: []byte("m"), PhysicalStart: []byte("m"), DescriptorDigest: make([]byte, sha256.Size),
		SourceHoldID: []byte("hold1"), TargetHoldID: []byte("hold2"), HistoryFloor: 10, FencedCut: 40,
	}
}

func TestV4ManifestOversizedRawPage(t *testing.T) {
	ctx := t.Context()
	dst := newMVCCStore()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	calls := 0
	local := &MigrationV4BracketProjection{Header: h, SelectKey: func([]byte) (bool, error) {
		calls++
		return true, nil
	}}
	job, err := openV4TransferStaging(testV4Codec, header, verifyV4Fixture, local)
	require.NoError(t, err)
	limits := MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 512, Bytes: 1024}
	events := &v4.Events{Events: []*v4.Event{{
		RawKey: []byte("n"), OriginalTS: 20, Kind: v4Value, Payload: bytes.Repeat([]byte("x"), 2048),
	}}}
	eventDigest := sha256.Sum256(v4Wire(t, events))
	raw := v4Wire(t, &v4.Page{Sequence: 1, Terminal: true, HeaderDigest: job.headerDigest[:],
		EventDigest: eventDigest[:], OrderedEvents: events})
	require.NoError(t, testV4Codec.DecodePage(raw, new(v4.Page)))
	digest := sha256.Sum256(raw)
	auth := v4TestPageAuthority(job, limits, map[uint64]MigrationV4PageEvidence{1: {Digest: digest}})
	auth.Projection = local
	commitV4Opening(t, dst, job, auth)
	require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, limits, auth)
		require.NoError(t, err)
		_, err = target.StageHeader()
		require.NoError(t, err)
		before := maps.Clone(dst.memoryEntryScope(tx).staged.controlOverlay)
		ack, err := target.StagePage(raw, digest)
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, ack)
		require.Zero(t, calls)
		require.Equal(t, before, dst.memoryEntryScope(tx).staged.controlOverlay)
		return nil
	}))
}

func TestV4ManifestRejectsExcessEventsBeforeCallbacks(t *testing.T) {
	events := new(v4.Events)
	for i := range 1000 {
		events.Events = append(events.Events, &v4.Event{RawKey: []byte(fmt.Sprintf("n%03d", i)), OriginalTS: 20, Kind: v4Delete})
	}
	requireManifestBudgetRejection(t, MigrationV4PageLimits{ScanRows: 1, Rows: 1, KeyBytes: 65536, Bytes: 65536}, events)
}

func TestV4ManifestRejectsKeyBytesBeforeCallbacks(t *testing.T) {
	for _, lengths := range [][]int{{65}, {32, 33}} {
		events := new(v4.Events)
		for _, n := range lengths {
			events.Events = append(events.Events, &v4.Event{RawKey: bytes.Repeat([]byte("n"), n), OriginalTS: 20, Kind: v4Delete})
		}
		limit := len(lengths) + 1
		requireManifestBudgetRejection(t, MigrationV4PageLimits{ScanRows: limit, Rows: limit, KeyBytes: 64, Bytes: 4096}, events)
	}
}

func requireManifestBudgetRejection(t *testing.T, limits MigrationV4PageLimits, events *v4.Events) {
	t.Helper()
	dst := newMVCCStore()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	local := &MigrationV4BracketProjection{Header: h, SelectKey: func([]byte) (bool, error) {
		t.Fatal("selector ran on an over-budget page")
		return false, nil
	}}
	job, err := openV4TransferStaging(testV4Codec, header, verifyV4Fixture, local)
	require.NoError(t, err)
	auth := v4TestPageAuthority(job, limits, nil)
	auth.Projection = local
	auth.SourcePageEvidence = func(context.Context, [32]byte, uint64, MigrationV4PageLimits) (MigrationV4PageEvidence, error) {
		t.Fatal("evidence lookup ran on an over-budget page")
		return MigrationV4PageEvidence{}, nil
	}
	eventDigest := sha256.Sum256(v4Wire(t, events))
	raw := v4Wire(t, &v4.Page{Sequence: 1, Terminal: true, HeaderDigest: job.headerDigest[:], EventDigest: eventDigest[:], OrderedEvents: events})
	require.Less(t, len(raw), limits.Bytes)
	require.NoError(t, testV4Codec.DecodePage(raw, new(v4.Page)))
	commitV4Opening(t, dst, job, auth)
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 2, func(tx context.Context) error {
		session, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, limits, auth)
		require.NoError(t, err)
		_, err = session.StageHeader()
		require.NoError(t, err)
		before := maps.Clone(dst.memoryEntryScope(tx).staged.controlOverlay)
		ack, err := session.StagePage(raw, sha256.Sum256(raw))
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, ack)
		require.Equal(t, before, dst.memoryEntryScope(tx).staged.controlOverlay)
		return nil
	}))
}

func TestV4ManifestOrdinaryTransfer(t *testing.T) {
	src, dst := newMVCCStore(), openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	local := &MigrationV4BracketProjection{Header: h.Clone(), SelectKey: func(key []byte) (bool, error) {
		return !bytes.Equal(key, []byte("p")), nil
	}}
	job, err := openV4TransferStaging(testV4Codec, header, verifyV4Fixture, local)
	require.NoError(t, err)
	profile := MigrationV4PageLimits{ScanRows: 2, Rows: 1, KeyBytes: 512, Bytes: 1024}
	receipts := map[uint64]MigrationV4PageEvidence{}
	auth := v4TestPageAuthority(job, profile, receipts)
	auth.Projection, auth.ResolveSource = local, ordinaryV4Fixture
	// Route ownership for an ordinary payload does not depend on alias encoding.
	payload := MarshalListMetaDelta(ListMetaDelta{LenDelta: 2})
	require.NoError(t, src.PutAt(ctx, []byte("n"), payload, 10, 90))
	require.NoError(t, src.DeleteAt(ctx, []byte("n"), 20))
	require.NoError(t, src.PutAt(ctx, []byte("p"), []byte("excluded"), 20, 0))
	require.NoError(t, src.PutAt(ctx, []byte("z"), []byte{}, 30, 0))
	var pages [][]byte
	var seal *v4.Seal
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, header, profile, auth)
		require.NoError(t, err)
		var prior *v4.Cursor
		for seq := uint64(1); seq <= 5; seq++ {
			raw, receipt, err := source.ExportPageEvidence(seq, prior)
			require.NoError(t, err)
			receipts[seq], pages = receipt, append(pages, raw)
			var page v4.Page
			require.NoError(t, testV4Codec.DecodePage(raw, &page))
			prior = page.NextCursor
			if page.Terminal {
				break
			}
		}
		seal, err = source.SourceSeal()
		return err
	}))
	require.Len(t, pages, 4)
	require.EqualValues(t, 3, seal.EventCount)
	commitV4Opening(t, dst, job, auth)
	require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		wrong := auth
		wrong.Projection = &MigrationV4BracketProjection{Header: h.Clone(), SelectKey: local.SelectKey}
		wrong.Projection.Header.DescriptorDigest[0]++
		_, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, profile, wrong)
		require.ErrorIs(t, err, ErrMigrationOwnership)
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, profile, auth)
		require.NoError(t, err)
		_, err = target.StageHeader()
		require.NoError(t, err)
		before := dst.raftEntryScopeFrom(tx).batch.Len()
		var forged v4.Page
		require.NoError(t, testV4Codec.DecodePage(pages[0], &forged))
		forged.OrderedEvents.Events[0].RawKey = []byte("p")
		forged.NextCursor.RawKey = []byte("p")
		eventDigest := sha256.Sum256(v4Wire(t, forged.OrderedEvents))
		forged.EventDigest = eventDigest[:]
		wire := v4Wire(t, &forged)
		prev := receipts[1]
		receipts[1] = MigrationV4PageEvidence{Digest: sha256.Sum256(wire)}
		_, err = target.StagePage(wire, receipts[1].Digest)
		require.ErrorIs(t, err, errV4Stream)
		receipts[1] = prev
		require.Equal(t, before, dst.raftEntryScopeFrom(tx).batch.Len())
		_, err = dst.ReadRaftControlMetadata(tx, job.key('p', 1))
		require.ErrorIs(t, err, ErrKeyNotFound)
		for _, page := range pages {
			digest := sha256.Sum256(page)
			ack, err := target.StagePage(page, digest)
			require.NoError(t, err)
			retry, err := target.StagePage(page, digest)
			require.NoError(t, err)
			require.Equal(t, ack, retry)
		}
		return target.StageSeal(v4Wire(t, seal))
	}))
	// A subsequent held split selects a narrower interval from the sealed
	// view, retaining the value at the floor and the newer tombstone.
	next := h.Clone()
	next.JobID++
	next.SourceGroupID, next.TargetGroupID = h.TargetGroupID, h.SourceGroupID
	next.SourceLineage, next.TargetLineage = h.TargetLineage, h.SourceLineage
	next.RouteEnd, next.PhysicalEnd = []byte("q"), []byte("q")
	nextHeader := v4Wire(t, &v4.AuthenticatedHeader{Header: next, AuthorityProof: []byte("fixture")})
	nextLocal := &MigrationV4BracketProjection{Header: next, SelectKey: local.SelectKey}
	nextJob, err := openV4TransferStaging(testV4Codec, nextHeader, verifyV4Fixture, nextLocal)
	require.NoError(t, err)
	nextAuth := v4TestPageAuthority(nextJob, profile, nil)
	nextAuth.Projection = nextLocal
	nextAuth.ResolveSource = func(context.Context, *v4.JobHeader) (MigrationV4SourceSelection, error) {
		return MigrationV4SourceSelection{ImportedHeader: h, ImportedProjection: local}, nil
	}
	require.NoError(t, dst.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, dst, next.SourceGroupID, nextHeader, profile, nextAuth)
		require.NoError(t, err)
		got, err := source.SourceSeal()
		require.NoError(t, err)
		require.EqualValues(t, 2, got.EventCount)
		return nil
	}))
}
