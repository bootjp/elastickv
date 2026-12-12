package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func ordinaryManifestHeader() *pb.MigrationV4JobHeader {
	return &pb.MigrationV4JobHeader{
		JobId: 1, BracketId: 1, SourceGroupId: 3, TargetGroupId: 4, OwnershipGeneration: "generation",
		SourceLineage: []byte("source"), TargetLineage: []byte("target"), SourceConfigurationIndex: 11, TargetConfigurationIndex: 12,
		RouteStart: []byte("m"), PhysicalStart: []byte("m"), DescriptorDigest: make([]byte, sha256.Size),
		SourceHoldId: []byte("hold1"), TargetHoldId: []byte("hold2"), HistoryFloor: 10, FencedCut: 40,
	}
}

func TestV4ManifestOversizedRawPage(t *testing.T) {
	ctx := t.Context()
	dst := newMVCCStore()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	calls := 0
	local := &MigrationV4BracketProjection{Header: h, SelectKey: func([]byte) (bool, error) {
		calls++
		return true, nil
	}}
	job, err := openV4TransferStaging(header, verifyV4Fixture, local)
	require.NoError(t, err)
	limits := MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 512, Bytes: 1024}
	events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{{
		RawKey: []byte("n"), OriginalTs: 20, Kind: v4Value, Payload: bytes.Repeat([]byte("x"), 2048),
	}}}
	eventDigest := sha256.Sum256(v4Wire(t, events))
	raw := v4Wire(t, &pb.MigrationV4Page{Sequence: 1, Terminal: true, HeaderDigest: job.headerDigest[:],
		EventDigest: eventDigest[:], OrderedEvents: events})
	require.NoError(t, pb.UnmarshalMigrationV4(raw, new(pb.MigrationV4Page)))
	digest := sha256.Sum256(raw)
	auth := v4TestPageAuthority(job, limits, map[uint64]MigrationV4PageEvidence{1: {Digest: digest}})
	auth.Projection = local
	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, limits, auth)
		require.NoError(t, err)
		ack, err := target.StagePage(raw, digest)
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, ack)
		require.Zero(t, calls)
		require.Empty(t, dst.memoryEntryScope(tx).staged.controlOverlay)
		return nil
	}))
}

func TestV4ManifestRejectsExcessEventsBeforeCallbacks(t *testing.T) {
	events := new(pb.MigrationV4Events)
	for i := range 1000 {
		events.Events = append(events.Events, &pb.MigrationV4Event{RawKey: []byte(fmt.Sprintf("n%03d", i)), OriginalTs: 20, Kind: v4Delete})
	}
	requireManifestBudgetRejection(t, MigrationV4PageLimits{ScanRows: 1, Rows: 1, KeyBytes: 65536, Bytes: 65536}, events)
}

func TestV4ManifestRejectsKeyBytesBeforeCallbacks(t *testing.T) {
	for _, lengths := range [][]int{{65}, {32, 33}} {
		events := new(pb.MigrationV4Events)
		for _, n := range lengths {
			events.Events = append(events.Events, &pb.MigrationV4Event{RawKey: bytes.Repeat([]byte("n"), n), OriginalTs: 20, Kind: v4Delete})
		}
		limit := len(lengths) + 1
		requireManifestBudgetRejection(t, MigrationV4PageLimits{ScanRows: limit, Rows: limit, KeyBytes: 64, Bytes: 4096}, events)
	}
}

func requireManifestBudgetRejection(t *testing.T, limits MigrationV4PageLimits, events *pb.MigrationV4Events) {
	t.Helper()
	dst := newMVCCStore()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	local := &MigrationV4BracketProjection{Header: h, SelectKey: func([]byte) (bool, error) {
		t.Fatal("selector ran on an over-budget page")
		return false, nil
	}}
	job, err := openV4TransferStaging(header, verifyV4Fixture, local)
	require.NoError(t, err)
	auth := v4TestPageAuthority(job, limits, nil)
	auth.Projection = local
	auth.SourcePageEvidence = func(context.Context, [32]byte, uint64, MigrationV4PageLimits) (MigrationV4PageEvidence, error) {
		t.Fatal("evidence lookup ran on an over-budget page")
		return MigrationV4PageEvidence{}, nil
	}
	eventDigest := sha256.Sum256(v4Wire(t, events))
	raw := v4Wire(t, &pb.MigrationV4Page{Sequence: 1, Terminal: true, HeaderDigest: job.headerDigest[:], EventDigest: eventDigest[:], OrderedEvents: events})
	require.Less(t, len(raw), limits.Bytes)
	require.NoError(t, pb.UnmarshalMigrationV4(raw, new(pb.MigrationV4Page)))
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		session, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, limits, auth)
		require.NoError(t, err)
		ack, err := session.StagePage(raw, sha256.Sum256(raw))
		require.ErrorIs(t, err, ErrInvalidExportBudget)
		require.Nil(t, ack)
		require.Empty(t, dst.memoryEntryScope(tx).staged.controlOverlay)
		return nil
	}))
}

func TestV4ManifestOrdinaryTransfer(t *testing.T) {
	src, dst := newMVCCStore(), openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	h := ordinaryManifestHeader()
	header := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	local := &MigrationV4BracketProjection{Header: proto.CloneOf(h), SelectKey: func(key []byte) (bool, error) {
		return !bytes.Equal(key, []byte("p")), nil
	}}
	job, err := openV4TransferStaging(header, verifyV4Fixture, local)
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
	var seal *pb.MigrationV4Seal
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupId, header, profile, auth)
		require.NoError(t, err)
		var prior *pb.MigrationV4Cursor
		for seq := uint64(1); seq <= 5; seq++ {
			raw, receipt, err := source.ExportPageEvidence(seq, prior)
			require.NoError(t, err)
			receipts[seq], pages = receipt, append(pages, raw)
			var page pb.MigrationV4Page
			require.NoError(t, pb.UnmarshalMigrationV4(raw, &page))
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
	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		wrong := auth
		wrong.Projection = &MigrationV4BracketProjection{Header: proto.CloneOf(h), SelectKey: local.SelectKey}
		wrong.Projection.Header.DescriptorDigest[0]++
		_, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, profile, wrong)
		require.ErrorIs(t, err, ErrMigrationOwnership)
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupId, header, profile, auth)
		require.NoError(t, err)
		var forged pb.MigrationV4Page
		require.NoError(t, pb.UnmarshalMigrationV4(pages[0], &forged))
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
		_, err = dst.ReadRaftControlMetadata(tx, job.key('h', 0))
		require.ErrorIs(t, err, ErrKeyNotFound)
		for _, page := range pages {
			digest := sha256.Sum256(page)
			ack, err := target.StagePage(page, digest)
			require.NoError(t, err)
			retry, err := target.StagePage(page, digest)
			require.NoError(t, err)
			require.True(t, proto.Equal(ack, retry))
		}
		return target.StageSeal(v4Wire(t, seal))
	}))
	// A subsequent held split selects a narrower interval from the sealed
	// view, retaining the value at the floor and the newer tombstone.
	next := proto.CloneOf(h)
	next.JobId++
	next.SourceGroupId, next.TargetGroupId = h.TargetGroupId, h.SourceGroupId
	next.SourceLineage, next.TargetLineage = h.TargetLineage, h.SourceLineage
	next.RouteEnd, next.PhysicalEnd = []byte("q"), []byte("q")
	nextHeader := v4Wire(t, &pb.MigrationV4AuthenticatedHeader{Header: next, AuthorityProof: []byte("fixture")})
	nextLocal := &MigrationV4BracketProjection{Header: next, SelectKey: local.SelectKey}
	nextJob, err := openV4TransferStaging(nextHeader, verifyV4Fixture, nextLocal)
	require.NoError(t, err)
	nextAuth := v4TestPageAuthority(nextJob, profile, nil)
	nextAuth.Projection = nextLocal
	nextAuth.ResolveSource = func(context.Context, *pb.MigrationV4JobHeader) (MigrationV4SourceSelection, error) {
		return MigrationV4SourceSelection{ImportedHeader: h, ImportedProjection: local}, nil
	}
	require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		source, err := OpenMigrationV4Transfer(tx, dst, next.SourceGroupId, nextHeader, profile, nextAuth)
		require.NoError(t, err)
		got, err := source.SourceSeal()
		require.NoError(t, err)
		require.EqualValues(t, 2, got.EventCount)
		return nil
	}))
}
