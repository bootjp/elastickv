package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func restoredRouteDigest(t *testing.T) []byte {
	t.Helper()
	hash, err := distribution.OwnershipPartitionDescriptorHash(distribution.RouteDescriptor{RouteID: 3, GroupID: 7, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15})
	require.NoError(t, err)
	return hash
}

func stageRestoredGeneration(t *testing.T, st store.MVCCStore) distribution.MigrationDecision {
	t.Helper()
	encode := func(m proto.Message) []byte {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
		require.NoError(t, err)
		return raw
	}
	id := guardedNewPolicy().Identity
	h := &pb.MigrationV4JobHeader{JobId: 3, SourceGroupId: 8, TargetGroupId: 7, BracketId: uint64(distribution.MigrationFamilyUser),
		SourceLineage: []byte("source"), TargetLineage: id.Cluster[:], OwnershipGeneration: "0123456789abcdef",
		DescriptorDigest: restoredRouteDigest(t), SourceConfigurationIndex: 6, TargetConfigurationIndex: 5,
		RouteStart: []byte("a"), RouteEnd: []byte("z"), PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
		SourceHoldId: []byte("source hold"), TargetHoldId: []byte("target hold"), HistoryFloor: 8, FencedCut: 14}
	digest := sha256.Sum256(encode(h))
	header := &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("proof")}
	events := &pb.MigrationV4Events{Events: []*pb.MigrationV4Event{{RawKey: []byte("key"), OriginalTs: 13, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("imported")}}}
	sum := sha256.Sum256(encode(events))
	page := &pb.MigrationV4Page{HeaderDigest: digest[:], Sequence: 1, Terminal: true, EventDigest: sum[:], OrderedEvents: events}
	seal := &pb.MigrationV4Seal{HeaderDigest: digest[:], TerminalSequence: 1, EventCount: 1, RangeEnd: h.PhysicalEnd, StreamDigest: sum[:]}
	p := PreparedBracket{Group: 7, Header: encode(header), SealDigest: sha256.Sum256(encode(seal)), Capacity: store.GenerationCapacity{Rows: 1, Bytes: 1024},
		Authority: store.MigrationV4TransferAuthority{
			Codec: migrationwire.Codec{}, Projection: &store.MigrationV4BracketProjection{Header: migrationwire.DomainJobHeader(h), SelectKey: func(k []byte) (bool, error) { return bytes.Equal(k, []byte("key")), nil }},
			VerifyHeader: func(a *v4.AuthenticatedHeader) error {
				if !(migrationwire.Codec{}).EqualJobHeaders(a.Header, migrationwire.DomainJobHeader(h)) {
					return store.ErrMigrationOwnership
				}
				return nil
			},
			PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
				return store.MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}, nil
			},
			SourcePageEvidence: func(context.Context, [32]byte, uint64, store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
				return store.MigrationV4PageEvidence{Digest: sha256.Sum256(encode(page))}, nil
			},
		}}
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	for i, op := range []proto.Message{header, page, seal} {
		require.NoError(t, applier.ApplyRaftEntry(t.Context(), uint64(23+i), func(ctx context.Context) error {
			_, err := p.Stage(ctx, meta, op)
			return err
		}))
	}
	manifest, err := distribution.PlanMigrationV4Manifest(h.RouteStart, h.RouteEnd)
	require.NoError(t, err)
	d := distribution.MigrationDecision{CommitVersion: 23, Manifest: manifest.Digest(), Cut: distribution.MigrationCut{
		JobID: 3, Version: 22, TargetGroup: 7, FenceTS: 14, TargetWatermark: 15, SourcePrepare: [32]byte{1}, TargetPrepare: [32]byte{2},
		Source: distribution.RouteDescriptor{RouteID: 3, GroupID: 8, Start: h.RouteStart, End: h.RouteEnd, State: distribution.RouteStateWriteFenced},
	}}
	for _, e := range manifest.Entries() {
		if e.Disposition == distribution.MigrationV4Export {
			d.Exports = append(d.Exports, distribution.MigrationSeal{BracketID: e.BracketID, Header: digest, Seal: p.SealDigest})
		}
	}
	return d
}

func checkRestoredGeneration(t *testing.T, st store.MVCCStore, f *kvFSM, owner scopedCASOwner, apply func(uint64, []byte) any) {
	t.Helper()
	ctx := t.Context()
	key := []byte("key")
	d := stageRestoredGeneration(t, st)
	lookup := AppliedGenerationLookup(migrationwire.Codec{})
	WithGenerationLookup(lookup)(f)
	g := &ShardGroup{Store: st}
	g.ConfigureGenerationLookup(lookup)
	g.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{Version: owner.version, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 8, End: []byte("a"), State: distribution.RouteStateActive},
		{RouteID: 3, GroupID: 7, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15},
		{RouteID: 4, GroupID: 8, Start: []byte("z"), State: distribution.RouteStateActive},
	}}))
	shards := NewShardStore(engine, map[uint64]*ShardGroup{7: g})
	route, ok := engine.GetRoute(key)
	require.True(t, ok)
	_, err := shards.localGetAt(ctx, g, route, key, 30)
	require.ErrorIs(t, err, ErrRouteCutoverPending)
	require.NotErrorIs(t, err, store.ErrKeyNotFound)
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	publish := func(ctx context.Context) error { return d.StageParticipantCommit(ctx, meta) }
	require.NoError(t, applier.ApplyRaftEntry(ctx, 26, publish))
	require.NoError(t, applier.ApplyRaftEntry(ctx, 27, publish))
	d.Cut.TargetWatermark++
	require.ErrorIs(t, applier.ApplyRaftEntry(ctx, 28, publish), store.ErrMigrationOwnership)
	stale := route
	stale.MinWriteTSExclusive--
	_, err = shards.localGetAt(ctx, g, stale, key, 30)
	require.ErrorIs(t, err, ErrRouteCutoverPending)
	value, err := shards.localGetAt(ctx, g, route, key, 30)
	require.NoError(t, err)
	require.Equal(t, "imported", string(value))
	stamp, exists, err := shards.localLatestCommitTS(ctx, g, route, key)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(13), stamp)
	keys, err := shards.ScanKeysAt(ctx, key, []byte("l"), 1, 12)
	require.NoError(t, err)
	require.Empty(t, keys)
	keys, err = shards.ScanKeysAt(ctx, key, []byte("l"), 1, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{key}, keys)
	has, answered, err := shards.routeHasVersionAtOrBefore(ctx, route, key, 12)
	require.NoError(t, err)
	require.True(t, answered)
	require.False(t, has)
	rows, err := shards.scanRouteLocal(ctx, g, route, key, []byte("l"), 1, 30, false)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, value, rows[0].Value)
	record, err := shards.localReadPoint(ctx, g, route, key, 30, true)
	require.NoError(t, err)
	require.Equal(t, owner.token(13), record.ScopedVersion)
	resp := apply(29, owner.token(12))
	if halt, ok := resp.(*haltApplyResponse); ok {
		t.Fatalf("halt: %+v", halt.err)
	}
	requireCASRejection(t, resp, ErrCASMismatch)
	require.Nil(t, apply(30, record.ScopedVersion))
	value, err = shards.localGetAt(ctx, g, route, key, 40)
	require.NoError(t, err)
	require.Equal(t, "updated", string(value))
}
