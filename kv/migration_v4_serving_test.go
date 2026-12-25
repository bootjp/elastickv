package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/s3keys"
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
	id := guardedNewPolicy().Identity
	h := &pb.MigrationV4JobHeader{JobId: 3, SourceGroupId: 8, TargetGroupId: 7, BracketId: uint64(distribution.MigrationFamilyUser),
		SourceLineage: []byte("source"), TargetLineage: id.Cluster[:], OwnershipGeneration: "0123456789abcdef",
		DescriptorDigest: restoredRouteDigest(t), SourceConfigurationIndex: 6, TargetConfigurationIndex: 5,
		RouteStart: []byte("a"), RouteEnd: []byte("z"), PhysicalStart: []byte("a"), PhysicalEnd: []byte("z"),
		SourceHoldId: []byte("source hold"), TargetHoldId: []byte("target hold"), HistoryFloor: 8, FencedCut: 14}
	userRows := []*pb.MigrationV4Event{
		{RawKey: []byte("kex"), OriginalTs: 13, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("also imported")},
		{RawKey: []byte("key"), OriginalTs: 13, Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("imported")},
	}
	manifest, err := distribution.PlanMigrationV4Manifest(h.RouteStart, h.RouteEnd)
	require.NoError(t, err)
	d := distribution.MigrationDecision{CommitVersion: 23, Manifest: manifest.Digest(), Cut: distribution.MigrationCut{
		JobID: 3, Version: 22, TargetGroup: 7, FenceTS: 14, TargetWatermark: 15, SourcePrepare: [32]byte{1}, TargetPrepare: [32]byte{2},
		Source: distribution.RouteDescriptor{RouteID: 3, GroupID: 8, Start: h.RouteStart, End: h.RouteEnd, State: distribution.RouteStateWriteFenced},
	}}
	var brackets []restoredBracketFixture
	for _, e := range manifest.Entries() {
		if e.Disposition != distribution.MigrationV4Export {
			continue
		}
		header := proto.CloneOf(h)
		header.BracketId = e.BracketID
		header.PhysicalStart, header.PhysicalEnd = e.Start, e.End
		var rows []*pb.MigrationV4Event
		switch e.Family {
		case distribution.MigrationFamilyUser:
			rows = userRows
		case distribution.MigrationFamilyHash:
			rows = []*pb.MigrationV4Event{{RawKey: store.HashFieldKey([]byte("key"), []byte("field")), OriginalTs: 13,
				Kind: pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_VALUE, Payload: []byte("imported hash")}}
		}
		bracket := makeRestoredBracket(t, header, rows)
		brackets = append(brackets, bracket)
		d.Exports = append(d.Exports, bracket.seal)
	}
	stageRestoredBrackets(t, st, brackets)
	return d
}

type restoredBracketFixture struct {
	prepared PreparedBracket
	ops      []proto.Message
	seal     distribution.MigrationSeal
}

func makeRestoredBracket(t *testing.T, h *pb.MigrationV4JobHeader, rows []*pb.MigrationV4Event) restoredBracketFixture {
	t.Helper()
	encode := func(m proto.Message) []byte {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
		require.NoError(t, err)
		return raw
	}
	digest := sha256.Sum256(encode(h))
	header := &pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: []byte("proof")}
	sum := sha256.Sum256(encode(&pb.MigrationV4Events{Events: rows}))
	page := &pb.MigrationV4Page{HeaderDigest: digest[:], Sequence: 1, Terminal: true, EventDigest: sum[:], OrderedEvents: &pb.MigrationV4Events{Events: rows}}
	seal := &pb.MigrationV4Seal{HeaderDigest: digest[:], TerminalSequence: 1, EventCount: uint64(len(rows)), RangeEnd: h.PhysicalEnd, StreamDigest: sum[:]}
	p := PreparedBracket{Group: 7, Header: encode(header), SealDigest: sha256.Sum256(encode(seal)), Capacity: store.GenerationCapacity{Rows: max(1, uint64(len(rows))), Bytes: 1024},
		Authority: store.MigrationV4TransferAuthority{
			Codec: migrationwire.Codec{}, Projection: &store.MigrationV4BracketProjection{Header: migrationwire.DomainJobHeader(h), SelectKey: func(k []byte) (bool, error) {
				logical := routeFilterKey(k)
				return bytes.Compare(logical, h.RouteStart) >= 0 && bytes.Compare(logical, h.RouteEnd) < 0, nil
			}},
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

	if h.BracketId == uint64(distribution.MigrationFamilyLegacyListMetaDelta) {
		p.Authority.Projection.SelectKey = nil
	}
	return restoredBracketFixture{
		prepared: p,
		ops:      []proto.Message{header, page, seal},
		seal:     distribution.MigrationSeal{BracketID: h.BracketId, Header: digest, Seal: p.SealDigest},
	}
}

func stageRestoredBrackets(t *testing.T, st store.MVCCStore, brackets []restoredBracketFixture) {
	t.Helper()
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	for i := range 3 {
		require.NoError(t, applier.ApplyRaftEntry(t.Context(), uint64(23+i), func(ctx context.Context) error {
			for _, bracket := range brackets {
				if _, err := bracket.prepared.Stage(ctx, meta, bracket.ops[i]); err != nil {
					return fmt.Errorf("stage fixture bracket %d, operation %d: %w", bracket.seal.BracketID, i, err)
				}
			}
			return nil
		}))
	}
}

type pageCountingMigrationCodec struct {
	migrationwire.Codec
	decodedPages int
}

func (c *pageCountingMigrationCodec) DecodePage(raw []byte, page *v4.Page) error {
	c.decodedPages++
	return c.Codec.DecodePage(raw, page)
}

func checkRestoredGeneration(t *testing.T, st store.MVCCStore, f *kvFSM, owner scopedCASOwner, apply func(uint64, []byte) any) {
	t.Helper()
	ctx := t.Context()
	key := []byte("key")
	d := stageRestoredGeneration(t, st)
	codec := &pageCountingMigrationCodec{}
	lookup := AppliedGenerationLookup(codec)
	WithGenerationLookup(lookup)(f)
	g := &ShardGroup{Store: st}
	g.ConfigureGenerationLookup(codec)
	g.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	engine := distribution.NewEngine()
	catalog := distribution.CatalogSnapshot{Version: owner.version, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 7, End: []byte("a"), State: distribution.RouteStateActive},
		{RouteID: 3, GroupID: 7, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15},
		{RouteID: 4, GroupID: 8, Start: []byte("z"), State: distribution.RouteStateActive},
	}}
	require.NoError(t, engine.ApplySnapshot(catalog))
	shards := NewShardStore(engine, map[uint64]*ShardGroup{7: g, 8: {Store: store.NewMVCCStore()}})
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
	viewAtCommit, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)
	proofs, err := migrationAdmissionRangeProofs(viewAtCommit, migrationApplyRange{key, nextScanCursor(key)})
	require.NoError(t, err)
	require.Len(t, proofs, 1)
	attested := proofs[0].MigrationOwnershipState
	attested.CatalogVersion++
	attested.AppliedIndex++
	d.Cut.TargetWatermark--
	require.NoError(t, verifyGenerationTarget(attested, d))
	attested.Receipts = nil
	require.ErrorIs(t, verifyGenerationTarget(attested, d), store.ErrMigrationOwnership)

	checkGenerationPointFallbackGroups(t, st, codec, catalog, d.Cut.Source.GroupID)
	legacyHash := store.HashFieldKey([]byte("key"), []byte("legacy field"))
	require.NoError(t, st.PutAt(ctx, legacyHash, []byte("same-group legacy"), 12, 0))
	gotLegacy, err := shards.GetAt(ctx, legacyHash, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("same-group legacy"), gotLegacy)
	fencedCatalog := catalog
	fencedCatalog.Routes = slices.Clone(catalog.Routes)
	fencedCatalog.Version++
	fencedCatalog.Routes[0].State = distribution.RouteStateWriteFenced
	fencedEngine := distribution.NewEngine()
	require.NoError(t, fencedEngine.ApplySnapshot(fencedCatalog))
	fencedShards := NewShardStore(fencedEngine, map[uint64]*ShardGroup{7: g})
	gotLegacy, err = fencedShards.GetAt(ctx, legacyHash, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("same-group legacy"), gotLegacy, "a catalog write fence is not a read fence")
	gotLegacy, err = fencedShards.GetGroupAt(ctx, 7, legacyHash, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("same-group legacy"), gotLegacy)
	_, err = fencedShards.GetAtWithReadFence(ctx, legacyHash, 16, 7, owner.version)
	require.ErrorIs(t, err, ErrRouteCutoverPending, "a forwarded explicit-group read with an older catalog needs a retry")

	raceEngine := distribution.NewEngine()
	require.NoError(t, raceEngine.ApplySnapshot(catalog))
	afterMove := catalog
	afterMove.Routes = slices.Clone(catalog.Routes)
	afterMove.Version++
	afterMove.Routes[0].GroupID = 8
	generationGroup := &ShardGroup{Store: st}
	generationGroup.ConfigureGenerationLookup(codec)
	actualReader, ok := st.(store.MigrationServingAdmissionReader)
	require.True(t, ok)
	generationGroup.Store = &explicitCatalogMoveStore{
		MVCCStore: st,
		reader:    actualReader,
		move: func() {
			generationGroup.Store = st
			require.NoError(t, raceEngine.ApplySnapshot(afterMove))
		},
	}
	movingShards := NewShardStore(raceEngine, map[uint64]*ShardGroup{7: generationGroup})
	_, err = movingShards.GetGroupAt(ctx, 7, legacyHash, 16)
	require.ErrorIs(t, err, ErrRouteCutoverPending, "explicit group selection must not report absence after the legacy route moves")

	require.NoError(t, st.DeleteAt(ctx, legacyHash, 17))
	_, err = shards.GetAt(ctx, legacyHash, 18)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "the new owner tombstone suppresses legacy fallback")
	hashGeneration, _, err := g.generationFor(ctx, route, legacyHash, nextScanCursor(legacyHash))
	require.NoError(t, err)
	_, err = hashGeneration.GetAtWithLegacyFallback(ctx, meta, legacyHash, 16, ErrRouteCutoverPending)
	require.ErrorIs(t, err, ErrRouteCutoverPending, "absence needs the legacy route")
	_, err = hashGeneration.GetAtWithLegacyFallback(ctx, meta, legacyHash, 18, ErrRouteCutoverPending)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "a generation tombstone is authoritative even while legacy is fenced")
	checkGenerationPointAbsence(t, ctx, hashGeneration, meta, legacyHash)
	codec.decodedPages = 0

	stale := route
	stale.MinWriteTSExclusive--
	_, err = shards.localGetAt(ctx, g, stale, key, 30)
	require.ErrorIs(t, err, ErrRouteCutoverPending)
	value, err := shards.localGetAt(ctx, g, route, key, 30)
	require.NoError(t, err)
	require.Equal(t, "imported", string(value))
	require.GreaterOrEqual(t, codec.decodedPages, 2, "cold read verifies the page chain and retained rows")
	codec.decodedPages = 0
	fenced := route
	fenced.State = distribution.RouteStateWriteFenced
	value, err = shards.localGetAt(ctx, g, fenced, key, 30)
	require.NoError(t, err)
	require.Equal(t, "imported", string(value))
	require.Equal(t, 1, codec.decodedPages, "warm read checks only the page reached by the seek")
	for _, version := range []uint64{12, 13, 14} {
		exact, err := shards.CommittedVersionAtWithReadFence(ctx, key, version, owner.version)
		require.NoError(t, err)
		require.Equal(t, version == 13, exact)
	}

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
	has, answered, err = shards.VersionExistsAtOrBeforeGroupWithReadFence(ctx, key, route.GroupID, 13, owner.version)
	require.NoError(t, err)
	require.True(t, answered)
	require.True(t, has)
	present, answered, err := shards.VersionsExistAtOrBeforeGroupWithReadFence(ctx, [][]byte{key, []byte("missing"), []byte("kex")}, route.GroupID, 13, owner.version)
	require.NoError(t, err)
	require.True(t, answered)
	require.Equal(t, []bool{true, false, true}, present)

	rows, err := shards.scanRouteLocal(ctx, g, route, key, []byte("l"), 1, 30, false)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, value, rows[0].Value)
	codec.decodedPages = 0
	rows, err = shards.scanRouteLocal(ctx, g, route, []byte("kex"), []byte("l"), 2, 13, false)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, 1, codec.decodedPages, "warm scan traverses the page without per-key seeks")
	view, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)
	legacyOwner, err := legacyDeltaScanOwner(view, route.GroupID, route.RouteID, nil)
	require.NoError(t, err)
	require.Equal(t, d.Cut.JobID, legacyOwner.JobID)
	for _, reverse := range []bool{false, true} {
		rows, limited, err := shards.scanRouteAtDirectionPhysicalLimit(ctx, route, key, []byte("l"), 1, 16, 30, reverse)
		require.ErrorIs(t, err, store.ErrNotSupported)
		require.Empty(t, rows)
		require.False(t, limited)
	}

	prefixDelete := &pb.Request{Mutations: []*pb.Mutation{{Op: pb.Op_DEL_PREFIX, Key: key}}}
	legacyPrefixDelete := &pb.Request{Mutations: []*pb.Mutation{
		{Op: pb.Op_DEL_PREFIX, Key: []byte(store.LegacyListMetaDeltaPrefix)},
	}}
	legacyCreate := onePhaseTxnRequestWithPrevCommit(30, 40, 0, key, []*Elem[OP]{
		{Op: Put, Key: store.LegacyListMetaDeltaKey(key, 13, 1), Value: []byte("replacement")},
	}, nil, 0, nil)
	legacyCreate.Mutations[1].RequireAbsent = true
	for _, req := range []*pb.Request{prefixDelete, legacyPrefixDelete, legacyCreate} {
		req.ObservedRouteVersion = EncodeObservedRouteVersion(owner.version)
		require.ErrorIs(t, CheckMigrationRequest(ctx, st, route.GroupID, req), ErrRouteCutoverPending)
	}

	rawPut := &pb.Request{ObservedRouteVersion: EncodeObservedRouteVersion(owner.version), Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: key, Value: []byte("raw replacement")},
	}}
	require.NoError(t, CheckMigrationRequest(ctx, st, route.GroupID, rawPut))

	record, err := shards.localReadPoint(ctx, g, route, key, 30, 0, true)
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
	checkPromotedNamespaceScan(t, shards, route, owner.version)
	checkPromotedHashPrefixScan(t, shards, st)
	// A generation scan cannot race a late two-phase resolution. The
	// promoted owner admits only generation-backed single-phase writes.
	for _, phase := range []pb.Phase{pb.Phase_PREPARE, pb.Phase_COMMIT} {
		late := prepareRequest(30, 40, "key", "key")
		late.Phase = phase
		late.ObservedRouteVersion = EncodeObservedRouteVersion(owner.version)
		require.ErrorIs(t, CheckMigrationRequest(ctx, st, route.GroupID, late), ErrRouteCutoverPending)
	}
	checkGenerationOnePhase(t, f, g, route, owner.version)
	checkLegacyGenerationKeysProxy(t, shards, g, route)
	checkV4PublishedSourceNonOwner(t, st, shards, g, route, d)
}

func checkV4PublishedSourceNonOwner(t *testing.T, st store.MVCCStore, shards *ShardStore, group *ShardGroup, route distribution.Route, inbound distribution.MigrationDecision) {
	t.Helper()
	ctx := t.Context()
	outbound := inbound
	outbound.Cut.JobID++
	outbound.Cut.TargetGroup = 8
	outbound.Cut.Source = inbound.Target()
	outbound.Cut.Source.State = distribution.RouteStateWriteFenced
	outbound.Cut.Version = inbound.CommitVersion + 1
	outbound.CommitVersion = outbound.Cut.Version + 1
	outbound.Cut.FenceTS, outbound.Cut.TargetWatermark = 55, 56
	target := outbound.Target()
	digest, err := distribution.OwnershipPartitionDescriptorHash(target)
	require.NoError(t, err)
	state := store.MigrationOwnershipState{
		Generation: "0123456789abcdef", JobID: outbound.Cut.JobID, LocalGroupID: route.GroupID, OwnerGroupID: target.GroupID,
		Role: store.MigrationNonOwner, CatalogVersion: outbound.CommitVersion, ConfigurationIndex: 5,
		RouteStart: route.Start, RouteEnd: route.End, RouteID: route.RouteID, ParentRouteID: target.ParentRouteID,
		DescriptorHash: digest, MinWriteTSExclusive: target.MinWriteTSExclusive, WriteFloorKnown: true,
	}
	guards, ok := st.(store.MigrationTargetReadinessRaftWriter)
	require.True(t, ok)
	require.NoError(t, guards.ApplyTargetStagedReadinessAt(ctx, store.TargetStagedReadinessState{
		JobID: state.JobID, MigrationJobID: state.JobID, Armed: true, SourceWriteFence: true, SourceReadFence: true,
		RouteStart: state.RouteStart, RouteEnd: state.RouteEnd, ExpectedCutoverVersion: state.CatalogVersion,
		MinWriteTSExclusive: state.MinWriteTSExclusive, RetentionPinTS: 8,
	}, 36))
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	meta, ok := st.(interface {
		store.RaftControlMetadataStore
		store.MigrationOwnershipStore
	})
	require.True(t, ok)
	require.ErrorIs(t, applier.ApplyRaftEntry(ctx, 37, func(tx context.Context) error {
		wrong := state
		wrong.OwnerGroupID++
		return outbound.StageSourceNonOwnership(tx, meta, wrong, 37)
	}), distribution.ErrMigrationDecision)
	_, err = distribution.ParticipantCommit(ctx, meta, state.JobID)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 37, func(tx context.Context) error {
		return outbound.StageSourceNonOwnership(tx, meta, state, 37)
	}))
	_, err = shards.localGetAt(ctx, group, route, []byte("key"), 13)
	require.ErrorIs(t, err, ErrRouteCutoverPending)
}

func checkPromotedNamespaceScan(t *testing.T, shards *ShardStore, promoted distribution.Route, version uint64) {
	t.Helper()
	ctx := t.Context()
	routes := []distribution.Route{
		{RouteID: 1, GroupID: promoted.GroupID, End: []byte("a"), State: distribution.RouteStateActive},
		promoted,
	}
	start, end := []byte("kex"), []byte("l")
	forward, err := shards.scanRoutesAtWithReadFence(ctx, routes, start, end, 2, 13, false, version, nil, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("kex"), []byte("key")}, keysFromKVs(forward))
	reverse, err := shards.reverseScanRoutesAtWithReadFence(ctx, routes, start, end, 2, 13, false, version, nil, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("key"), []byte("kex")}, keysFromKVs(reverse))
	keys, err := shards.scanKeyRoutesAtWithReadFence(ctx, routes, nextScanCursor([]byte("kex")), end, 2, 13, false, version)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("key")}, keys)
}

func checkPromotedHashPrefixScan(t *testing.T, shards *ShardStore, st store.MVCCStore) {
	t.Helper()
	ctx := t.Context()
	ordinaryKey := store.HashFieldKey([]byte("0"), []byte("field"))
	importedKey := store.HashFieldKey([]byte("key"), []byte("field"))
	staleKey := store.HashFieldKey([]byte("key"), []byte("stale"))
	mutations := []*store.KVPairMutation{
		{Op: store.OpTypePut, Key: ordinaryKey, Value: []byte("ordinary")},
		{Op: store.OpTypePut, Key: staleKey, Value: []byte("must not surface")},
		{Op: store.OpTypePut, Key: []byte("!txn|meta|attempt|hidden"), Value: []byte("internal")},
	}
	for i := range routeFilteredScanBatchMin + 1 {
		// Retained rows share the ordinary route's physical store. Cross a
		// physical page boundary before any of these can satisfy the limit.
		key := []byte(fmt.Sprintf("stale-%04d", i))
		mutations = append(mutations, &store.KVPairMutation{Op: store.OpTypePut, Key: key, Value: []byte("must not surface")})
	}
	require.NoError(t, st.ApplyMutations(ctx, mutations, nil, 12, 13))
	prefix := []byte(store.HashFieldPrefix)
	end := store.PrefixScanEnd(prefix)
	rows, err := shards.ScanAt(ctx, prefix, end, 4, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{ordinaryKey, importedKey}, keysFromKVs(rows))
	backward, err := shards.ReverseScanAt(ctx, prefix, end, 4, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{importedKey, ordinaryKey}, keysFromKVs(backward))
	keys, err := shards.ScanKeysAt(ctx, prefix, end, 4, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{ordinaryKey, importedKey}, keys)
	hash := store.HashFieldScanPrefix([]byte("key"))
	groupKeys, err := shards.ScanGroupKeysAt(ctx, 7, hash, store.PrefixScanEnd(hash), 4, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{importedKey}, groupKeys)
	checkUnboundedPromotedScan(t, shards, [][]byte{ordinaryKey, importedKey, []byte("kex"), []byte("key")})
	checkExplicitPromotedGroupResolverScan(t, shards, st)
}

func checkExplicitPromotedGroupResolverScan(t *testing.T, shards *ShardStore, st store.MVCCStore) {
	t.Helper()
	ctx := t.Context()
	chunk := fskeys.ChunkKey(3, 7, 0)
	require.NoError(t, st.PutAt(ctx, chunk, []byte("chunk"), 13, 0))
	version := shards.engine.Version()
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{Version: version, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 8, End: []byte("a"), State: distribution.RouteStateActive},
		{RouteID: 3, GroupID: 7, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15},
		{RouteID: 4, GroupID: 8, Start: []byte("z"), State: distribution.RouteStateActive},
	}}))
	resolverScan := NewShardStore(engine, shards.groups)
	start := fskeys.ChunkAllPrefix()
	rows, err := resolverScan.ScanGroupAt(ctx, 7, start, store.PrefixScanEnd(start), 3, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{chunk}, keysFromKVs(rows))
}

func checkUnboundedPromotedScan(t *testing.T, shards *ShardStore, want [][]byte) {
	t.Helper()
	ctx := t.Context()
	first, err := shards.ScanAt(ctx, nil, nil, 1, 13)
	require.NoError(t, err)
	require.Equal(t, want[:1], keysFromKVs(first))
	rest, err := shards.ScanAt(ctx, nextScanCursor(first[0].Key), nil, 5, 13)
	require.NoError(t, err)
	require.Equal(t, want[1:], keysFromKVs(rest))
	groupRows, err := shards.ScanAtWithReadFence(ctx, nil, nil, 5, 13, false, 7, 0, nil, nil)
	require.NoError(t, err)
	require.Equal(t, want, keysFromKVs(groupRows))
	groupKeys, err := shards.ScanKeysAtWithReadFence(ctx, nil, nil, 5, 13, 7, 0)
	require.NoError(t, err)
	require.Equal(t, want, groupKeys)
	keys, err := shards.ScanKeysAt(ctx, nil, nil, 5, 13)
	require.NoError(t, err)
	require.Equal(t, want, keys)
	backward, err := shards.ReverseScanAt(ctx, nil, nil, 1, 13)
	require.NoError(t, err)
	require.Equal(t, want[len(want)-1:], keysFromKVs(backward))
	rest, err = shards.ReverseScanAt(ctx, nil, backward[0].Key, 5, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{want[2], want[1], want[0]}, keysFromKVs(rest))
	finite, err := shards.ReverseScanAt(ctx, []byte("!h"), []byte("!i"), 5, 13)
	require.NoError(t, err)
	require.Equal(t, [][]byte{want[1], want[0]}, keysFromKVs(finite))
	keysOnly, err := shards.ReverseScanKeyRowsAtWithReadFence(ctx, []byte("!"), nil, 5, 13, ReverseKeyScanOptions{})
	require.NoError(t, err)
	require.Equal(t, [][]byte{want[3], want[2], want[1], want[0]}, keysFromKVs(keysOnly))
	for _, row := range keysOnly {
		require.Nil(t, row.Value)
	}
	capped, err := shards.ScanAt(ctx, nil, []byte("t"), 5, 13)
	require.NoError(t, err)
	require.Equal(t, want, keysFromKVs(capped))
}

func checkGenerationOnePhase(t *testing.T, f *kvFSM, g *ShardGroup, route distribution.Route, routeVersion uint64) {
	t.Helper()
	f.ttlInlineCapabilityRecorded.Store(true)
	cases := []struct {
		index, start uint64
		key          string
		reads        [][]byte
		absent       bool
		conflict     bool
	}{
		{index: 31, start: 12, key: "kex", conflict: true},
		{index: 32, start: 12, key: "other", reads: [][]byte{[]byte("kex")}, conflict: true},
		{index: 33, start: 40, key: "kex", absent: true, conflict: true},
		{index: 34, start: 40, key: "other", reads: [][]byte{[]byte("kex")}, absent: true},
	}
	legacy := onePhaseTxnRequestWithPrevCommit(40, 50, 0, []byte("other"), []*Elem[OP]{
		{Op: Put, Key: []byte("other"), Value: []byte("must not land")},
	}, nil, 0, nil)
	legacy.ObservedRouteVersion = EncodeObservedRouteVersion(routeVersion)
	raw, err := marshalRaftCommand([]*pb.Request{legacy})
	require.NoError(t, err)
	f.SetApplyIndex(31)
	requireCASRejection(t, f.Apply(raw), ErrRouteCutoverPending)
	for _, tc := range cases {
		key := []byte(tc.key)
		req := onePhaseTxnRequestWithPrevCommit(tc.start, 50, 0, key, []*Elem[OP]{
			{Op: Put, Key: key, Value: []byte("new")},
		}, tc.reads, 0, nil)
		req.Mutations[1].RequireAbsent = tc.absent
		req.ObservedRouteVersion = EncodeObservedRouteVersion(routeVersion)
		require.NoError(t, CheckMigrationRequest(t.Context(), f.store, route.GroupID, req))
		payload, err := marshalGenerationOnePhase(req)
		require.NoError(t, err)
		f.SetApplyIndex(tc.index)
		resp := f.Apply(payload)
		if tc.conflict {
			requireCASRejection(t, resp, store.ErrWriteConflict)
		} else {
			require.Nil(t, resp)
		}
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	require.True(t, ok)
	f.SetApplyIndex(35)
	var verdict error
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 35, func(ctx context.Context) error {
		verdict = f.applyRequestErr(context.WithValue(ctx, generationDataFrameKey{}, true), legacy)
		return nil
	}))
	require.ErrorIs(t, verdict, store.ErrWriteConflict)
	got, err := g.generationPoint(t.Context(), route, []byte("other"), 50)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got.Value)
}

func checkLegacyGenerationKeysProxy(t *testing.T, shards *ShardStore, g *ShardGroup, route distribution.Route) {
	t.Helper()
	key := store.LegacyListMetaDeltaKey([]byte("key"), 13, 1)
	fake := &fakeRawKVServer{scanResp: &pb.RawScanAtResponse{Kv: []*pb.RawKVPair{{Key: key}}}}
	g.Engine = newStubFollowerEngine(startRawKVServer(t, fake))
	defer func() { g.Engine = nil }()
	prefix := store.LegacyListMetaDeltaScanPrefix([]byte("key"))
	keys, err := shards.scanKeyRouteAtWithReadFence(t.Context(), route, prefix, store.PrefixScanEnd(prefix), 1, 13, true, 0)
	require.NoError(t, err)
	require.Equal(t, [][]byte{key}, keys)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.True(t, fake.lastScanReq.GetKeysOnly())
	require.True(t, fake.lastScanReq.GetRouteBoundsPresent())
	require.Equal(t, route.Start, fake.lastScanReq.GetRouteStart())
	require.Equal(t, route.End, fake.lastScanReq.GetRouteEnd())
}

func TestLegacyDeltaRouteFilterDistinguishesDeltaAndMetadata(t *testing.T) {
	key := store.LegacyListMetaDeltaKey([]byte("x"), 13, 1)
	delta := &store.KVPair{Key: key, Value: store.MarshalListMetaDelta(store.ListMetaDelta{})}
	metadata := &store.KVPair{Key: key, Value: []byte("base metadata")}
	start, end := []byte("s"), []byte("z")
	require.Equal(t, []*store.KVPair{delta}, filterRouteScanKVs([]*store.KVPair{delta, metadata}, start, end))
	require.Equal(t, []*store.KVPair{delta}, appendRouteFilteredKVs(nil, []*store.KVPair{delta, metadata}, 2, start, end))
}

func TestCommittedBracketLegacyListDeltaScan(t *testing.T) {
	key := []byte("key")
	legacyPrefix := store.LegacyListMetaDeltaScanPrefix(key)
	delta := store.LegacyListMetaDeltaKey(key, 13, 1)
	d := distribution.MigrationDecision{Cut: distribution.MigrationCut{
		Source: distribution.RouteDescriptor{Start: []byte("a"), End: []byte("z")},
	}}
	manifest, err := distribution.PlanMigrationV4Manifest(d.Cut.Source.Start, d.Cut.Source.End)
	require.NoError(t, err)
	for _, entry := range manifest.Entries() {
		if entry.Disposition == distribution.MigrationV4Export {
			d.Exports = append(d.Exports, distribution.MigrationSeal{BracketID: entry.BracketID})
		}
	}
	for _, tc := range []struct {
		name       string
		start, end []byte
		family     uint32
	}{
		{"legacy prefix scan", legacyPrefix, store.PrefixScanEnd(bytes.Clone(legacyPrefix)), distribution.MigrationFamilyLegacyListMetaDelta},
		{"legacy scan resumed after row", nextScanCursor(delta), store.PrefixScanEnd(bytes.Clone(legacyPrefix)), distribution.MigrationFamilyLegacyListMetaDelta},
		{"broad legacy scan", []byte(store.LegacyListMetaDeltaPrefix), store.PrefixScanEnd([]byte(store.LegacyListMetaDeltaPrefix)), distribution.MigrationFamilyLegacyListMetaDelta},
		{"broad legacy reverse scan resumed", []byte(store.LegacyListMetaDeltaPrefix), delta, distribution.MigrationFamilyLegacyListMetaDelta},
		{"broad legacy scan resumed", nextScanCursor(delta), store.PrefixScanEnd([]byte(store.LegacyListMetaDeltaPrefix)), distribution.MigrationFamilyLegacyListMetaDelta},
		{"legacy scan with reduced upper bound", legacyPrefix, delta, distribution.MigrationFamilyLegacyListMetaDelta},
		{"legacy point", delta, nextScanCursor(delta), distribution.MigrationFamilyLegacyListMetaDelta},
		{"overlapping base point", legacyPrefix, nextScanCursor(legacyPrefix), distribution.MigrationFamilyListMeta},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry, seal, err := committedBracket(d, tc.start, tc.end)
			require.NoError(t, err)
			require.Equal(t, tc.family, entry.Family)
			require.Equal(t, entry.BracketID, seal.BracketID)
		})
	}
}

func TestPromotedScansKeepMappedRouteBounds(t *testing.T) {
	first := s3keys.ObjectManifestKey("one", 1, "a")
	end := s3keys.ObjectManifestKey("one", 1, "z")
	require.False(t, generationScanNeedsAllRoutes(first, end))
	require.True(t, generationScanNeedsAllRoutes(first, nil))
	require.True(t, generationScanNeedsAllRoutes([]byte("!hs|"), []byte("!hs|fld|row")))
	require.False(t, generationScanNeedsAllRoutes([]byte("z"), nil))
	hash := store.HashFieldScanPrefix([]byte("key"))
	require.False(t, generationScanNeedsAllRoutes(hash, store.PrefixScanEnd(hash)))
	for _, prefix := range [][]byte{store.ListClaimScanPrefix([]byte("key")), store.ListMetaDeltaScanPrefix([]byte("key"))} {
		end := store.PrefixScanEnd(prefix)
		require.False(t, generationScanNeedsAllRoutes(prefix, end))
		require.Equal(t, []byte("key"), internalCollectionScanUserKey(prefix, end))
		require.True(t, generationScanNeedsAllRoutes(prefix, nil))
	}
}

func TestCommittedScanWindowOverlapsInternalBracket(t *testing.T) {
	d := distribution.MigrationDecision{Cut: distribution.MigrationCut{
		Source: distribution.RouteDescriptor{Start: []byte("!h"), End: []byte("!i")},
	}}
	manifest, err := distribution.PlanMigrationV4Manifest(d.Cut.Source.Start, d.Cut.Source.End)
	require.NoError(t, err)
	for _, entry := range manifest.Entries() {
		if entry.Disposition == distribution.MigrationV4Export {
			d.Exports = append(d.Exports, distribution.MigrationSeal{BracketID: entry.BracketID})
		}
	}
	start := nextScanCursor([]byte("!h0"))
	_, _, err = committedBracket(d, start, []byte("!i"))
	require.ErrorIs(t, err, errGenerationScanSpansBrackets)
	entry, _, err := committedBracket(d, start, nextScanCursor(start))
	require.NoError(t, err)
	require.Equal(t, distribution.MigrationFamilyUser, entry.Family)
}

func TestLegacyDeltaScanKeepsSeparatePromotedRoutesInOneGroup(t *testing.T) {
	routes := []distribution.Route{
		{RouteID: 1, GroupID: 7, Start: []byte("m"), End: []byte("s"), MinWriteTSExclusive: 13},
		{RouteID: 2, GroupID: 7, Start: []byte("s"), End: []byte("z"), MinWriteTSExclusive: 16},
	}
	left := store.LegacyListMetaDeltaKey([]byte("n"), 11, 0)
	right := store.LegacyListMetaDeltaKey([]byte("x"), 12, 0)
	prefix := []byte(store.LegacyListMetaDeltaPrefix)
	end := store.PrefixScanEnd(prefix)
	for _, start := range [][]byte{prefix, nextScanCursor(left)} {
		plan := prepareScanRouteOwnerFilters(routes, start, end, false, nil, nil)
		require.Equal(t, routes, plan.routes)
		for _, reverse := range []bool{false, true} {
			first := plan.merge(nil, []*store.KVPair{{Key: left, RouteGroupID: 7}}, 2, reverse)
			both := plan.merge(first, []*store.KVPair{{Key: right, RouteGroupID: 7}}, 2, reverse)
			require.Len(t, both, 2)
			wantFirst := left
			if reverse {
				wantFirst = right
			}
			require.Equal(t, wantFirst, both[0].Key)
		}
	}
}

func TestGenerationOCCSkipsNonPromotedOwnershipProof(t *testing.T) {
	base := store.MigrationOwnershipState{
		Generation: "0123456789abcdef", JobID: 1, LocalGroupID: 7, OwnerGroupID: 7,
		CatalogVersion: 2, ConfigurationIndex: 5, AppliedIndex: 21,
		RouteID: 3, RouteStart: []byte("a"), RouteEnd: []byte("z"), Role: store.MigrationOwner,
		DescriptorHash: make([]byte, 32), WriteFloorKnown: true,
	}
	for _, tc := range []struct {
		name   string
		floor  uint64
		staged bool
	}{
		{name: "zero baseline floor"},
		{name: "staged owner", floor: 13, staged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := base
			owner.MinWriteTSExclusive, owner.Staged = tc.floor, tc.staged
			operation := store.MigrationOwnershipClear
			if owner.Staged {
				operation = store.MigrationOwnershipAcquire
			}
			owner.Receipts = []store.MigrationOwnershipReceipt{{
				Operation: operation, CatalogVersion: owner.CatalogVersion,
				ConfigurationIndex: owner.ConfigurationIndex, AppliedIndex: owner.AppliedIndex,
				DescriptorHash: owner.DescriptorHash, Staged: owner.Staged,
			}}
			require.True(t, store.MigrationOwnershipEvidenceValid(owner))
			f := kvFSM{shardGroupID: owner.LocalGroupID}
			prior := base
			prior.JobID, prior.CatalogVersion, prior.AppliedIndex, prior.MinWriteTSExclusive = 2, 1, 20, 17
			prior.Receipts = []store.MigrationOwnershipReceipt{{
				Operation: store.MigrationOwnershipClear, CatalogVersion: prior.CatalogVersion,
				ConfigurationIndex: prior.ConfigurationIndex, AppliedIndex: prior.AppliedIndex,
				DescriptorHash: prior.DescriptorHash,
			}}
			view := store.MigrationServingState{Ownership: []store.MigrationOwnershipState{prior, owner}}
			bindings, err := f.generationConflictBindings(t.Context(), view, 16, [][]byte{[]byte("key")})
			require.NoError(t, err)
			require.Empty(t, bindings)
		})
	}
}

func TestGenerationMutationIntersectsLegacyAliases(t *testing.T) {
	start, end := []byte("m"), []byte("z")
	raw := store.LegacyListMetaDeltaKey([]byte("x"), 1, 0)
	for _, mut := range []*pb.Mutation{
		{Op: pb.Op_DEL_PREFIX, Key: store.LegacyListMetaDeltaScanPrefix([]byte("x"))},
		{Op: pb.Op_PUT, Key: raw, RequireAbsent: true},
	} {
		require.True(t, generationMutationIntersects(&pb.Request{Mutations: []*pb.Mutation{mut}}, start, end))
	}
}

func TestExplicitPresenceBatchesKeepPositionsAcrossPromotedRoutes(t *testing.T) {
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{Version: 2, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 7, End: []byte("m"), State: distribution.RouteStateActive, MinWriteTSExclusive: 12},
		{RouteID: 2, GroupID: 7, Start: []byte("m"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15},
	}}))
	shards := &ShardStore{engine: engine}
	batches := shards.explicitPresenceBatches(7, [][]byte{[]byte("n"), []byte("b"), []byte("s"), []byte("c")})
	require.Len(t, batches, 2)
	require.Equal(t, uint64(2), batches[0].route.RouteID)
	require.Equal(t, []int{0, 2}, batches[0].positions)
	require.Equal(t, uint64(1), batches[1].route.RouteID)
	require.Equal(t, []int{1, 3}, batches[1].positions)
}

func BenchmarkGenerationPointCatalogRouting(b *testing.B) {
	engine := distribution.NewEngine()
	require.NoError(b, engine.ApplySnapshot(distribution.CatalogSnapshot{Version: 23, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 7, End: []byte("a"), State: distribution.RouteStateActive},
		{RouteID: 3, GroupID: 7, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive, MinWriteTSExclusive: 15},
		{RouteID: 4, GroupID: 8, Start: []byte("z"), State: distribution.RouteStateActive},
	}}))
	key := store.HashFieldKey([]byte("key"), []byte("field"))
	primaryKey, legacyKey := routeKey(key), legacyPointRouteKey(key)
	route, _, found := engine.GetRouteWithVersion(primaryKey)
	require.True(b, found)
	b.Run("SingleRoute", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, ok := engine.GetRouteWithVersion(primaryKey)
			if !ok {
				b.Fatal("route missing")
			}
		}
	})
	b.Run("SameGroupLegacy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			resolved, _ := engine.ResolveRoutesWithVersion(
				distribution.RouteQuery{Start: primaryKey, Exact: true},
				distribution.RouteQuery{Start: legacyKey, Exact: true},
			)
			if _, ok := sameGroupLegacyGenerationRoute(route, resolved); !ok {
				b.Fatal("legacy route missing")
			}
		}
	})
}

type explicitCatalogMoveStore struct {
	store.MVCCStore
	reader store.MigrationServingAdmissionReader
	move   func()
}

func (s *explicitCatalogMoveStore) MigrationServingAdmissionState(ctx context.Context) (store.MigrationServingState, error) {
	s.move()
	return s.reader.MigrationServingAdmissionState(ctx)
}

func checkGenerationPointFallbackGroups(t *testing.T, target store.MVCCStore, codec v4.Codec, catalog distribution.CatalogSnapshot, source uint64) {
	t.Helper()
	ctx := t.Context()
	key := store.HashMetaKey([]byte("key"))
	legacy := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, legacy.Close()) })
	require.NoError(t, legacy.PutAt(ctx, key, []byte("legacy hash"), 12, 0))
	native := &fakeLeaseEngine{applied: 1}
	g := &ShardGroup{Store: target, Engine: native}
	g.ConfigureGenerationLookup(codec)
	catalog.Routes = slices.Clone(catalog.Routes)

	// A raw legacy row in the source belongs to the sealed export. Absence
	// on the promoted destination must not resurrect a retained source row.
	catalog.Routes[0].GroupID = source
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(catalog))
	shards := NewShardStore(engine, map[uint64]*ShardGroup{7: g, source: {Store: legacy}})
	_, err := shards.GetAt(ctx, key, 16)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	checkFollowerGenerationSourceMiss(t, shards, g, native, key, catalog.Version)

	// The exact same row in another group was outside the source export.
	// A miss on the destination is insufficient to skip that legacy owner.
	thirdGroup := source + 1
	catalog.Routes[0].GroupID = thirdGroup
	catalog.Version++
	require.NoError(t, engine.ApplySnapshot(catalog))
	shards = NewShardStore(engine, map[uint64]*ShardGroup{7: g, thirdGroup: {Store: legacy}})
	value, err := shards.GetAt(ctx, key, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("legacy hash"), value)
}

func checkFollowerGenerationSourceMiss(t *testing.T, shards *ShardStore, g *ShardGroup, native *fakeLeaseEngine, key []byte, version uint64) {
	t.Helper()
	ctx := t.Context()
	routes, _ := shards.pointReadRoutesWithVersion(key)
	require.Len(t, routes, 2)
	native.state.Store(raftengine.StateFollower)
	defer func() { g.leaderRead = nil }()
	defer native.state.Store(raftengine.StateLeader)

	absent, err := shards.generationProvesSourcePointAbsent(ctx, routes[0], routes[1], key, 16, version)
	require.NoError(t, err)
	require.False(t, absent, "a follower without the leader's applied boundary cannot prove absence")

	leaderRead := false
	g.leaderRead = func(context.Context) (leaseReadResult, error) {
		leaderRead = true
		return leaseReadResult{appliedIndex: 1}, nil
	}
	thirdGroup := routes[1]
	thirdGroup.GroupID++
	absent, err = shards.generationProvesSourcePointAbsent(ctx, routes[0], thirdGroup, key, 16, version)
	require.NoError(t, err)
	require.False(t, absent)
	require.False(t, leaderRead, "an unrelated fallback group does not require destination catch-up")

	g.leaderRead = func(context.Context) (leaseReadResult, error) {
		leaderRead = true
		return leaseReadResult{appliedIndex: 1000}, nil
	}
	lagging, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	absent, err = shards.generationProvesSourcePointAbsent(lagging, routes[0], routes[1], key, 16, version)
	require.NoError(t, err)
	require.False(t, absent)
	require.True(t, leaderRead)
	require.ErrorIs(t, lagging.Err(), context.DeadlineExceeded)

	g.leaderRead = func(context.Context) (leaseReadResult, error) {
		return leaseReadResult{appliedIndex: 1}, nil
	}
	absent, err = shards.generationProvesSourcePointAbsent(ctx, routes[0], routes[1], key, 16, version)
	require.NoError(t, err)
	require.True(t, absent)

	g.leaderRead = func(context.Context) (leaseReadResult, error) {
		native.readFenceGeneration.Add(1)
		return leaseReadResult{appliedIndex: 1}, nil
	}
	absent, err = shards.generationProvesSourcePointAbsent(ctx, routes[0], routes[1], key, 16, version)
	require.NoError(t, err)
	require.False(t, absent, "a native fence change invalidates the proof")
}

func checkGenerationPointAbsence(t *testing.T, ctx context.Context, binding store.GenerationBinding, meta store.RaftControlMetadataStore, key []byte) {
	t.Helper()
	absent, err := binding.PointAbsent(ctx, meta, key, 16)
	require.NoError(t, err)
	require.True(t, absent)

	binding.SealDigest[0] ^= 1
	absent, err = binding.PointAbsent(ctx, meta, key, 16)
	require.Error(t, err)
	require.False(t, absent, "failure to open the sealed generation is not row absence")
}

func TestGenerationExportCoversOnlyItsSourceAndSelectedPoint(t *testing.T) {
	t.Parallel()
	owner := distribution.Route{GroupID: 2, Start: []byte("n")}
	key := store.HashMetaKey([]byte("v4-new-list"))
	projection := &store.MigrationV4BracketProjection{
		Header: &v4.JobHeader{SourceGroupID: 1, TargetGroupID: 2, RouteStart: owner.Start},
		SelectKey: func(candidate []byte) (bool, error) {
			return bytes.Equal(candidate, key), nil
		},
	}
	binding := store.GenerationBinding{Authority: store.MigrationV4TransferAuthority{Projection: projection}}
	require.True(t, generationExportCoversSourcePoint(binding, owner, 1, key))
	require.False(t, generationExportCoversSourcePoint(binding, owner, 3, key), "a third group may own uncopied legacy rows")
	require.False(t, generationExportCoversSourcePoint(binding, owner, 1, store.HashMetaKey([]byte("outside-projection"))))

	projection.Header.TargetGroupID = 3
	require.False(t, generationExportCoversSourcePoint(binding, owner, 1, key))
	projection.Header.TargetGroupID = owner.GroupID

	projection.Header.RouteStart = []byte("m")
	require.False(t, generationExportCoversSourcePoint(binding, owner, 1, key))
	projection.Header.RouteStart = owner.Start

	projection.SelectKey = nil
	require.False(t, generationExportCoversSourcePoint(binding, owner, 1, key))
}
