package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// GenerationLookup resolves a physical interval against a committed local
// participant record. Never consult another node or a routing cache in apply.
type GenerationLookup func(ctx context.Context, st store.MVCCStore, group, routeID uint64, start, end []byte) (store.GenerationBinding, error)

func WithGenerationLookup(lookup GenerationLookup) FSMOption {
	return func(f *kvFSM) { f.generationLookup = lookup }
}

// WithProtectedV4Codec uses the native translation for serving and
// participant apply in a protected data group.
func WithProtectedV4Codec(codec v4.Codec) FSMOption {
	return func(f *kvFSM) {
		f.migrationCodec = codec
		f.generationLookup = AppliedGenerationLookup(codec)
	}
}

func (g *ShardGroup) ConfigureGenerationLookup(codec v4.Codec) {
	g.generationCodec = codec
	g.generationLookup = AppliedGenerationLookup(codec)
}

func (g *ShardGroup) generationRoute(ctx context.Context, route distribution.Route) bool {
	return !route.StagedVisibilityActive && route.MinWriteTSExclusive != 0 && g.generationPolicyPresent(ctx)
}

func (g *ShardGroup) generationPolicyPresent(ctx context.Context) bool {
	st, ok := g.Store.(store.RaftControlMetadataStore)
	if !ok {
		return false
	}
	// Legacy promoted ranges can also have a write floor. Only an absent
	// activation permits the legacy fallback, never a broken policy.
	_, _, err := store.ReadRoutePolicy(ctx, st)
	return !errors.Is(err, store.ErrKeyNotFound)
}

func (g *ShardGroup) generationFor(ctx context.Context, route distribution.Route, start, end []byte) (store.GenerationBinding, store.RaftControlMetadataStore, error) {
	st, ok := g.Store.(store.RaftControlMetadataStore)
	if !ok || g.generationLookup == nil {
		return store.GenerationBinding{}, nil, ErrRouteCutoverPending
	}
	b, err := g.generationLookup(ctx, g.Store, route.GroupID, route.RouteID, start, end)
	if errors.Is(err, store.ErrKeyNotFound) {
		return store.GenerationBinding{}, nil, ErrRouteCutoverPending
	}
	if err != nil || b.Group != route.GroupID || b.RouteID != route.RouteID || b.Floor != route.MinWriteTSExclusive {
		return store.GenerationBinding{}, nil, errors.Join(ErrRouteCutoverPending, err)
	}
	return b, st, nil
}

func (g *ShardGroup) generationCommit(ctx context.Context, route distribution.Route, key []byte, ts uint64) (uint64, bool, error) {
	b, st, err := g.generationFor(ctx, route, key, nextScanCursor(key))
	if err != nil {
		return 0, false, err
	}
	stamp, exists, err := b.CommitAt(ctx, st, key, ts)
	return stamp, exists, errors.WithStack(err)
}

func (g *ShardGroup) generationPresence(ctx context.Context, route distribution.Route, keys [][]byte, ts uint64) ([]bool, bool, error) {
	out := make([]bool, len(keys))
	for i, key := range keys {
		_, exists, err := g.generationCommit(ctx, route, key, ts)
		if err != nil {
			return nil, true, err
		}
		out[i] = exists
	}
	return out, true, nil
}

func (g *ShardGroup) generationPoint(ctx context.Context, route distribution.Route, key []byte, ts uint64) (store.VersionedValue, error) {
	b, st, err := g.generationFor(ctx, route, key, nextScanCursor(key))
	if err != nil {
		return store.VersionedValue{}, err
	}
	v, err := b.GetAt(ctx, st, key, ts)
	return v, errors.WithStack(err)
}

func (s *ShardStore) readGenerationPoint(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts, expectedVersion uint64) (store.VersionedValue, error) {
	legacyKey := legacyPointRouteKey(key)
	if s.engine == nil || legacyKey == nil {
		return g.generationPoint(ctx, route, key, ts)
	}
	resolved, version := s.engine.ResolveRoutesWithVersion(
		distribution.RouteQuery{Start: routeKey(key), Exact: true},
		distribution.RouteQuery{Start: legacyKey, Exact: true},
	)
	if expectedVersion != 0 && version != expectedVersion {
		return store.VersionedValue{}, errors.WithStack(ErrRouteCutoverPending)
	}
	var record store.VersionedValue
	var err error
	if legacy, ok := sameGroupLegacyGenerationRoute(route, resolved); ok {
		record, err = s.generationPointWithLegacyFallback(ctx, g, route, legacy, key, legacyKey, ts)
	} else {
		record, err = g.generationPoint(ctx, route, key, ts)
	}
	if s.engine.Version() != version {
		return store.VersionedValue{}, errors.WithStack(ErrRouteCutoverPending)
	}
	return record, err
}

// A promoted export can answer a miss for a physical compatibility key
// that was on its own source. Other legacy groups were outside that export.
func (s *ShardStore) generationProvesSourcePointAbsent(ctx context.Context, owner, source distribution.Route, key []byte, ts, version uint64) (bool, error) {
	if !generationSourceFallbackEligible(owner, source, key, ts, version) {
		return false, nil
	}
	if s.ReadRouteVersion() != version {
		return false, errors.WithStack(ErrRouteCutoverPending)
	}
	g, _ := s.groupForID(owner.GroupID)
	binding, meta, err := generationSourcePointBinding(ctx, g, owner, source.GroupID, key)
	if err != nil || meta == nil {
		return false, err
	}
	absent, err := s.readGenerationPointAbsence(ctx, g, owner, binding, meta, key, ts)
	if absent && s.ReadRouteVersion() != version {
		return false, errors.WithStack(ErrRouteCutoverPending)
	}
	return absent, err
}

func (s *ShardStore) readGenerationPointAbsence(ctx context.Context, g *ShardGroup, owner distribution.Route,
	binding store.GenerationBinding, meta store.RaftControlMetadataStore, key []byte, ts uint64,
) (bool, error) {
	engine := engineForGroup(g)
	fence, ready := leaseReadFenceStart(engine)
	if !ready || !fence.present || !generationPointReadReady(ctx, g, engine) {
		return false, nil
	}
	if err := s.verifyTargetReadinessForRange(ctx, g, owner, key, nextScanCursor(key)); err != nil {
		return false, err
	}
	absent, err := binding.PointAbsent(ctx, meta, key, ts)
	return absent && leaseReadFenceValid(engine, fence), errors.WithStack(err)
}

func generationPointReadReady(ctx context.Context, g *ShardGroup, engine raftengine.Engine) bool {
	if isLeaderEngine(engine) {
		return isLinearizableRaftLeader(ctx, engine)
	}
	// A destination follower must apply the leader's read barrier before
	// opening its local generation. A remote miss alone is not proof.
	return g.leaderRead != nil && waitForAppliedLeaseRead(ctx, g)
}

func generationSourceFallbackEligible(owner, source distribution.Route, key []byte, ts, version uint64) bool {
	legacyKey := legacyPointRouteKey(key)
	return legacyKey != nil && !isTxnInternalKey(key) && source.GroupID != owner.GroupID &&
		validLegacyAbsenceSnapshot(ts, version) && legacyAbsenceOwnerAt(owner, ts) &&
		routeContainsKey(source, legacyKey)
}

// Select a binding before requesting a read barrier. The binding's reader
// revalidates the seal and current ownership after the barrier has applied.
func generationSourcePointBinding(ctx context.Context, g *ShardGroup, owner distribution.Route, source uint64, key []byte) (store.GenerationBinding, store.RaftControlMetadataStore, error) {
	if g == nil || g.Store == nil || !g.generationRoute(ctx, owner) {
		return store.GenerationBinding{}, nil, nil
	}
	binding, meta, err := g.generationFor(ctx, owner, key, nextScanCursor(key))
	if err != nil {
		return store.GenerationBinding{}, nil, err
	}
	if !generationExportCoversSourcePoint(binding, owner, source, key) {
		return store.GenerationBinding{}, nil, nil
	}
	return binding, meta, nil
}

func generationExportCoversSourcePoint(binding store.GenerationBinding, owner distribution.Route, sourceGroup uint64, key []byte) bool {
	projection := binding.Authority.Projection
	if projection == nil || projection.Header == nil || projection.SelectKey == nil {
		return false
	}
	header := projection.Header
	if header.SourceGroupID != sourceGroup || header.TargetGroupID != owner.GroupID ||
		!bytes.Equal(header.RouteStart, owner.Start) || !bytes.Equal(header.RouteEnd, owner.End) {
		return false
	}
	covered, err := projection.SelectKey(key)
	return err == nil && covered
}

func sameGroupLegacyGenerationRoute(route distribution.Route, resolved [][]distribution.Route) (distribution.Route, bool) {
	if len(resolved[0]) != 1 || len(resolved[1]) != 1 {
		return distribution.Route{}, false
	}
	primary, legacy := resolved[0][0], resolved[1][0]
	ok := primary.RouteID == route.RouteID && primary.GroupID == route.GroupID &&
		primary.MinWriteTSExclusive == route.MinWriteTSExclusive &&
		legacy.RouteID != route.RouteID && legacy.GroupID == route.GroupID && readableLegacyGenerationFallbackRoute(legacy)
	return legacy, ok
}

func readableLegacyGenerationFallbackRoute(route distribution.Route) bool {
	return (route.State == distribution.RouteStateActive || route.State == distribution.RouteStateWriteFenced) &&
		route.MinWriteTSExclusive == 0 && route.MigrationJobID == 0 && !route.StagedVisibilityActive
}

func (s *ShardStore) generationPointWithLegacyFallback(ctx context.Context, g *ShardGroup, route, legacy distribution.Route,
	key, legacyKey []byte, ts uint64,
) (store.VersionedValue, error) {
	checked, legacyErr := s.targetReadyRouteForRouteRange(ctx, g, legacy, legacyKey, nextScanCursor(legacyKey))
	if legacyErr != nil || checked.RouteID != legacy.RouteID || checked.GroupID != legacy.GroupID || checked.MinWriteTSExclusive != 0 {
		legacyErr = errors.Join(ErrRouteCutoverPending, legacyErr)
	}
	binding, meta, err := g.generationFor(ctx, route, key, nextScanCursor(key))
	if err != nil {
		return store.VersionedValue{}, err
	}
	record, err := binding.GetAtWithLegacyFallback(ctx, meta, key, ts, legacyErr)
	return record, errors.WithStack(err)
}

func (s *ShardStore) scanVisibleRoute(ctx context.Context, g *ShardGroup, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	if routeHasStagedVisibility(route) {
		return s.scanRouteWithStagedVisibility(ctx, g, route, start, end, limit, ts, reverse)
	}
	if g.generationRoute(ctx, route) {
		return g.scanGenerationRoute(ctx, route, start, end, limit, ts, reverse)
	}
	if reverse {
		return localReverseScanRows(ctx, g.Store, start, end, limit, ts)
	}
	rows, err := g.Store.ScanAt(ctx, start, end, limit, ts)
	return rows, errors.WithStack(err)
}

type generationOnePhaseKey struct{}

// Carry the protected policy cut to the final indexed OCC check. Two-phase
// transactions, retry receipts and prefix enumeration require separate paths.
func (f *kvFSM) checkGenerationMutationSupport(ctx context.Context, req *pb.Request, view store.MigrationServingState, ranges []migrationApplyRange) (context.Context, error) {
	if len(view.Ownership)+len(view.Partitions.Partitions) == 0 || !requiresGenerationMutationRead(req) {
		return ctx, nil
	}
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return ctx, nil
	}
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if errors.Is(err, store.ErrKeyNotFound) {
		return ctx, nil
	}
	if err != nil || policy.Identity.Group != f.shardGroupID {
		return ctx, errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	for _, proof := range migrationAdmissionProofs(view) {
		if generationMutationAffected(req, ranges, proof, policy.Identity.Group, activation) {
			ctx, err = admitGenerationOnePhase(ctx, req, proof, activation)
			if err != nil {
				return ctx, err
			}
		}
	}
	return ctx, nil
}

func generationMutationAffected(req *pb.Request, ranges []migrationApplyRange, proof migrationAdmissionProof, group, activation uint64) bool {
	return promotedGenerationMutationOwner(proof, group, activation) &&
		(generationMutationIntersects(req, proof.RouteStart, proof.RouteEnd) ||
			generationTxnIntersects(req, ranges, proof.RouteStart, proof.RouteEnd))
}

func promotedGenerationMutationOwner(proof migrationAdmissionProof, group, activation uint64) bool {
	return proof.Role == store.MigrationOwner && proof.LocalGroupID == group && proof.AppliedIndex > activation &&
		proof.MinWriteTSExclusive != 0 && !proof.Staged
}

func admitGenerationOnePhase(ctx context.Context, req *pb.Request, proof migrationAdmissionProof, activation uint64) (context.Context, error) {
	if ctx.Value(generationDataFrameKey{}) != true || !req.GetIsTxn() || req.GetPhase() != pb.Phase_NONE ||
		proof.partition != nil || requestUsesCAS(req) {
		return ctx, ErrRouteCutoverPending
	}
	meta, muts, err := extractTxnMeta(req.GetMutations())
	if err != nil {
		return ctx, err
	}
	if meta.PrevCommitTS != 0 || generationTxnHasLegacyAliases(muts, req.GetReadKeys()) {
		return ctx, ErrRouteCutoverPending
	}
	return context.WithValue(ctx, generationOnePhaseKey{}, activation), nil
}

func generationTxnHasLegacyAliases(muts []*pb.Mutation, keys [][]byte) bool {
	for _, m := range muts {
		if store.ExtractLegacyListUserKeyFromDelta(m.GetKey()) != nil || m.GetOp() == pb.Op_DEL_PREFIX {
			return true
		}
	}
	for _, key := range keys {
		if store.ExtractLegacyListUserKeyFromDelta(key) != nil {
			return true
		}
	}
	return false
}

func generationMutationIntersects(req *pb.Request, start, end []byte) bool {
	for _, mut := range req.GetMutations() {
		key := mut.GetKey()
		if mut.GetOp() == pb.Op_DEL_PREFIX {
			lo, hi := routePrefixRange(key)
			if legacyListDeltaPrefixOverlap(key) || routeRangeIntersects(start, end, lo, hi) {
				return true
			}
		}
		if mut.GetRequireAbsent() && generationKeyIntersects(key, start, end) {
			return true
		}
	}
	return false
}

func generationKeyIntersects(key, start, end []byte) bool {
	lo, hi := readinessRouteRangeForScan(key, nextScanCursor(key))
	if routeRangeIntersects(start, end, lo, hi) {
		return true
	}
	return generationLegacyAliasIntersects(key, start, end)
}

func generationTxnIntersects(req *pb.Request, ranges []migrationApplyRange, start, end []byte) bool {
	if !req.GetIsTxn() || requestUsesCAS(req) {
		return false
	}
	for _, r := range ranges {
		if routeRangeIntersects(start, end, r.start, r.end) {
			return true
		}
	}
	for _, mut := range req.GetMutations() {
		if generationLegacyAliasIntersects(mut.GetKey(), start, end) {
			return true
		}
	}
	for _, key := range req.GetReadKeys() {
		if generationLegacyAliasIntersects(key, start, end) {
			return true
		}
	}
	return false
}

func generationLegacyAliasIntersects(key, start, end []byte) bool {
	logical := store.ExtractLegacyListUserKeyFromDelta(key)
	return logical != nil && routeRangeIntersects(start, end, logical, nextScanCursor(logical))
}

func requiresGenerationMutationRead(req *pb.Request) bool {
	if req.GetIsTxn() && !requestUsesCAS(req) {
		return true
	}
	for _, mut := range req.GetMutations() {
		if mut.GetOp() == pb.Op_DEL_PREFIX || mut.GetRequireAbsent() {
			return true
		}
	}
	return false
}

// A current scoped token implies an applied owner. Missing its replicated
// decision or generation is a local apply failure, not a client verdict.
var errAppliedGenerationUnavailable = errors.New("applied V4 generation unavailable")

func (f *kvFSM) bindGenerationCAS(ctx context.Context, key []byte, floor uint64) (context.Context, error) {
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok || f.generationLookup == nil {
		return nil, errAppliedGenerationUnavailable
	}
	b, err := f.generationLookup(ctx, f.store, f.shardGroupID, 0, key, nextScanCursor(key))
	if err != nil {
		return nil, errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	if b.Group != f.shardGroupID || b.Floor != floor {
		return nil, errAppliedGenerationUnavailable
	}
	bound, err := b.BindApply(ctx, st)
	if err != nil {
		return nil, errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	return bound, nil
}
