package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

type generationScanBoundsKey struct{}

type generationScanBounds struct {
	group, routeID uint64
	start, end     []byte
}

func (s *ShardStore) usePromotedRouteScan(ctx context.Context, routes []distribution.Route, start, end []byte, unclamped bool) bool {
	return unclamped && promotedNamespaceScanBounds(start, end) && s.hasPromotedScanRoute(ctx, routes)
}

func promotedNamespaceScanBounds(start, end []byte) bool {
	return !containedS3AuxiliaryScan(start, end)
}

func containedS3AuxiliaryScan(start, end []byte) bool {
	if len(end) == 0 {
		return false
	}
	for _, prefix := range s3AuxiliaryScanPrefixes {
		if bytes.HasPrefix(start, prefix) && bytes.Compare(end, store.PrefixScanEnd(prefix)) <= 0 {
			return true
		}
	}
	return false
}

var s3AuxiliaryScanPrefixes = [][]byte{
	[]byte(s3keys.BucketMetaPrefix), []byte(s3keys.BucketGenerationPrefix), []byte(s3keys.BucketCleanupPrefix),
}

func s3AuxiliaryScanOverlap(start, end []byte) bool {
	for _, prefix := range s3AuxiliaryScanPrefixes {
		if scanBoundsOverlap(start, end, prefix, store.PrefixScanEnd(prefix)) {
			return true
		}
	}
	return false
}

func unboundedGenerationScan(start, end []byte) bool {
	return len(start) == 0 || len(end) == 0
}

func generationScanNeedsAllRoutes(start, end []byte) bool {
	return distribution.MigrationScanTouchesInternalKeys(start, end) && !hasMappedGenerationScanBounds(start, end)
}

func hasMappedGenerationScanBounds(start, end []byte) bool {
	if len(end) == 0 {
		return false
	}
	if containedS3AuxiliaryScan(start, end) {
		return true
	}
	if _, _, ok := s3keys.ManifestScanRouteBounds(start, end); ok {
		return true
	}
	if _, _, ok := s3keys.MigrationIntentScanRouteBounds(start, end); ok {
		return true
	}
	if _, _, ok := fskeys.ChunkScanRouteBounds(start, end); ok {
		return true
	}
	if dynamoScanRouteKey(start, end) != nil {
		return true
	}
	if _, exact, ok := listAuxiliaryScanRouteRange(start, end); ok && exact {
		return true
	}
	_, _, exact, ok := redisWideColumnScanRouteRange(start, end)
	return ok && exact
}

// A continued raw scan in this prefix may contain both base metadata and
// legacy deltas. A physical range cannot encode which value form owns a key.
func generationScanMayContainLegacyAliases(start, end []byte) bool {
	legacy := []byte(store.LegacyListMetaDeltaPrefix)
	return !bytes.Equal(end, nextScanCursor(start)) && scanBoundsOverlap(start, end, legacy, store.PrefixScanEnd(legacy))
}

func (s *ShardStore) hasPromotedScanRoute(ctx context.Context, routes []distribution.Route) bool {
	for _, route := range routes {
		group, ok := s.groupForID(route.GroupID)
		if ok && group != nil && group.generationRoute(ctx, route) {
			return true
		}
	}
	return false
}

// A promoted route owns a separate stream even when an untouched route uses
// the same Raft group. Filter the ordinary stream on its logical route too
// so retained physical rows cannot leak back through that route.
func (s *ShardStore) scanPromotedNamespace(ctx context.Context, routes []distribution.Route, start, end []byte, limit int, ts uint64, reverse bool, version uint64) ([]*store.KVPair, error) {
	return s.scanPromotedNamespaceWithOwners(ctx, routes, routes, start, end, limit, ts, reverse, version)
}

func (s *ShardStore) scanPromotedNamespaceWithOwners(ctx context.Context, routes, owners []distribution.Route, start, end []byte, limit int, ts uint64, reverse bool, version uint64) ([]*store.KVPair, error) {
	legacyListDelta := isLegacyListDeltaScan(start)
	var out []*store.KVPair
	for _, route := range routes {
		ready, err := s.readyPromotedScanRoute(ctx, route, route.Start, route.End, ts)
		if err != nil {
			return nil, err
		}
		rows, err := s.scanPromotedNamespaceRoute(ctx, owners, ready, start, end, limit, ts, reverse, version)
		if err != nil {
			return nil, err
		}
		rows = markScanRouteGroup(rows, route.GroupID, legacyListDelta)
		out = mergeAndTrimScanResults(out, rows, limit, reverse, true, legacyListDelta)
	}
	return out, nil
}

func unclampedScanWithoutRouteBounds(clamp bool, start, end []byte) bool {
	return !clamp && !routeScanBoundsPresent(start, end)
}

func (s *ShardStore) scanExplicitPromotedRoutes(ctx context.Context, group uint64, start, end []byte, limit int, ts uint64, reverse bool, readVersion uint64) ([]*store.KVPair, bool, error) {
	if s.engine == nil || explicitGroupResolverOwnedKey(start) || containedS3AuxiliaryScan(start, end) {
		return nil, false, nil
	}
	// Use the same physical-to-logical mapping as unscoped scans. Selecting
	// from the start key alone cannot represent mapped multi-route scans.
	all, _, version := s.routesForScanWithVersion(start, end)
	var routes []distribution.Route
	for _, route := range all {
		if route.GroupID == group {
			routes = append(routes, route)
		}
	}
	if !s.hasPromotedScanRoute(ctx, routes) {
		return nil, false, nil
	}
	rows, err := s.scanPromotedNamespaceWithOwners(ctx, routes, all, start, end, limit, ts, reverse, max(readVersion, version))
	return rows, true, err
}

func (s *ShardStore) readyPromotedScanRoute(ctx context.Context, route distribution.Route, start, end []byte, ts uint64) (distribution.Route, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return route, ErrRouteCutoverPending
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return route, err
	}
	return s.targetReadyRouteForRouteRange(ctx, g, route, start, end)
}

func promotedScanRouteContext(ctx context.Context, route distribution.Route, start, end []byte) context.Context {
	return context.WithValue(ctx, generationScanBoundsKey{}, generationScanBounds{
		group: route.GroupID, routeID: route.RouteID, start: start, end: normalizedRouteScanEnd(end),
	})
}

func (s *ShardStore) scanKeysThroughValueRoutes(ctx context.Context, routes []distribution.Route, start, end []byte, clamp bool) bool {
	if !clamp && s3BucketAuxiliaryScanBounds(start, end) {
		return s.hasPromotedScanRoute(ctx, routes)
	}
	return s.usePromotedRouteScan(ctx, routes, start, end, !clamp)
}

func (s *ShardStore) s3AuxiliaryGenerationScanContext(ctx context.Context, route distribution.Route, start, end []byte) context.Context {
	if s3BucketAuxiliaryScanBounds(start, end) {
		if g, ok := s.groupForID(route.GroupID); ok && g != nil && g.generationPolicyPresent(ctx) {
			return promotedScanRouteContext(ctx, route, route.Start, route.End)
		}
	}
	return ctx
}

func (s *ShardStore) explicitScanReadinessBounds(ctx context.Context, group uint64, start, end, routeStart, routeEnd []byte) ([]byte, []byte) {
	if routeScanBoundsPresent(routeStart, routeEnd) {
		g, _ := s.groupForID(group)
		if isLegacyListDeltaScan(start) || (g != nil && g.generationPolicyPresent(ctx)) {
			return routeStart, normalizedRouteScanEnd(routeEnd)
		}
	}
	return readinessRouteRangeForScan(start, end)
}

func generationProxyScanBounds(ctx context.Context, group uint64, start, end []byte) (uint64, []byte, []byte) {
	bounds, ok := ctx.Value(generationScanBoundsKey{}).(generationScanBounds)
	if ok && !routeScanBoundsPresent(start, end) {
		// The RPC distinguishes an explicitly unbounded interval from an
		// omitted interval. Keep the group selected for this route.
		first := bounds.start
		if first == nil {
			first = []byte{}
		}
		return bounds.group, first, bounds.end
	}
	return group, start, end
}

func (s *ShardStore) scanPromotedNamespaceRoute(ctx context.Context, routes []distribution.Route, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool, version uint64) ([]*store.KVPair, error) {
	if s3AuxiliaryScanOverlap(start, end) {
		return s.scanRouteAtDirectionWithS3AuxiliaryOwnerFilter(ctx, routes, route, start, end, limit, ts, reverse,
			true, version, route.Start, route.End, true)
	}
	return s.scanRouteAtDirectionWithReadFenceRouteFilter(ctx, route, start, end, limit, ts, reverse,
		true, version, route.Start, route.End)
}

func (g *ShardGroup) scanGenerationRoute(ctx context.Context, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	if !unboundedGenerationScan(start, end) && !generationScanMayContainLegacyAliases(start, end) {
		b, st, err := g.generationFor(ctx, route, start, end)
		if err == nil {
			rows, err := b.ScanAt(ctx, st, start, end, limit, ts, reverse)
			return rows, errors.WithStack(err)
		}
		if !errors.Is(err, errGenerationScanSpansBrackets) {
			return nil, err
		}
	}
	return g.scanAcrossGenerationBrackets(ctx, route, start, end, limit, ts, reverse)
}

func (g *ShardGroup) scanAcrossGenerationBrackets(ctx context.Context, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	st, ok := g.Store.(store.RaftControlMetadataStore)
	if !ok || g.generationCodec == nil {
		return nil, ErrRouteCutoverPending
	}
	view, err := readMigrationServingState(ctx, g.Store)
	if err != nil {
		return nil, err
	}
	owner, err := generationOwnerForRange(view, route.GroupID, route.RouteID, route.Start, route.End)
	if err != nil || owner.MinWriteTSExclusive != route.MinWriteTSExclusive {
		return nil, errors.Join(ErrRouteCutoverPending, err)
	}
	parts, err := unboundedGenerationBrackets(ctx, st, g.generationCodec, owner, start, end)
	if err != nil {
		return nil, err
	}
	rows, err := store.ScanGenerationRanges(ctx, st, parts, limit, ts, reverse)
	return rows, errors.WithStack(err)
}

func unboundedGenerationBrackets(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, owner store.MigrationOwnershipState, start, end []byte) ([]store.GenerationScanRange, error) {
	d, err := distribution.ParticipantCommit(ctx, st, owner.JobID)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := verifyGenerationTarget(owner, d); err != nil {
		return nil, err
	}
	lineage, err := generationTargetLineage(ctx, st, owner)
	if err != nil {
		return nil, err
	}
	manifest, err := distribution.PlanMigrationV4Manifest(owner.RouteStart, owner.RouteEnd)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return generationScanRanges(ctx, st, codec, owner, d, lineage, manifest.Entries(), start, end)
}

func generationScanRanges(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, owner store.MigrationOwnershipState, d distribution.MigrationDecision, lineage []byte, entries []distribution.MigrationV4ManifestEntry, start, end []byte) ([]store.GenerationScanRange, error) {
	var parts []store.GenerationScanRange
	sealIndex := 0
	for _, entry := range entries {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		// ParticipantCommit validates completeness and exact manifest order.
		seal := d.Exports[sealIndex]
		sealIndex++
		if entry.Family == distribution.MigrationFamilyTxnMeta {
			continue
		}
		lo, hi := intersectScanBounds(start, end, entry.Start, normalizedRouteScanEnd(entry.End))
		if len(hi) > 0 && bytes.Compare(lo, hi) >= 0 {
			continue
		}
		b, err := generationBracketBinding(ctx, st, codec, owner, d, entry, seal, lineage)
		if err != nil {
			return nil, err
		}
		parts = append(parts, store.GenerationScanRange{Binding: b, Start: lo, End: hi})
	}
	return parts, nil
}
