package kv

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
)

type generationScanBoundsKey struct{}

type generationScanBounds struct {
	group, routeID uint64
	start, end     []byte
}

func (s *ShardStore) usePromotedRouteScan(ctx context.Context, routes []distribution.Route, start, end []byte, unclamped bool) bool {
	return unclamped && len(start) != 0 && len(end) != 0 && !s3BucketAuxiliaryScanBounds(start, end) &&
		!filesystemUsageScanOverlap(start, end) && s.hasPromotedScanRoute(ctx, routes)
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
	legacyListDelta := isLegacyListDeltaScan(start)
	var out []*store.KVPair
	for _, route := range routes {
		ready, err := s.readyPromotedScanRoute(ctx, route, route.Start, route.End, ts)
		if err != nil {
			return nil, err
		}
		rows, err := s.scanRouteAtDirectionWithReadFenceRouteFilter(ctx, ready, start, end, limit, ts, reverse,
			true, version, route.Start, route.End)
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
