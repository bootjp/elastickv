package kv

import (
	"bytes"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/store"
)

// A point read can consult one older placement after the current owner.
// An interval owner selects its first intersecting route. Its raw fallback
// remains valid even when the logical interval has no catalog entry.
func projectPointRead(key []byte) (distribution.RouteQuery, []byte) {
	primary := routeKey(key)
	if start, end, ok := s3BucketAuxiliaryRouteRange(key); ok {
		return distribution.RouteQuery{Start: start, End: end}, primary
	}
	legacy := legacyPointRouteKey(key)
	if bytes.Equal(primary, legacy) {
		legacy = nil
	}
	return distribution.RouteQuery{Start: primary, Exact: true}, legacy
}

type scanMerge uint8

const (
	keepRouteOrder scanMerge = iota
	directInterval
	distinctFallbackGroups
	distinctPhysicalRoutes
)

// nil queries preserve raw bounds and clamping. A single unbounded query
// selects the full catalog. An empty, non-nil slice selects no routes.
type scanProjection struct {
	queries []distribution.RouteQuery
	merge   scanMerge
}

func scanInterval(start, end []byte) scanProjection {
	return scanProjection{queries: []distribution.RouteQuery{{Start: start, End: end}}, merge: directInterval}
}

func projectScan(start, end []byte) scanProjection {
	if lo, hi, ok := s3keys.ManifestScanRouteBounds(start, end); ok {
		return scanInterval(lo, hi)
	}
	if lo, hi, ok := s3keys.MigrationIntentScanRouteBounds(start, end); ok {
		return scanInterval(lo, hi)
	}
	if filesystemUsageScanOverlap(start, end) {
		return scanInterval(nil, nil)
	}
	if s3BucketAuxiliaryScanBounds(start, end) {
		return auxiliaryScanProjection(start, end)
	}
	if plan, ok := projectWideColumnScan(start, end); ok {
		return plan
	}
	if plan, ok := projectChunkScan(start, end); ok {
		return plan
	}
	if key := dynamoScanRouteKey(start, end); key != nil {
		return exactScan(key)
	}
	if isLegacyListDeltaScan(start) {
		return projectLegacyDeltaScan(start, end)
	}
	if key := internalCollectionScanUserKey(start, end); key != nil {
		return exactScan(key)
	}
	return scanProjection{}
}

func projectWideColumnScan(start, end []byte) (scanProjection, bool) {
	lo, hi, exact, ok := redisWideColumnScanRouteRange(start, end)
	if !ok {
		return scanProjection{}, false
	}
	q := distribution.RouteQuery{Start: lo, End: hi, Exact: exact}
	if legacyStart, legacyEnd, legacy := redisWideColumnLegacyScanRouteRange(start, end); legacy {
		return scanProjection{queries: []distribution.RouteQuery{q, {Start: legacyStart, End: legacyEnd}}, merge: distinctFallbackGroups}, true
	}
	return scanProjection{queries: []distribution.RouteQuery{q}}, true
}

func exactScan(key []byte) scanProjection {
	return scanProjection{queries: []distribution.RouteQuery{{Start: key, Exact: true}}}
}

func auxiliaryScanProjection(start, end []byte) scanProjection {
	lo, hi := s3BucketAuxiliaryScanRouteRange(start, end)
	return scanProjection{queries: []distribution.RouteQuery{{Start: start, End: end}, {Start: lo, End: hi}}}
}

func projectChunkScan(start, end []byte) (scanProjection, bool) {
	if lo, hi, ok := fskeys.ChunkScanRouteBounds(start, end); ok {
		return scanProjection{queries: []distribution.RouteQuery{{Start: lo, End: hi}}, merge: keepRouteOrder}, true
	}
	left, right, overlap := filesystemChunkScanOverlap(start, end)
	if !overlap {
		return scanProjection{}, false
	}
	lo, hi, ok := fskeys.ChunkScanRouteBounds(left, right)
	if !ok {
		return scanProjection{}, false
	}
	// A mixed interval also covers physical keys outside the chunk family.
	return scanProjection{queries: []distribution.RouteQuery{{Start: start, End: end}, {Start: lo, End: hi}}}, true
}

func projectLegacyDeltaScan(start, end []byte) scanProjection {
	user, scan := legacyDeltaGenerationScan(start, end)
	if (user == nil || !scan) && isBroadLegacyListDeltaScan(start) {
		return scanInterval(nil, nil)
	}
	// Legacy deltas share a prefix with base metadata. Look up the logical
	// owner first, then the stored range, retaining distinct staged routes.
	const logicalAndStored = 2
	plan := scanProjection{queries: make([]distribution.RouteQuery, 0, logicalAndStored), merge: distinctPhysicalRoutes}
	if logical := legacyDeltaGenerationScanKey(start); logical != nil {
		plan.queries = append(plan.queries, distribution.RouteQuery{Start: logical, Exact: true})
	}
	if stored := store.ExtractListUserKey(start); stored != nil {
		var hi []byte
		if len(end) > 0 {
			hi = store.ExtractListUserKey(end)
		}
		plan.queries = append(plan.queries, distribution.RouteQuery{Start: stored, End: normalizedRouteScanEnd(hi)})
	}
	return plan
}

func readinessRouteRange(start []byte, end []byte) ([]byte, []byte) {
	if routeStart, routeEnd, ok := s3BucketAuxiliaryRouteRange(start); ok && (end == nil || bytes.Equal(end, nextScanCursor(start))) {
		return routeStart, routeEnd
	}
	routeStart := routeKey(start)
	if end == nil {
		return routeStart, nil
	}
	routeEnd := routeKey(end)
	if bytes.Compare(routeEnd, routeStart) <= 0 {
		routeEnd = nextScanCursor(routeStart)
	}
	return routeStart, routeEnd
}

func readinessRouteRangeForScan(start []byte, end []byte) ([]byte, []byte) {
	if routeStart, routeEnd, ok := s3keys.ManifestScanRouteBounds(start, end); ok {
		return routeStart, routeEnd
	}
	if s3BucketAuxiliaryScanBounds(start, end) {
		return s3BucketAuxiliaryScanRouteRange(start, end)
	}
	if routeStart, routeEnd, ok := fskeys.ChunkScanRouteBounds(start, end); ok {
		return routeStart, routeEnd
	}
	return readinessRouteRange(start, end)
}

var fsChunkAllPrefix = fskeys.ChunkAllPrefix()

// These keys use partition or filesystem placement. All other explicit
// reads must reject a stale group even after staged visibility clears.
func explicitGroupResolverOwnedKey(key []byte) bool {
	if fskeys.IsOperationProofKey(key) {
		return true
	}
	if sqsRouteKey(key) != nil {
		return true
	}
	// Filesystem chunks are placed per group by the filesystem's own home-slot
	// placement, not by the byte-range catalog: ListFilePlacementStats scans the
	// whole chunk keyspace once per FilesystemGroupIDs entry
	// (internal/filesystem/placement.go scanPlacementChunks), so most of those
	// groups are not the catalog owner of the range and never will be.
	return bytes.HasPrefix(key, fsChunkAllPrefix)
}

func internalCollectionScanUserKey(start, end []byte) []byte {
	if key, exact, ok := listAuxiliaryScanRouteRange(start, end); ok && exact {
		return key
	}
	return scanRouteUserKey(start)
}

func s3BucketAuxiliaryScanBounds(start []byte, end []byte) bool {
	if !bytes.HasPrefix(start, []byte(s3keys.BucketMetaPrefix)) &&
		!bytes.HasPrefix(start, []byte(s3keys.BucketGenerationPrefix)) &&
		!bytes.HasPrefix(start, []byte(s3keys.BucketCleanupPrefix)) {
		return false
	}
	if end == nil {
		return true
	}
	return bytes.Compare(start, end) < 0
}

func s3BucketAuxiliaryScanRouteRange(start []byte, end []byte) ([]byte, []byte) {
	if routeStart, routeEnd, ok := s3BucketAuxiliaryRouteRange(start); ok && end != nil && bytes.Compare(end, prefixScanEnd(start)) <= 0 {
		return routeStart, routeEnd
	}
	routeStart := []byte(s3keys.RoutePrefix)
	return routeStart, prefixScanEnd(routeStart)
}

func filesystemUsageScanOverlap(start []byte, end []byte) bool {
	usageStart := fskeys.UsageRouteAllPrefix()
	usageEnd := prefixScanEnd(usageStart)
	if len(end) > 0 && bytes.Compare(end, usageStart) <= 0 {
		return false
	}
	if len(start) > 0 && bytes.Compare(start, usageEnd) >= 0 {
		return false
	}
	return true
}

func filesystemChunkScanOverlap(start []byte, end []byte) ([]byte, []byte, bool) {
	chunkStart := fskeys.ChunkAllPrefix()
	chunkEnd := prefixScanEnd(chunkStart)
	if len(end) > 0 && bytes.Compare(end, chunkStart) <= 0 {
		return nil, nil, false
	}
	if len(start) > 0 && bytes.Compare(start, chunkEnd) >= 0 {
		return nil, nil, false
	}
	overlapStart := chunkStart
	if len(start) > 0 && bytes.Compare(start, chunkStart) > 0 {
		overlapStart = start
	}
	overlapEnd := chunkEnd
	if len(end) > 0 && bytes.Compare(end, chunkEnd) < 0 {
		overlapEnd = end
	}
	if bytes.Compare(overlapStart, overlapEnd) >= 0 {
		return nil, nil, false
	}
	return overlapStart, overlapEnd, true
}

func projectPrefixWrite(prefix []byte) distribution.RouteQuery {
	if start, end, exact, ok := redisWideColumnScanRouteRange(prefix, prefixScanEnd(prefix)); ok {
		return distribution.RouteQuery{Start: start, End: end, Exact: exact}
	}
	if q, ok := redisInternalPrefixWrite(prefix); ok {
		return q
	}
	if q, ok := redisListPrefixWrite(prefix); ok {
		return q
	}
	if q, ok := dynamoPrefixWrite(prefix); ok {
		return q
	}
	if start, ok := s3keys.BucketScopedRoutePrefix(prefix); ok {
		return distribution.RouteQuery{Start: start, End: prefixScanEnd(start)}
	}
	return distribution.RouteQuery{Start: prefix, End: prefixScanEnd(prefix)}
}

func dynamoPrefixWrite(prefix []byte) (distribution.RouteQuery, bool) {
	for _, family := range dynamoTablePrefixWriteFamilies {
		if bytes.HasPrefix(family, prefix) {
			return distribution.RouteQuery{}, true
		}
		if !bytes.HasPrefix(prefix, family) {
			continue
		}
		route := dynamoRouteKey(prefix)
		if route == nil {
			return distribution.RouteQuery{}, true
		}
		return distribution.RouteQuery{Start: route, Exact: true}, true
	}
	return distribution.RouteQuery{}, false
}

func redisInternalPrefixWrite(prefix []byte) (distribution.RouteQuery, bool) {
	if !bytes.HasPrefix(prefix, redisInternalRoutePrefixBytes) && !bytes.HasPrefix(redisInternalRoutePrefixBytes, prefix) {
		return distribution.RouteQuery{}, false
	}
	if !bytes.HasPrefix(prefix, redisInternalRoutePrefixBytes) {
		return distribution.RouteQuery{}, true
	}
	rest := prefix[len(redisInternalRoutePrefix):]
	sep := bytes.IndexByte(rest, '|')
	if sep < 0 || sep+1 >= len(rest) {
		return distribution.RouteQuery{}, true
	}
	routeStart := rest[sep+1:]
	return distribution.RouteQuery{Start: routeStart, End: prefixScanEnd(routeStart)}, true
}

func redisListPrefixWrite(prefix []byte) (distribution.RouteQuery, bool) {
	if routeStart, exact, ok := listAuxiliaryScanRouteRange(prefix, prefixScanEnd(prefix)); ok {
		return distribution.RouteQuery{Start: routeStart, Exact: exact}, true
	}
	for _, family := range [][]byte{[]byte(store.ListMetaPrefix), []byte(store.ListItemPrefix)} {
		if bytes.HasPrefix(family, prefix) {
			return distribution.RouteQuery{}, true
		}
		if !bytes.HasPrefix(prefix, family) {
			continue
		}
		if bytes.Equal(family, []byte(store.ListItemPrefix)) {
			return distribution.RouteQuery{}, true
		}
		routeStart := prefix[len(family):]
		if len(routeStart) == 0 {
			return distribution.RouteQuery{}, true
		}
		return distribution.RouteQuery{Start: routeStart, End: prefixScanEnd(routeStart)}, true
	}
	return distribution.RouteQuery{}, false
}

// Replay uses a conservative interval even when a live prefix write can
// select a single owner. Keep this independent of the serving catalog.
func routePrefixRange(prefix []byte) ([]byte, []byte) {
	if len(prefix) == 0 {
		return []byte(""), nil
	}
	if start, ok := s3keys.BucketGenerationRoutePrefixForCleanupPrefix(prefix); ok {
		return start, prefixScanEnd(start)
	}
	if start, ok := dynamoExactCleanupRouteKey(prefix); ok {
		return start, routePointRangeEnd(start)
	}
	if start, end, ok := fskeys.ChunkScanRouteBounds(prefix, prefixScanEnd(prefix)); ok {
		return start, end
	}
	if routeKeyspaceWideRawPrefix(prefix) {
		return []byte(""), nil
	}
	start := routeKey(prefix)
	return start, prefixScanEnd(start)
}

// RoutePrefixRange maps a raw key prefix to the routed key range it may touch.
func RoutePrefixRange(prefix []byte) ([]byte, []byte) {
	return routePrefixRange(prefix)
}

func dynamoExactCleanupRouteKey(prefix []byte) ([]byte, bool) {
	switch {
	case bytes.HasPrefix(prefix, dynamoTableMetaPrefixBytes),
		bytes.HasPrefix(prefix, dynamoTableGenerationPrefixBytes),
		bytes.HasPrefix(prefix, dynamoItemPrefixBytes),
		bytes.HasPrefix(prefix, dynamoSealPrefixBytes),
		bytes.HasPrefix(prefix, dynamoGSIPrefixBytes):
	default:
		return nil, false
	}
	start := routeKey(prefix)
	if len(start) == 0 || bytes.Equal(start, prefix) || !bytes.HasPrefix(start, dynamoRoutePrefixBytes) {
		return nil, false
	}
	return start, true
}

func routePointRangeEnd(start []byte) []byte {
	end := make([]byte, 0, len(start)+1)
	end = append(end, start...)
	end = append(end, 0)
	return end
}

func routeKeyspaceWideRawPrefix(prefix []byte) bool {
	if !rawPrefixMayContainRouteMappedKeys(prefix) {
		return false
	}
	return bytes.Equal(routeKey(prefix), prefix)
}

func rawPrefixMayContainRouteMappedKeys(prefix []byte) bool {
	for _, mappedPrefix := range routeMappedRawPrefixes {
		if bytes.HasPrefix(prefix, mappedPrefix) || bytes.HasPrefix(mappedPrefix, prefix) {
			return true
		}
	}
	return false
}

var routeMappedRawPrefixes = append([][]byte{
	[]byte(redisInternalRoutePrefix),
	[]byte(DynamoTableMetaPrefix),
	[]byte(DynamoTableGenerationPrefix),
	[]byte(DynamoItemPrefix),
	[]byte(DynamoSealPrefix),
	[]byte(DynamoGSIPrefix),
	[]byte(store.ListMetaPrefix),
	[]byte(store.ListItemPrefix),
	[]byte(store.ListMetaDeltaPrefix),
	[]byte(store.ListClaimPrefix),
	[]byte(store.HashMetaPrefix),
	[]byte(store.HashFieldPrefix),
	[]byte(store.HashMetaDeltaPrefix),
	[]byte(store.SetMetaPrefix),
	[]byte(store.SetMemberPrefix),
	[]byte(store.SetMetaDeltaPrefix),
	[]byte(store.ZSetMetaPrefix),
	[]byte(store.ZSetMemberPrefix),
	[]byte(store.ZSetScorePrefix),
	[]byte(store.ZSetMetaDeltaPrefix),
	[]byte(store.StreamMetaPrefix),
	[]byte(store.StreamEntryPrefix),
	[]byte(s3keys.BucketMetaPrefix),
	[]byte(s3keys.BucketGenerationPrefix),
	[]byte(s3keys.ObjectManifestPrefix),
	[]byte(s3keys.MigrationIntentPrefix),
	[]byte(s3keys.UploadMetaPrefix),
	[]byte(s3keys.UploadPartPrefix),
	[]byte(s3keys.BlobPrefix),
	[]byte(s3keys.GCUploadPrefix),
	[]byte(s3keys.RoutePrefix),
	fskeys.UsageRouteAllPrefix(),
}, sqsConcreteInternalPrefixBytes...)
