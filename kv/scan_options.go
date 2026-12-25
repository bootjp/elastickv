package kv

import "github.com/bootjp/elastickv/distribution"

// Physical keys and visible row budget. Slice contents are borrowed and immutable.
type scanRange struct {
	start, end []byte
	limit      int
}

// Logical routing bounds can differ from the physical range (e.g. list deltas).
type scanReadFence struct {
	ts, routeVersion     uint64
	routeStart, routeEnd []byte
}

type scanOptions struct {
	scanRange
	scanReadFence
	reverse, clampToRoutes, dedupeByKey bool
}

func newScanOptions(start, end []byte, limit int, ts uint64) scanOptions {
	return scanOptions{scanRange: scanRange{start: start, end: end, limit: limit}, scanReadFence: scanReadFence{ts: ts}}
}

func (o scanOptions) reversed() scanOptions {
	o.reverse = true
	return o
}

func (o scanOptions) withRouting(clamp bool, version uint64) scanOptions {
	o.clampToRoutes = clamp
	o.routeVersion = max(o.routeVersion, version)
	return o
}

func (o scanOptions) forRoute(route distribution.Route) scanOptions {
	if o.clampToRoutes {
		o.start = clampScanStart(o.start, route.Start)
		o.end = clampScanEnd(o.end, route.End)
	}
	return o
}
