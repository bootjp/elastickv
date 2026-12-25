package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/s3keys"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const (
	proxyForwardTimeout          = 5 * time.Second
	readRouteVersionWaitTimeout  = 200 * time.Millisecond
	readRouteVersionPollInterval = 2 * time.Millisecond
)

const maxTSOCommitFloorConcurrency = 16

// ShardStore routes MVCC reads to shard-specific stores and proxies to leaders when needed.
type ShardStore struct {
	operationAdmission OperationAdmission
	startupControlRPC  StartupControlRPC
	engine             *distribution.Engine
	groups             map[uint64]*ShardGroup
	partitionResolver  PartitionResolver
	// readWatermarkAdvance enables ensureReadWatermark. It is opt-in until
	// every replica understands the advance entry (rolling upgrades).
	readWatermarkAdvance     bool
	snapshotPrepareDrain     *sync.Map
	snapshotPrepareAdmission func(uint64) ([4]uint64, bool)

	connCache GRPCConnCache
}

var (
	ErrCrossShardMutationBatchNotSupported     = errors.New("cross-shard mutation batches are not supported")
	ErrRouteCutoverPending                     = errors.New("route cutover pending")
	ErrExplicitGroupStagedVisibilityUnresolved = errors.New("explicit group read cannot resolve staged visibility route")
	ErrExplicitGroupRouteOwnerMismatch         = errors.New("explicit group read does not own the requested key range")
	ErrReadRouteVersionUnavailable             = errors.New("read route version is not locally available")
	ErrFilesystemPlacementTargetNotFound       = errors.New("filesystem placement target group has no routable home slot")
	ErrRouteWriteBelowFloor                    = ErrRouteWriteTimestampTooLow
)

var ErrTSOCommitFloorUnavailable = errors.New("tso: authoritative data-group commit floor is unavailable")

// TSOCutoverFloorProvider supplies the highest commit timestamp that the
// dedicated TSO must exceed before a leader term can issue a window.
type TSOCutoverFloorProvider interface {
	GlobalCommittedTimestampFloor(context.Context) (uint64, error)
}

// NewShardStore creates a sharded MVCC store wrapper.
func NewShardStore(engine *distribution.Engine, groups map[uint64]*ShardGroup) *ShardStore {
	return &ShardStore{
		engine: engine,
		groups: groups,
	}
}

// JournalSingleGroupAtVersion proves that a journal attempt could only have
// used the one-phase path at the pinned catalog version.
func (s *ShardStore) JournalSingleGroupAtVersion(observed uint64) bool {
	if s == nil || s.engine == nil || s.partitionResolver != nil {
		return false
	}
	version, tracked := DecodeObservedRouteVersion(observed)
	if !tracked {
		return false
	}
	snapshot := s.engine.AppliedCatalogSnapshot()
	if snapshot.Version != version || len(snapshot.Routes) != 1 {
		return false
	}
	route := snapshot.Routes[0]
	return len(route.Start) == 0 && len(route.End) == 0 && route.GroupID != 0 && route.State == distribution.RouteStateActive
}

// CanReadSealedItemAt checks the premises for omitting a DynamoDB condition
// writeback. The seal and item must share an active owner, the owner must
// have applied the seal at ts, and no earlier PREPARE may remain unresolved.
func (s *ShardStore) CanReadSealedItemAt(ctx context.Context, key, seal []byte, ts uint64) bool {
	if !bytes.Equal(routeKey(key), routeKey(seal)) {
		return false
	}
	route, group, version, ok := s.routeAndGroupForKeyWithVersion(key)
	if !ok || group == nil || group.Store == nil || route.State != distribution.RouteStateActive || route.StagedVisibilityActive {
		return false
	}
	applied, err := s.CommittedVersionAtGroupAuthoritative(ctx, seal, route.GroupID, ts)
	if err != nil || !applied {
		return false
	}
	_, err = s.getGroupAtWithReadFence(ctx, route.GroupID, txnLockKey(key), ts, version)
	return errors.Is(err, store.ErrKeyNotFound) && s.ReadRouteVersion() == version
}

// SetOperationAdmission must be called before starting receiver operations.
func (s *ShardStore) SetOperationAdmission(hook OperationAdmission) {
	s.operationAdmission = hook
}

// WithPartitionResolver installs the same partition-keyspace resolver used by
// ShardedCoordinator. ShardStore keeps normal byte-range routing for ordinary
// calls, but backup scanners need the resolver to decide which physical group
// owns partition-routed keys discovered while scanning every group.
// WithReadWatermarkAdvance makes cross-group snapshot reads raise a lagging
// group's watermark to the snapshot before reading (ensureReadWatermark).
// Enable it only once every replica of every group runs a binary that
// understands the advance entry: an older replica skips the entry without
// raising its watermark and would then accept one-phase writes its peers
// fence.
func (s *ShardStore) WithReadWatermarkAdvance() *ShardStore {
	if s != nil {
		s.readWatermarkAdvance = true
	}
	return s
}

func (s *ShardStore) WithPartitionResolver(r PartitionResolver) *ShardStore {
	if s != nil {
		s.partitionResolver = r
	}
	return s
}

func (s *ShardStore) ReadRouteVersion() uint64 {
	if s == nil || s.engine == nil {
		return 0
	}
	return s.engine.Version()
}

func (s *ShardStore) awaitReadRouteVersion(ctx context.Context, requested uint64) error {
	// Migration floors are proved against the selected route's coherent store
	// view before data access, including when no catalog version was requested.
	if requested == 0 || s.ReadRouteVersion() >= requested {
		return nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, readRouteVersionWaitTimeout)
	defer cancel()
	ticker := time.NewTicker(readRouteVersionPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-waitCtx.Done():
			// The wait ending explains the route lag. Keep one error cause so
			// the receiver can classify it without masking a secondary failure.
			return errors.Wrapf(ErrReadRouteVersionUnavailable, "requested=%d current=%d: %s", requested, s.ReadRouteVersion(), waitCtx.Err().Error())
		case <-ticker.C:
			if s.ReadRouteVersion() >= requested {
				return nil
			}
		}
	}
}

// FilesystemGroupForHome resolves the group that owns one file-home route.
func (s *ShardStore) FilesystemGroupForHome(homeSlot uint64, inode uint64) (uint64, bool) {
	if s == nil || s.engine == nil {
		return 0, false
	}
	route, ok := s.engine.GetRoute(fskeys.ChunkRouteKey(homeSlot, inode))
	if !ok {
		return 0, false
	}
	return route.GroupID, true
}

// FilesystemGroupIDs returns every physical group that may retain filesystem
// chunks, including stale copies no longer owned by the current route catalog.
func (s *ShardStore) FilesystemGroupIDs() []uint64 {
	if s == nil {
		return nil
	}
	groupIDs := make([]uint64, 0, len(s.groups))
	for groupID, group := range s.groups {
		// Skip store-less groups. The dedicated TSO group (0) is registered
		// here so leader routing and lease renewal can reach it, but it opens
		// no MVCC store and can never hold filesystem chunks. Scanning it is a
		// no-op rather than an error, so this is not a correctness fix -- it
		// removes one pointless scan per group per placement collection.
		if group == nil || group.Store == nil {
			continue
		}
		groupIDs = append(groupIDs, groupID)
	}
	slices.Sort(groupIDs)
	return groupIDs
}

// LocalStoreForKey resolves the local store that owns a raw key in this
// process. S3 chunkblob backfill uses this for peer-local auxiliary rows, which
// bypass Raft but must still follow the same route catalog as the public paths.
func (s *ShardStore) LocalStoreForKey(key []byte) (store.MVCCStore, bool) {
	_, group, _, ok := s.routeAndGroupForKeyWithVersion(key)
	if !ok || group == nil || group.Store == nil {
		return nil, false
	}
	return group.Store, true
}

// LocalStores returns every local physical store once. It is intentionally not
// filtered by current route ownership because startup backfill must recover
// chunkrefs restored from snapshots or retained after a route move.
func (s *ShardStore) LocalStores() []store.MVCCStore {
	if s == nil {
		return nil
	}
	groupIDs := make([]uint64, 0, len(s.groups))
	for groupID := range s.groups {
		groupIDs = append(groupIDs, groupID)
	}
	slices.Sort(groupIDs)
	stores := make([]store.MVCCStore, 0, len(groupIDs))
	for _, groupID := range groupIDs {
		group := s.groups[groupID]
		if group == nil || group.Store == nil {
			continue
		}
		stores = append(stores, group.Store)
	}
	return stores
}

// ResolveFilesystemHomeSlot finds a home token whose file route belongs to
// targetGroup. It derives candidates from current route boundaries and verifies
// each candidate against the live catalog before returning it.
func (s *ShardStore) ResolveFilesystemHomeSlot(targetGroup uint64, inode uint64) (uint64, error) {
	if s == nil || s.engine == nil || targetGroup == 0 {
		return 0, ErrFilesystemPlacementTargetNotFound
	}
	prefix := fskeys.ChunkRouteAllPrefix()
	routes := s.engine.GetIntersectingRoutes(prefix, prefixScanEnd(prefix))
	homes := filesystemHomeCandidates(routes, targetGroup, prefix)
	for _, home := range homes {
		groupID, ok := s.FilesystemGroupForHome(home, inode)
		if ok && groupID == targetGroup {
			return home, nil
		}
	}
	return 0, errors.Wrapf(ErrFilesystemPlacementTargetNotFound, "group_id=%d inode=%d", targetGroup, inode)
}

func filesystemHomeCandidates(routes []distribution.Route, targetGroup uint64, prefix []byte) []uint64 {
	candidates := map[uint64]struct{}{targetGroup: {}}
	for _, route := range routes {
		if route.GroupID != targetGroup {
			continue
		}
		addFilesystemRouteHomeCandidates(candidates, route, prefix)
	}
	homes := make([]uint64, 0, len(candidates))
	for home := range candidates {
		homes = append(homes, home)
	}
	slices.Sort(homes)
	return homes
}

func addFilesystemRouteHomeCandidates(candidates map[uint64]struct{}, route distribution.Route, prefix []byte) {
	if home, ok := filesystemHomeCandidateFromBound(route.Start, false); ok {
		candidates[home] = struct{}{}
		if home < math.MaxUint64 {
			candidates[home+1] = struct{}{}
		}
	} else if bytes.Compare(route.Start, prefix) <= 0 {
		candidates[0] = struct{}{}
	}
	if home, ok := filesystemHomeCandidateFromBound(route.End, true); ok {
		candidates[home] = struct{}{}
		if home > 0 {
			candidates[home-1] = struct{}{}
		}
	} else if route.End == nil || bytes.Compare(route.End, prefixScanEnd(prefix)) >= 0 {
		candidates[math.MaxUint64] = struct{}{}
	}
}

func filesystemHomeCandidateFromBound(bound []byte, upper bool) (uint64, bool) {
	prefix := fskeys.ChunkRouteAllPrefix()
	if !bytes.HasPrefix(bound, prefix) || len(bound) == len(prefix) {
		return 0, false
	}
	rest := bound[len(prefix):]
	var encoded [8]byte
	if upper {
		for i := range encoded {
			encoded[i] = math.MaxUint8
		}
	}
	copy(encoded[:], rest[:min(len(rest), len(encoded))])
	return binary.BigEndian.Uint64(encoded[:]), true
}

func (s *ShardStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	return s.GetAtWithReadFence(ctx, key, ts, 0, 0)
}

func (s *ShardStore) GetVersionAt(ctx context.Context, key []byte, ts uint64) (store.VersionedValue, error) {
	return s.GetVersionAtWithReadFence(ctx, key, ts, 0, 0)
}

func (s *ShardStore) GetVersionAtWithReadFence(ctx context.Context, key []byte, ts uint64, groupID uint64, readRouteVersion uint64) (store.VersionedValue, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return store.VersionedValue{}, err
	}
	route, version, ok := s.versionReadRoute(key, groupID)
	if !ok {
		return store.VersionedValue{}, store.ErrNotSupported
	}
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil || g.versionReadAdmission == nil {
		return store.VersionedValue{}, store.ErrNotSupported
	}
	return s.readPointInGroup(ctx, g, route, key, ts, route.GroupID, max(version, readRouteVersion), true)
}

func (s *ShardStore) versionReadRoute(key []byte, groupID uint64) (distribution.Route, uint64, bool) {
	if s.engine == nil || !versionCASDirectKey(key) {
		return distribution.Route{}, 0, false
	}
	if _, partitioned, err := s.partitionOwner(key); partitioned || err != nil {
		return distribution.Route{}, 0, false
	}
	route, version, ok := s.engine.GetRouteWithVersion(key)
	return route, version, ok && (versionCASInitialRoute(route) || casCandidateRoute(route, true)) && (groupID == 0 || groupID == route.GroupID)
}

func (s *ShardStore) GetAtWithReadFence(ctx context.Context, key []byte, ts uint64, groupID uint64, readRouteVersion uint64) ([]byte, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if value, handled, err := s.partitionTxnGetAtWithReadFence(ctx, key, ts, groupID, readRouteVersion); handled {
		return value, err
	}
	if groupID != 0 {
		return s.getGroupAtWithReadFence(ctx, groupID, key, ts, readRouteVersion)
	}
	routes, routeVersion := s.pointReadRoutesWithVersion(key)
	readRouteVersion = max(readRouteVersion, routeVersion)
	return s.getPointReadRoutes(ctx, routes, key, ts, readRouteVersion)
}

func (s *ShardStore) getPointReadRoutes(ctx context.Context, routes []distribution.Route, key []byte, ts, readRouteVersion uint64) ([]byte, error) {
	for i, route := range routes {
		value, err := s.getRouteAt(ctx, route, key, ts, readRouteVersion)
		if err == nil {
			return value, nil
		}
		if !errors.Is(err, store.ErrKeyNotFound) {
			if s.retiredLegacyPointAbsent(ctx, err, i, route, key, ts, readRouteVersion) {
				continue
			}
			return nil, err
		}
		stop, err := s.routeMissStopsPointFallback(ctx, routes, i, route, key, ts, readRouteVersion)
		if err != nil {
			return nil, err
		}
		if stop {
			return nil, store.ErrKeyNotFound
		}
	}
	return nil, store.ErrKeyNotFound
}

// GetGroupAt reads a key from the explicitly selected Raft group.
// It is for keyspaces whose owner is resolved outside the byte-range
// engine (for example SQS HT-FIFO's (queue, partition) resolver).
func (s *ShardStore) GetGroupAt(ctx context.Context, groupID uint64, key []byte, ts uint64) ([]byte, error) {
	return s.getGroupAtWithReadFence(ctx, groupID, key, ts, 0)
}

func (s *ShardStore) getGroupAtWithReadFence(ctx context.Context, groupID uint64, key []byte, ts uint64, readRouteVersion uint64) ([]byte, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	g, ok := s.groupForID(groupID)
	if !ok || g == nil || g.Store == nil {
		return nil, store.ErrKeyNotFound
	}
	route, version, err := s.routeForExplicitGroupKey(groupID, key)
	if err != nil {
		return nil, err
	}
	if readRouteVersion == 0 {
		readRouteVersion = version
	}
	return s.getGroupAt(ctx, g, route, key, ts, groupID, readRouteVersion)
}

func (s *ShardStore) getRouteAt(ctx context.Context, route distribution.Route, key []byte, ts uint64, readRouteVersion uint64) ([]byte, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, store.ErrKeyNotFound
	}
	return s.getGroupAt(ctx, g, route, key, ts, route.GroupID, readRouteVersion)
}

func (s *ShardStore) getGroupAt(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts uint64, groupID uint64, readRouteVersion uint64) ([]byte, error) {
	record, err := s.readPointInGroup(ctx, g, route, key, ts, groupID, readRouteVersion, false)
	return record.Value, err
}

func unavailablePointRead(needCommitTS bool) error {
	if needCommitTS {
		return store.ErrNotSupported
	}
	return store.ErrKeyNotFound
}

func (s *ShardStore) readPointInGroup(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts uint64, groupID uint64, readRouteVersion uint64, needCommitTS bool) (store.VersionedValue, error) {
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return store.VersionedValue{}, err
	}
	if engineForGroup(g) == nil {
		return s.localReadPoint(ctx, g, route, key, ts, readRouteVersion, needCommitTS)
	}
	if isLinearizableRaftLeader(ctx, engineForGroup(g)) {
		return s.leaderReadPoint(ctx, g, route, key, ts, readRouteVersion, needCommitTS)
	}
	if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
		return store.VersionedValue{}, err
	}
	return s.proxyRawGet(ctx, g, &pb.RawGetRequest{Key: key, Ts: ts, GroupId: groupID, ReadRouteVersion: readRouteVersion, NeedCommitTs: needCommitTS})
}

// routeHasLatestVersionVisibleAt reports whether this route can answer the read
// itself, which is what stops the point-read fallback from trying a legacy
// route. If the exact local/remote presence probe is unavailable, stop the
// fallback anyway: the old latest-commit heuristic cannot distinguish "no
// version" from "a tombstone at or before ts plus a newer future version".
func (s *ShardStore) routeHasLatestVersionVisibleAt(ctx context.Context, route distribution.Route, key []byte, ts uint64, readRouteVersion uint64) (bool, error) {
	if exists, ok, err := s.routeHasVersionAtOrBefore(ctx, route, key, ts); ok || err != nil {
		return exists, err
	}
	if visible, ok, err := s.routeHasVersionAtOrBeforeRemote(ctx, route, key, ts, readRouteVersion); ok || err != nil {
		return visible, err
	}
	return true, nil
}

func (s *ShardStore) routeHasVersionAtOrBeforeRemote(ctx context.Context, route distribution.Route, key []byte, ts uint64, readRouteVersion uint64) (bool, bool, error) {
	if ts == 0 {
		return false, false, nil
	}
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil {
		return false, false, nil
	}
	engine := engineForGroup(g)
	if engine == nil {
		return false, false, nil
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return false, false, nil
	}
	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return false, false, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	resp, err := pb.NewRawKVClient(conn).RawLatestCommitTS(rpcCtx, &pb.RawLatestCommitTSRequest{
		Key:                key,
		ReadRouteVersion:   readRouteVersion,
		GroupId:            route.GroupID,
		VersionVisibleAtTs: ts,
	})
	if err != nil {
		return false, false, errors.WithStack(err)
	}
	if !resp.GetVersionVisibleSupported() {
		return false, false, nil
	}
	return resp.GetVersionVisible(), true, nil
}

// VersionExistsAtOrBeforeGroupWithReadFence serves the remote half of
// routeHasVersionAtOrBeforeRemote. The second bool reports whether this node
// could answer authoritatively; a replica that is no longer the group leader
// says no rather than guessing.
func (s *ShardStore) VersionExistsAtOrBeforeGroupWithReadFence(ctx context.Context, key []byte, groupID uint64, ts uint64, readRouteVersion uint64) (bool, bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return false, false, err
	}
	route := s.explicitPresenceRoute(groupID, key)
	if groupID == 0 {
		resolved, ok := s.engine.GetRoute(routeKey(key))
		if !ok {
			return false, true, nil
		}
		route = resolved
	}
	return s.routeHasVersionAtOrBefore(ctx, route, key, ts)
}

func (s *ShardStore) explicitPresenceRoute(groupID uint64, key []byte) distribution.Route {
	if groupID != 0 && s.engine != nil {
		routes, _ := s.pointReadRoutesWithVersion(key)
		for _, route := range routes {
			if route.GroupID == groupID {
				return route
			}
		}
	}
	return distribution.Route{GroupID: groupID}
}

func (s *ShardStore) routeHasVersionAtOrBefore(ctx context.Context, route distribution.Route, key []byte, ts uint64) (bool, bool, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g.Store == nil {
		return false, true, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return false, true, err
	}
	if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
		return false, true, err
	}
	if engine := engineForGroup(g); engine != nil && !isLinearizableRaftLeader(ctx, engine) {
		return false, false, nil
	}
	if g.generationRoute(ctx, route) {
		_, exists, err := g.generationCommit(ctx, route, key, ts)
		return exists, true, err
	}
	checker, ok := g.Store.(store.VersionPresenceReader)
	if !ok {
		return false, false, nil
	}
	exists, err := checker.VersionExistsAtOrBefore(ctx, key, ts)
	return exists, true, errors.WithStack(err)
}

func (s *ShardStore) routeMissStopsPointFallback(ctx context.Context, routes []distribution.Route, routeIndex int, route distribution.Route, key []byte, ts uint64, readRouteVersion uint64) (bool, error) {
	if routeIndex != 0 || len(routes) < 2 {
		return false, nil
	}
	absent, err := s.generationProvesSourcePointAbsent(ctx, route, routes[1], key, ts, readRouteVersion)
	if err != nil || absent {
		return absent, err
	}
	return s.routeHasLatestVersionVisibleAt(ctx, route, key, ts, readRouteVersion)
}

const pointReadRouteCandidateCapacity = 2

func (s *ShardStore) pointReadRoutesWithVersion(key []byte) ([]distribution.Route, uint64) {
	if routes, version, ok := s.s3BucketAuxiliaryPointReadRoutesWithVersion(key); ok {
		return routes, version
	}
	primaryKey := routeKey(key)
	legacyKey := legacyPointRouteKey(key)
	if legacyKey == nil || bytes.Equal(legacyKey, primaryKey) {
		return s.singlePointReadRouteWithVersion(primaryKey)
	}
	return s.primaryAndLegacyPointReadRoutesWithVersion(primaryKey, legacyKey)
}

func (s *ShardStore) s3BucketAuxiliaryPointReadRoutesWithVersion(key []byte) ([]distribution.Route, uint64, bool) {
	start, end, auxiliary := s3BucketAuxiliaryRouteRange(key)
	if !auxiliary {
		return nil, 0, false
	}
	catalogRoutes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	routes := make([]distribution.Route, 0, pointReadRouteCandidateCapacity)
	if route, ok := s3BucketAuxiliaryOwnerRouteFromRange(start, end, catalogRoutes); ok {
		routes = append(routes, route)
	}
	normalizedKey := routeKey(key)
	for _, route := range catalogRoutes {
		if routeContainsKey(route, normalizedKey) {
			routes = append(routes, route)
		}
	}
	return appendDistinctRoutesByGroup(nil, routes), version, true
}

func (s *ShardStore) singlePointReadRouteWithVersion(key []byte) ([]distribution.Route, uint64) {
	primary, version, ok := s.engine.GetRouteWithVersion(key)
	if !ok {
		return nil, version
	}
	return []distribution.Route{primary}, version
}

func (s *ShardStore) primaryAndLegacyPointReadRoutesWithVersion(primaryKey []byte, legacyKey []byte) ([]distribution.Route, uint64) {
	resolved, version := s.engine.ResolveRoutesWithVersion(
		distribution.RouteQuery{Start: primaryKey, Exact: true},
		distribution.RouteQuery{Start: legacyKey, Exact: true},
	)
	if len(resolved[0]) == 0 {
		return nil, version
	}
	primary := resolved[0][0]
	routes := []distribution.Route{primary}
	if len(resolved[1]) == 0 || resolved[1][0].GroupID == primary.GroupID {
		return routes, version
	}
	return append(routes, resolved[1][0]), version
}

func isLinearizableRaftLeader(ctx context.Context, engine raftengine.LeaderView) bool {
	if !isLeaderEngine(engine) {
		return false
	}
	// Lease-aware fence: when the engine's quorum-ack lease is fresh,
	// leaseReadEngineCtx returns the current AppliedIndex without
	// issuing a new read-index request. Previously this path always
	// called LinearizableRead per GetAt, which funnelled every
	// in-script redis.call through the single raft dispatch worker
	// and starved heartbeats under sustained Lua load. The lease
	// guarantees no concurrent leader exists within LeaseDuration,
	// so the local applied index is still safe to serve; the slow
	// read-index is only paid on lease miss.
	_, err := leaseReadEngineCtx(ctx, engine)
	return err == nil
}

func (s *ShardStore) leaderReadPoint(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts, readRouteVersion uint64, needCommitTS bool) (store.VersionedValue, error) {
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return store.VersionedValue{}, err
	}
	if !isTxnInternalKey(key) {
		if err := s.maybeResolveTxnLock(ctx, g, key, ts); err != nil {
			return store.VersionedValue{}, err
		}
	}
	return s.localReadPoint(ctx, g, route, key, ts, readRouteVersion, needCommitTS)
}

func (s *ShardStore) localGetAt(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts uint64) ([]byte, error) {
	result, err := s.localReadPoint(ctx, g, route, key, ts, 0, false)
	return result.Value, err
}

func (s *ShardStore) localReadPoint(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts, readRouteVersion uint64, needCommitTS bool) (store.VersionedValue, error) {
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return store.VersionedValue{}, err
	}
	if routeHasStagedVisibility(route) {
		// This path merges a staged and live key using separate store reads.
		if needCommitTS {
			return store.VersionedValue{}, store.ErrNotSupported
		}
		value, err := s.getAtWithStagedVisibility(ctx, g, route, key, ts)
		return store.VersionedValue{Value: value}, err
	}
	if needCommitTS {
		if casCandidateRoute(route, true) {
			return readScopedVersion(ctx, g, route, key, ts)
		}
		return readVersionOnInitialRoute(ctx, g, route, key, ts)
	}
	if g.generationRoute(ctx, route) {
		return s.readGenerationPoint(ctx, g, route, key, ts, readRouteVersion)
	}
	value, err := g.Store.GetAt(ctx, key, ts)
	return store.VersionedValue{Value: value}, errors.WithStack(err)
}

func routeHasStagedVisibility(route distribution.Route) bool {
	return route.StagedVisibilityActive && route.MigrationJobID != 0
}

func routeSatisfiesTargetReadiness(route distribution.Route, ready store.TargetStagedReadinessState, catalogVersion uint64) bool {
	if !routeRangeIntersects(route.Start, route.End, ready.RouteStart, ready.RouteEnd) {
		return false
	}
	if route.MinWriteTSExclusive < ready.MinWriteTSExclusive {
		return false
	}
	if route.StagedVisibilityActive {
		return route.MigrationJobID == ready.MigrationJobID
	}
	if route.MigrationJobID != 0 {
		return false
	}
	return ready.ExpectedCutoverVersion == 0 || catalogVersion >= ready.ExpectedCutoverVersion
}

func (s *ShardStore) targetReadyRouteForRange(ctx context.Context, g *ShardGroup, route distribution.Route, start []byte, end []byte) (distribution.Route, error) {
	if bounds, ok := ctx.Value(generationScanBoundsKey{}).(generationScanBounds); ok && bounds.routeID == route.RouteID &&
		bounds.group == route.GroupID && g != nil && g.generationPolicyPresent(ctx) {
		return s.targetReadyRouteForRouteRange(ctx, g, route, bounds.start, bounds.end)
	}
	if _, legacyScan := legacyDeltaGenerationScan(start, end); legacyScan && g != nil && g.generationRoute(ctx, route) {
		return s.targetReadyRouteForRouteRange(ctx, g, route, route.Start, route.End)
	}
	routeStart, routeEnd := readinessRouteRangeForScan(start, end)
	return s.targetReadyRouteForRouteRange(ctx, g, route, routeStart, routeEnd)
}

func (s *ShardStore) verifyTargetReadinessForRange(ctx context.Context, g *ShardGroup, route distribution.Route, start []byte, end []byte) error {
	_, err := s.targetReadyRouteForRange(ctx, g, route, start, end)
	return err
}

func (s *ShardStore) targetReadyRouteForRouteRange(ctx context.Context, g *ShardGroup, route distribution.Route, routeStart []byte, routeEnd []byte) (distribution.Route, error) {
	routes, err := s.targetReadyRoutesForRouteRange(ctx, g, route, routeStart, routeEnd)
	if err != nil {
		return route, err
	}
	if len(routes) == 1 {
		return routes[0], nil
	}
	return route, nil
}

func (s *ShardStore) targetReadyRoutesForRouteRange(ctx context.Context, g *ShardGroup, route distribution.Route, routeStart []byte, routeEnd []byte) ([]distribution.Route, error) {
	if g == nil || g.Store == nil {
		return []distribution.Route{route}, nil
	}
	view, err := readMigrationServingState(ctx, g.Store)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := s.verifyMigrationServingReadFloor(ctx, view); err != nil {
		return nil, err
	}
	if err := s.verifyMigrationServingRange(view, route, routeStart, routeEnd); err != nil {
		return nil, err
	}
	states := view.Readiness
	if sourceReadFenceApplies(states, routeStart, routeEnd) {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	applicable := targetReadinessApplicableStates(states, route, routeStart, routeEnd)
	if len(applicable) == 0 {
		return []distribution.Route{route}, nil
	}

	proofRoutes, catalogVersion, ok := s.readinessProofRoutes(route, routeStart, routeEnd)
	if !ok {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	if !readinessProofSatisfiesStates(applicable, proofRoutes, route.GroupID, catalogVersion) {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	return proofRoutes, nil
}

func targetReadinessApplicableStates(
	states []store.TargetStagedReadinessState,
	route distribution.Route,
	routeStart []byte,
	routeEnd []byte,
) []store.TargetStagedReadinessState {
	applicable := make([]store.TargetStagedReadinessState, 0, len(states))
	for _, ready := range states {
		if ready.SourceWriteFence || ready.SourceReadFence || ready.TrackWrites {
			continue
		}
		if targetReadinessAppliesToRoute(route, routeStart, routeEnd, ready) {
			applicable = append(applicable, ready)
		}
	}
	return applicable
}

func sourceReadFenceApplies(states []store.TargetStagedReadinessState, routeStart []byte, routeEnd []byte) bool {
	for _, state := range states {
		if state.Armed && state.SourceReadFence && routeRangeIntersects(routeStart, routeEnd, state.RouteStart, state.RouteEnd) {
			return true
		}
	}
	return false
}

func readinessProofSatisfiesStates(
	states []store.TargetStagedReadinessState,
	routes []distribution.Route,
	groupID uint64,
	catalogVersion uint64,
) bool {
	for _, ready := range states {
		if !routesSatisfyTargetReadiness(routes, ready, groupID, catalogVersion) {
			return false
		}
	}
	return true
}

func (s *ShardStore) verifyTargetReadinessForRouteRange(ctx context.Context, g *ShardGroup, route distribution.Route, routeStart []byte, routeEnd []byte) error {
	_, err := s.targetReadyRouteForRouteRange(ctx, g, route, routeStart, routeEnd)
	return err
}

func (s *ShardStore) readinessProofRoutes(route distribution.Route, routeStart []byte, routeEnd []byte) ([]distribution.Route, uint64, bool) {
	if s == nil || s.engine == nil {
		return []distribution.Route{route}, 0, true
	}
	snap, ok := s.engine.Current()
	if !ok {
		return nil, 0, false
	}
	routes := snap.IntersectingRoutes(routeStart, routeEnd)
	proof := routes[:0]
	for _, candidate := range routes {
		if candidate.GroupID != route.GroupID {
			continue
		}
		if (route.Start != nil || route.End != nil || route.RouteID != 0) &&
			!routeRangeIntersects(candidate.Start, candidate.End, route.Start, route.End) {
			continue
		}
		proof = append(proof, candidate)
	}
	return proof, snap.Version(), len(proof) > 0
}

func targetReadinessAppliesToRoute(route distribution.Route, routeStart []byte, routeEnd []byte, ready store.TargetStagedReadinessState) bool {
	if !ready.Armed || !routeRangeIntersects(routeStart, routeEnd, ready.RouteStart, ready.RouteEnd) {
		return false
	}
	if route.RouteID != 0 && !routeRangeIntersects(route.Start, route.End, ready.RouteStart, ready.RouteEnd) {
		return false
	}
	return true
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

func verifyRouteWriteFloor(route distribution.Route, commitTS uint64) error {
	if route.MinWriteTSExclusive == 0 || commitTS == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteBelowFloor, "commit_ts %d <= floor %d", commitTS, route.MinWriteTSExclusive)
}

func routeRangeIntersects(aStart, aEnd, bStart, bEnd []byte) bool {
	if aEnd != nil && bytes.Compare(aEnd, bStart) <= 0 {
		return false
	}
	if bEnd != nil && bytes.Compare(bEnd, aStart) <= 0 {
		return false
	}
	return true
}

func (s *ShardStore) routeForExplicitGroupKey(groupID uint64, key []byte) (distribution.Route, uint64, error) {
	fallback := distribution.Route{GroupID: groupID}
	if s == nil || s.engine == nil {
		return fallback, 0, nil
	}
	partitionTxn, err := s.validatePartitionTxnGroup(key, groupID)
	if err != nil {
		return distribution.Route{}, 0, err
	}
	if route, ok := s.s3BucketAuxiliaryOwnerRouteForKey(key); ok {
		resolved, err := explicitGroupOwnerRoute(route, groupID, key, false)
		return resolved, 0, err
	}
	route, version, ok := s.engine.GetRouteWithVersion(routeKey(key))
	if !ok {
		return fallback, version, nil
	}
	resolved, err := explicitGroupOwnerRoute(route, groupID, key, partitionTxn || explicitGroupResolverOwnedKey(key))
	return resolved, version, err
}

func explicitGroupOwnerRoute(route distribution.Route, groupID uint64, key []byte, resolverOwned bool) (distribution.Route, error) {
	if route.GroupID == groupID {
		return route, nil
	}
	if routeHasStagedVisibility(route) {
		return distribution.Route{}, errors.Wrapf(ErrExplicitGroupStagedVisibilityUnresolved, "group_id=%d key=%q", groupID, key)
	}
	if !resolverOwned {
		return distribution.Route{}, errors.Wrapf(ErrExplicitGroupRouteOwnerMismatch,
			"group_id=%d catalog_group_id=%d key=%q", groupID, route.GroupID, key)
	}
	return distribution.Route{GroupID: groupID}, nil
}

// explicitGroupResolverOwnedKey reports whether key belongs to a keyspace whose
// owning group is chosen by a resolver rather than by the byte-range catalog --
// SQS HT-FIFO's (queue, partition) resolver being the one such keyspace today.
// Only those keys may be served from a group the catalog does not name.
//
// Everything else must fail closed on a mismatch. Once a migration's promotion
// clears StagedVisibilityActive, the source's former range belongs to the
// target, and a coordinator that has not yet applied that catalog version keeps
// forwarding the source group. Falling back to the requested group then serves
// the source's own MVCC -- the value from before the cutover -- for as long as
// source cleanup takes. The staged-visibility rejection above stops covering
// that window the moment the flag is cleared, which is exactly when the
// pre-cutover data is still sitting there.
// fsChunkAllPrefix is the raw filesystem chunk keyspace prefix, hoisted so the
// explicit-group gate does not allocate it per read.
var fsChunkAllPrefix = fskeys.ChunkAllPrefix()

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

func (s *ShardStore) getAtWithStagedVisibility(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts uint64) ([]byte, error) {
	if err := ensureReadTSRetained(g.Store, ts); err != nil {
		return nil, err
	}
	// Staged first, then live. The two probes are separate store reads, so a
	// promotion batch can land between them, and the order decides whether that
	// is observable. Promotion only ever moves a row staged -> live: the live
	// set only gains keys, the staged set only loses them. Reading the shrinking
	// side first and the growing side second means a key present in either at
	// any instant during the pair is seen by at least one probe.
	//
	// The reverse order has two holes. A staged-only key read live-then-staged
	// misses both sides and returns not-found for a key that existed
	// throughout; and a key whose staged version is newer than its live one can
	// return the stale live value when promotion removes the alias in between.
	stagedKey := distribution.MigrationStagedDataKey(route.MigrationJobID, key)
	staged, stagedOK, err := latestMVCCVersionAt(ctx, g.Store, stagedKey, ts)
	if err != nil {
		return nil, err
	}
	live, liveOK, err := latestMVCCVersionAt(ctx, g.Store, key, ts)
	if err != nil {
		return nil, err
	}
	if stagedOK {
		staged.Key = bytes.Clone(key)
	}
	winner, ok := newerMigrationVersion(live, liveOK, staged, stagedOK)
	visible := ok && migrationVersionVisible(winner, ts)
	if err := verifyStagedTxnDecisionHistory(ctx, g.Store, key, ts, visible); err != nil {
		return nil, err
	}
	if !visible {
		return nil, store.ErrKeyNotFound
	}
	return bytes.Clone(winner.Value), nil
}

func verifyStagedTxnDecisionHistory(ctx context.Context, st store.MVCCStore, key []byte, ts uint64, visible bool) error {
	if visible && ts != ^uint64(0) {
		return nil
	}
	if retention, ok := st.(store.TxnDecisionHistoryReader); ok {
		return errors.WithStack(retention.CheckTxnDecisionHistory(ctx, key))
	}
	return nil
}

// exactKeyScanEnd returns the exclusive upper bound that selects only key.
//
// prefixScanEnd(key) selects every key that has key as a prefix, which turns an
// exact-key probe into a prefix scan: probing an absent "a" walks "ab", "az" and
// all of their versions before concluding "a" is not there. A byte-string has no
// value strictly between key and key+0x00, so this bound covers key alone.
func exactKeyScanEnd(key []byte) []byte {
	// The immediate successor of key in byte-string order.
	const successorByte = byte(0)
	out := make([]byte, 0, len(key)+1)
	out = append(out, key...)
	return append(out, successorByte)
}

func latestMVCCVersionAt(ctx context.Context, st versionExporter, key []byte, ts uint64) (store.MVCCVersion, bool, error) {
	opts := store.ExportVersionsOptions{
		StartKey:             key,
		EndKey:               exactKeyScanEnd(key),
		MaxCommitTSInclusive: ts,
		ReadTS:               ts,
		MaxVersions:          1,
		MaxScannedBytes:      0,
		MinCommitTSExclusive: 0,
		MaxBytes:             0,
		KeyFamily:            0,
		AcceptKey: func(rawKey []byte) bool {
			return bytes.Equal(rawKey, key)
		},
	}
	for {
		result, err := st.ExportVersions(ctx, opts)
		if err != nil {
			return store.MVCCVersion{}, false, errors.WithStack(err)
		}
		for _, version := range result.Versions {
			if bytes.Equal(version.Key, key) {
				return version, true, nil
			}
		}
		if result.Done || len(result.NextCursor) == 0 {
			return store.MVCCVersion{}, false, nil
		}
		opts.Cursor = result.NextCursor
	}
}

func newerMigrationVersion(a store.MVCCVersion, aOK bool, b store.MVCCVersion, bOK bool) (store.MVCCVersion, bool) {
	switch {
	case !aOK:
		return b, bOK
	case !bOK:
		return a, true
	case b.CommitTS >= a.CommitTS:
		return b, true
	default:
		return a, true
	}
}

func migrationVersionVisible(version store.MVCCVersion, ts uint64) bool {
	return !version.Tombstone && (version.ExpireAt == 0 || version.ExpireAt > ts)
}

func ensureReadTSRetained(st store.MVCCStore, ts uint64) error {
	retention, ok := st.(store.RetentionController)
	if !ok {
		return nil
	}
	minRetainedTS := retention.MinRetainedTS()
	if minRetainedTS != 0 && ts != 0 && ts != ^uint64(0) && ts < minRetainedTS {
		return errors.WithStack(store.ErrReadTSCompacted)
	}
	return nil
}

func (s *ShardStore) ExistsAt(ctx context.Context, key []byte, ts uint64) (bool, error) {
	v, err := s.GetAt(ctx, key, ts)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	return v != nil, nil
}

// CommittedVersionAt routes the exact-timestamp existence probe to the
// owning group's local store, gated on the same lease-aware leader check
// GetAt uses, so a deposed node that has not yet applied a freshly-
// committed entry does not silently return false to a client read. The
// FSM apply path is NOT affected — it holds the per-shard store directly
// (not ShardStore) and runs the probe on the deterministic local replica
// it is writing to. The option-2 reuse path (RedisServer.resolveReuseLength)
// goes through this wrapper, so during leader churn the probe must answer
// authoritatively or defer to a leader-routed re-read.
//
// There is no RawCommittedVersionAt RPC to proxy to; when we are not the
// linearizable leader for the group we return (false, nil) and let the
// caller fall back to derived reads (resolveListMeta uses ScanAt/GetAt,
// which ARE leader-fenced / proxied per group). The fallback returns the
// leader's current Len — a valid serialization — at the cost of the
// pending.length fast-path during churn. Mirrors LeaderRoutedStore's fix
// for codex P1 #796.
func (s *ShardStore) CommittedVersionAt(ctx context.Context, key []byte, commitTS uint64) (bool, error) {
	return s.CommittedVersionAtWithReadFence(ctx, key, commitTS, 0)
}

func (s *ShardStore) TxnAttemptCommitted(ctx context.Context, id []byte, commitTS uint64, primary []byte) (bool, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return false, err
	}
	_, group, ok := s.routeAndGroupForKey(primary)
	if !ok || group == nil || group.Store == nil {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	engine := engineForGroup(group)
	if engine != nil && !isLinearizableRaftLeader(ctx, engine) && !tryEngineLinearizableFence(ctx, engine) {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return txnAttemptReceiptAt(ctx, group.Store, id, commitTS, primary)
}

func (s *ShardStore) TxnAttemptCommittedLatest(ctx context.Context, id []byte, primary []byte) (bool, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return false, err
	}
	_, group, ok := s.routeAndGroupForKey(primary)
	if !ok || group == nil || group.Store == nil {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	engine := engineForGroup(group)
	if engine != nil && !isLinearizableRaftLeader(ctx, engine) && !tryEngineLinearizableFence(ctx, engine) {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return txnAttemptReceiptLatest(ctx, group.Store, id, primary)
}

// CommittedVersionAtAuthoritative asks the current leader for the exact
// version when a local linearizable probe is unavailable. Older leaders that
// lack the proof field leave the outcome unknown rather than answering false.
func (s *ShardStore) CommittedVersionAtAuthoritative(ctx context.Context, key []byte, commitTS uint64) (bool, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return false, err
	}
	_, group, version, ok := s.routeAndGroupForKeyWithVersion(key)
	if !ok || group == nil || group.Store == nil {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	engine := engineForGroup(group)
	if engine == nil || isLinearizableRaftLeader(ctx, engine) || tryEngineLinearizableFence(ctx, engine) {
		return s.CommittedVersionAtWithReadFence(ctx, key, commitTS, version)
	}
	return s.proxyCommittedVersionAt(ctx, group, key, 0, commitTS, version)
}

// CommittedVersionAtGroupAuthoritative verifies a stable receipt row in the
// participant that applied its effect, even when catalog routing for the
// receipt key points elsewhere.
func (s *ShardStore) CommittedVersionAtGroupAuthoritative(ctx context.Context, key []byte, groupID, commitTS uint64) (bool, error) {
	if groupID == 0 {
		return s.CommittedVersionAtAuthoritative(ctx, key, commitTS)
	}
	g, ok := s.groupForID(groupID)
	if !ok || g == nil || g.Store == nil {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	engine := engineForGroup(g)
	if engine == nil || isLinearizableRaftLeader(ctx, engine) || tryEngineLinearizableFence(ctx, engine) {
		exists, err := g.Store.CommittedVersionAt(ctx, key, commitTS)
		return exists, errors.Wrap(err, "verify local participant receipt")
	}
	return s.proxyCommittedVersionAt(ctx, g, key, groupID, commitTS, 0)
}

func (s *ShardStore) CommittedVersionAtGroupWithReadFence(ctx context.Context, key []byte, groupID, commitTS, readRouteVersion uint64) (bool, error) {
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return false, err
	}
	g, ok := s.groupForID(groupID)
	if !ok || g == nil || g.Store == nil {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	if engine := engineForGroup(g); engine != nil && !isLinearizableRaftLeader(ctx, engine) {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	exists, err := g.Store.CommittedVersionAt(ctx, key, commitTS)
	return exists, errors.Wrap(err, "verify group participant receipt")
}

func (s *ShardStore) proxyCommittedVersionAt(ctx context.Context, group *ShardGroup, key []byte, groupID, commitTS, routeVersion uint64) (bool, error) {
	addr := leaderAddrFromEngine(engineForGroup(group))
	if addr == "" {
		return false, errors.WithStack(ErrLeaderNotFound)
	}
	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return false, errors.Wrap(err, "connect to exact-version leader")
	}
	rpcCtx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	resp, err := pb.NewRawKVClient(conn).RawLatestCommitTS(rpcCtx, &pb.RawLatestCommitTSRequest{
		Key: key, GroupId: groupID, ReadRouteVersion: routeVersion, ExactVersionAtTs: commitTS,
	})
	if err != nil {
		return false, errors.Wrap(err, "probe exact committed version")
	}
	if resp == nil || !resp.GetExactVersionSupported() {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return resp.GetExactVersionExists(), nil
}

func (s *ShardStore) CommittedVersionAtWithReadFence(ctx context.Context, key []byte, commitTS, readRouteVersion uint64) (bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return false, err
	}
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g.Store == nil {
		return false, nil
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return false, err
	}
	// engineForGroup may be nil in test fixtures that wire ShardStore
	// without raft; preserve the existing local-only fallback there.
	engine := engineForGroup(g)
	if engine == nil {
		return g.committedVersionAtForRoute(ctx, route, key, commitTS)
	}
	if !isLinearizableRaftLeader(ctx, engine) && !tryEngineLinearizableFence(ctx, engine) {
		// A failed second fence cannot prove the version is absent. In
		// particular, authoritative retry checks must never rebuild on it.
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return false, err
	}
	return g.committedVersionAtForRoute(ctx, route, key, commitTS)
}

func (g *ShardGroup) committedVersionAtForRoute(ctx context.Context, route distribution.Route, key []byte, commitTS uint64) (bool, error) {
	if g.generationRoute(ctx, route) {
		stamp, exists, err := g.generationCommit(ctx, route, key, commitTS)
		return exists && stamp == commitTS, err
	}
	st := g.Store
	if routeHasStagedVisibility(route) {
		// Promotion atomically moves staged versions to live keys. Probe the
		// shrinking staged side first so a move between reads cannot hide a
		// committed version from both probes.
		stagedKey := distribution.MigrationStagedDataKey(route.MigrationJobID, key)
		exists, err := st.CommittedVersionAt(ctx, stagedKey, commitTS)
		if err != nil {
			return false, errors.WithStack(err)
		}
		if exists {
			return true, nil
		}
	}
	exists, err := st.CommittedVersionAt(ctx, key, commitTS)
	if err != nil {
		return false, errors.WithStack(err)
	}
	return exists, nil
}

// tryEngineLinearizableFence submits a Raft ReadIndex via the per-group
// engine and reports whether it succeeded. After a successful ReadIndex
// the local applied index is caught up to the current leader's commit
// point, so a subsequent local read sees every committed version. The
// error from the underlying call is intentionally not surfaced — callers
// that need the authoritative answer treat a failed fence as "couldn't
// verify, fall back to the leader-routed slow path." Structured to avoid
// the nilerr false positive at the call site.
func tryEngineLinearizableFence(ctx context.Context, engine raftengine.LeaderView) bool {
	if engine == nil {
		return false
	}
	_, err := engine.LinearizableRead(ctx)
	return err == nil
}

// ScanAt scans keys across shards at the given timestamp. When the caller has
// already fenced every group to applied_index >= f(ts), as BeginBackup does,
// the result is consistent across groups. Without that fence, ranges spanning
// multiple shards are best-effort because each shard may have a different Raft
// apply position.
func (s *ShardStore) ScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.scanAtWithReadFence(ctx, start, end, limit, ts, 0, 0, nil, nil)
}

func (s *ShardStore) ScanAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, reverse bool, groupID uint64, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if reverse {
		if groupID != 0 {
			return s.scanExplicitGroupAtWithReadFence(ctx, groupID, start, end, limit, ts, true, readRouteVersion, routeStart, routeEnd)
		}
		return s.reverseScanAtWithReadFence(ctx, start, end, limit, ts, readRouteVersion, routeStart, routeEnd)
	}
	return s.scanAtWithReadFence(ctx, start, end, limit, ts, groupID, readRouteVersion, routeStart, routeEnd)
}

func (s *ShardStore) ReverseScanKeyRowsAtWithReadFence(ctx context.Context, start, end []byte, limit int, ts uint64, opts ReverseKeyScanOptions) ([]*store.KVPair, error) {
	// Legacy list delta and base metadata can share an encoding prefix.
	// Route selection needs the value even when the caller wants keys only.
	legacyPrefix := []byte(store.LegacyListMetaDeltaPrefix)
	if !scanBoundsOverlap(start, end, legacyPrefix, store.PrefixScanEnd(legacyPrefix)) {
		ctx = withReverseKeyRows(ctx)
	}
	rows, err := s.ScanAtWithReadFence(ctx, start, end, limit, ts, true, opts.GroupID, opts.ReadRouteVersion, opts.RouteStart, opts.RouteEnd)
	for _, row := range rows {
		if row != nil {
			row.Value = nil
		}
	}
	return rows, err
}

func (s *ShardStore) scanAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, groupID uint64, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}

	if groupID != 0 {
		return s.scanExplicitGroupAtWithReadFence(ctx, groupID, start, end, limit, ts, false, readRouteVersion, routeStart, routeEnd)
	}

	routes, clampToRoutes, routeVersion := s.routesForFencedScanWithVersion(start, end, routeStart, routeEnd)
	readRouteVersion = max(readRouteVersion, routeVersion)
	out, err := s.scanRoutesAtWithReadFence(ctx, routes, start, end, limit, ts, clampToRoutes, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	out = dedupeSortedScanResults(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *ShardStore) ScanKeysAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([][]byte, error) {
	return s.ScanKeysAtWithReadFence(ctx, start, end, limit, ts, 0, 0)
}

func (s *ShardStore) ScanKeysAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, groupID uint64, readRouteVersion uint64) ([][]byte, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if limit <= 0 {
		return [][]byte{}, nil
	}
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if redisWideColumnCanonicalizableScan(start) {
		kvs, err := s.ScanAtWithReadFence(ctx, start, end, limit, ts, false, groupID, readRouteVersion, nil, nil)
		if err != nil {
			return nil, err
		}
		return keysFromKVs(kvs), nil
	}
	if groupID != 0 {
		return s.scanExplicitGroupKeysAtWithReadFence(ctx, groupID, start, end, limit, ts, readRouteVersion, nil, nil)
	}

	routes, clampToRoutes, routeVersion := s.routesForScanWithVersion(start, end)
	readRouteVersion = max(readRouteVersion, routeVersion)
	out, err := s.scanKeyRoutesAtWithReadFence(ctx, routes, start, end, limit, ts, clampToRoutes, readRouteVersion)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ScanKeysPageAt advances through physical keys without changing the routes
// selected by the original range. A cursor inside a Redis namespace does not
// imply that the remainder of a whole-keyspace scan belongs to one shard.
func (s *ShardStore) ScanKeysPageAt(ctx context.Context, start, cursor, end []byte, limit int, ts uint64) ([][]byte, error) {
	if bytes.Equal(start, cursor) {
		return s.ScanKeysAt(ctx, start, end, limit, ts)
	}
	if limit <= 0 {
		return [][]byte{}, nil
	}
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return nil, err
	}
	routes, clamp, version := s.routesForScanWithVersion(start, end)
	if redisWideColumnCanonicalizableScan(start) {
		// Preserve the legacy wide-column reconciliation used by ScanKeysAt.
		rows, err := s.scanRoutesAtWithReadFence(ctx, routes, cursor, end, limit, ts, clamp, version, nil, nil)
		if err != nil {
			return nil, err
		}
		return mergeAndTrimScanKeys(nil, keysFromKVs(rows), limit), nil
	}
	return s.scanKeyRoutesAtWithReadFence(ctx, routes, cursor, end, limit, ts, clamp, version)
}

func (s *ShardStore) canonicalizeRedisWideColumnScanResults(ctx context.Context, kvs []*store.KVPair, start []byte, ts uint64, readRouteVersion uint64) ([]*store.KVPair, error) {
	if len(kvs) == 0 || !redisWideColumnCanonicalizableScan(start) {
		return kvs, nil
	}
	out := make([]*store.KVPair, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil || redisWideColumnLegacyPointRouteKey(kvp.Key) == nil {
			out = append(out, kvp)
			continue
		}
		value, err := s.GetAtWithReadFence(ctx, kvp.Key, ts, 0, readRouteVersion)
		if err != nil {
			if errors.Is(err, store.ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		if reverseKeyRowsOnly(ctx) {
			value = nil
		}
		out = append(out, &store.KVPair{Key: bytes.Clone(kvp.Key), Value: value})
	}
	return out, nil
}

func (s *ShardStore) canonicalizeRedisWideColumnScanKeys(ctx context.Context, keys [][]byte, start []byte, ts uint64, readRouteVersion uint64) ([][]byte, error) {
	if len(keys) == 0 || !redisWideColumnCanonicalizableScan(start) {
		return keys, nil
	}
	out := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if key == nil || redisWideColumnLegacyPointRouteKey(key) == nil {
			out = append(out, key)
			continue
		}
		if _, err := s.GetAtWithReadFence(ctx, key, ts, 0, readRouteVersion); err != nil {
			if errors.Is(err, store.ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		out = append(out, bytes.Clone(key))
	}
	return out, nil
}

func (s *ShardStore) ScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return nil, false, err
	}
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*store.KVPair{}, false, nil
	}
	routes, clampToRoutes := s.routesForForwardScan(start, end)
	if routesContainStagedVisibility(routes) {
		kvs, err := s.ScanAt(ctx, start, end, visibleLimit, ts)
		return kvs, false, err
	}
	if len(routes) != 1 || clampToRoutes {
		kvs, err := s.ScanAt(ctx, start, end, visibleLimit, ts)
		return kvs, false, err
	}
	return s.scanRouteAtDirectionPhysicalLimit(ctx, routes[0], start, end, visibleLimit, physicalLimit, ts, false)
}

// ScanGroupAt scans a range on the explicitly selected Raft group.
// It is for keyspaces whose owner is resolved outside the byte-range
// engine (for example SQS HT-FIFO's (queue, partition) resolver).
// Normal callers should use ScanAt so range scans keep following the
// distribution engine's route table.
func (s *ShardStore) ScanGroupAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.scanExplicitGroupAtWithReadFence(ctx, groupID, start, end, limit, ts, false, 0, nil, nil)
}

// ScanGroupOwnedAt reads one physical page of up to limit rows of [start, end)
// from groupID's own store. It returns, in key order, the rows of that page the
// group serves, and the last key the page read when the page was full (nil once
// the range is exhausted); the caller resumes just after that key. ScanGroupAt
// first resolves the requested range through the route catalog, and a bare
// internal prefix such as "!redis|str|" resolves to the first route only, so it
// refuses every other group. Maintenance that walks a whole prefix one group at
// a time uses this instead, at a cost of one page per call however few of its
// rows are kept.
//
// A group serves the keys whose route it owns, plus Redis hash, set, zset and
// stream rows still stored at the route of their raw key while the logical owner
// holds no version of the key: point reads fall back to such a row exactly then,
// so it is the value a reader sees. Only the owner's leader can tell, so on any
// other node those rows are left out. Every served row is thus the value a point
// read returns, and the page skips the point-read pass other scans give
// wide-column rows. Rows of ranges the group no longer owns
// are skipped. Keys of a route under staged visibility are skipped too: the page
// reads live rows only, and an older live copy must not be acted on while a
// newer staged copy waits for promotion. It is meant for the group's own leader:
// on any other node the read is forwarded, and the leader serves it as
// ScanGroupAt, which may refuse such a range.
func (s *ShardStore) ScanGroupOwnedAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, []byte, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return nil, nil, err
	}
	if limit <= 0 {
		return []*store.KVPair{}, nil, nil
	}
	g, ok := s.groupForID(groupID)
	if !ok || g == nil || g.Store == nil {
		return []*store.KVPair{}, nil, nil
	}
	page, err := s.scanRouteAtForwardStoredPage(ctx, distribution.Route{GroupID: groupID}, g, start, end, limit, ts, true, 0, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	var resume []byte
	if page.full {
		resume = page.advanceKey
	}
	out, err := s.rowsGroupServesAt(ctx, groupID, page.kvs, ts)
	if err != nil {
		return nil, nil, err
	}
	return out, resume, nil
}

func (s *ShardStore) rowsGroupServesAt(ctx context.Context, groupID uint64, kvs []*store.KVPair, ts uint64) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		serves, err := s.groupServesKeyAt(ctx, groupID, kvp.Key, ts)
		if err != nil {
			return nil, err
		}
		if serves {
			out = append(out, kvp)
		}
	}
	return out, nil
}

// groupServesKeyAt reports whether groupID serves key at ts: it owns the key's
// route, or key is stored at its legacy raw-key route in groupID and the
// logical owner holds no version of key at ts. Then the group's own row is the
// value a point read returns.
func (s *ShardStore) groupServesKeyAt(ctx context.Context, groupID uint64, key []byte, ts uint64) (bool, error) {
	route, _, ok := s.routeAndGroupForKey(key)
	if !ok || routeHasStagedVisibility(route) {
		return false, nil
	}
	if route.GroupID == groupID {
		return true, nil
	}
	if !s.legacyRouteInGroup(groupID, key) {
		return false, nil
	}
	return s.ownerHoldsNoVersionAt(ctx, route, key, ts)
}

// legacyRouteInGroup reports whether key's raw-key route, which point reads
// fall back to, belongs to groupID and is not under staged visibility.
func (s *ShardStore) legacyRouteInGroup(groupID uint64, key []byte) bool {
	legacyKey := legacyPointRouteKey(key)
	if legacyKey == nil {
		return false
	}
	legacy, ok := s.engine.GetRoute(legacyKey)
	return ok && legacy.GroupID == groupID && !routeHasStagedVisibility(legacy)
}

// ownerHoldsNoVersionAt reports whether owner, the route of key's logical
// owner, holds no version of key at ts. Only the owner's leader on this node
// can answer; anywhere else it reports false.
func (s *ShardStore) ownerHoldsNoVersionAt(ctx context.Context, owner distribution.Route, key []byte, ts uint64) (bool, error) {
	if g, ok := s.groupForID(owner.GroupID); !ok || g == nil || g.Store == nil {
		return false, nil
	}
	exists, answered, err := s.routeHasVersionAtOrBefore(ctx, owner, key, ts)
	if err != nil {
		return false, err
	}
	return answered && !exists, nil
}

func (s *ShardStore) scanExplicitGroupAtWithReadFence(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64, reverse bool, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}
	if !routeScanBoundsPresent(routeStart, routeEnd) {
		if rows, handled, err := s.scanExplicitPromotedRoutes(ctx, groupID, start, end, limit, ts, reverse, readRouteVersion); handled {
			return rows, err
		}
	}
	routes, clampToRoutes, err := s.routesForExplicitGroupScanWithRouteBounds(groupID, start, end, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	if s.usePromotedRouteScan(ctx, routes, start, end, unclampedScanWithoutRouteBounds(clampToRoutes, routeStart, routeEnd)) {
		return s.scanPromotedNamespace(ctx, routes, start, end, limit, ts, reverse, readRouteVersion)
	}
	readinessStart, readinessEnd := s.explicitScanReadinessBounds(ctx, groupID, start, end, routeStart, routeEnd)
	if err := s.verifyExplicitGroupRoutesForRange(ctx, groupID, routes, readinessStart, readinessEnd); err != nil {
		return nil, err
	}
	routeFilterPresent := routeScanBoundsPresent(routeStart, routeEnd)
	dedupeByKey := s3BucketAuxiliaryScanBounds(start, end)
	if !clampToRoutes && !routeFilterPresent {
		routes, dedupeByKey = prepareUnclampedRawScanRoutes(routes, dedupeByKey, isLegacyListDeltaScan(start))
	}
	ownerFilterRoutes := s.s3BucketAuxiliaryOwnerFilterRoutes(start, end, routes, dedupeByKey)
	return s.scanExplicitGroupRoutesAtWithReadFence(ctx, routes, ownerFilterRoutes, start, end, limit, ts, reverse, readRouteVersion, routeStart, routeEnd, clampToRoutes, dedupeByKey)
}

func (s *ShardStore) s3BucketAuxiliaryOwnerFilterRoutes(start []byte, end []byte, routes []distribution.Route, dedupeByKey bool) []distribution.Route {
	if !dedupeByKey {
		return routes
	}
	if candidates, _, ok := s.routesForS3BucketAuxiliaryScan(start, end); ok && len(candidates) > 0 {
		return candidates
	}
	return routes
}

func (s *ShardStore) scanExplicitGroupRoutesAtWithReadFence(ctx context.Context, routes []distribution.Route, ownerFilterRoutes []distribution.Route, start []byte, end []byte, limit int, ts uint64, reverse bool, readRouteVersion uint64, routeStart []byte, routeEnd []byte, clampToRoutes bool, dedupeByKey bool) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0)
	for i := 0; i < len(routes); i++ {
		route := routes[i]
		if reverse && clampToRoutes {
			route = routes[len(routes)-1-i]
		}
		scanStart := start
		scanEnd := end
		if clampToRoutes {
			scanStart = clampScanStart(start, route.Start)
			scanEnd = clampScanEnd(end, route.End)
		}
		kvs, err := s.scanRouteAtDirectionWithS3AuxiliaryOwnerFilter(ctx, ownerFilterRoutes, route, scanStart, scanEnd, limit, ts, reverse, true, readRouteVersion, routeStart, routeEnd, dedupeByKey)
		if err != nil {
			return nil, err
		}
		if clampToRoutes {
			out = append(out, kvs...)
			if len(out) >= limit {
				clear(out[limit:])
				return out[:limit], nil
			}
			continue
		}
		out = mergeAndTrimScanResultsWithOptions(out, kvs, limit, reverse, dedupeByKey)
	}
	return out, nil
}

// ReverseScanGroupAt reverse-scans a range on the explicitly selected Raft group.
func (s *ShardStore) ReverseScanGroupAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.scanExplicitGroupAtWithReadFence(ctx, groupID, start, end, limit, ts, true, 0, nil, nil)
}

// ScanGroupKeysAt scans keys on the explicitly selected Raft group without
// materializing values over proxy links.
func (s *ShardStore) ScanGroupKeysAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([][]byte, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return [][]byte{}, nil
	}
	if rows, handled, err := s.scanExplicitPromotedRoutes(ctx, groupID, start, end, limit, ts, false, 0); handled {
		return keysFromKVs(rows), err
	}
	return s.scanKeyRouteAt(ctx, distribution.Route{GroupID: groupID}, start, end, limit, ts)
}

func (s *ShardStore) ReverseScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.reverseScanAtWithReadFence(ctx, start, end, limit, ts, 0, nil, nil)
}

func (s *ShardStore) reverseScanAtWithReadFence(ctx context.Context, start []byte, end []byte, limit int, ts uint64, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}

	routes, clampToRoutes, routeVersion := s.routesForFencedScanWithVersion(start, end, routeStart, routeEnd)
	readRouteVersion = max(readRouteVersion, routeVersion)
	out, err := s.reverseScanRoutesAtWithReadFence(ctx, routes, start, end, limit, ts, clampToRoutes, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *ShardStore) ReverseScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error) {
	if err := s.awaitReadRouteVersion(ctx, 0); err != nil {
		return nil, false, err
	}
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*store.KVPair{}, false, nil
	}
	routes, clampToRoutes := s.routesForReverseScan(start, end)
	if routesContainStagedVisibility(routes) {
		kvs, err := s.ReverseScanAt(ctx, start, end, visibleLimit, ts)
		return kvs, false, err
	}
	if len(routes) != 1 || clampToRoutes {
		kvs, err := s.ReverseScanAt(ctx, start, end, visibleLimit, ts)
		return kvs, false, err
	}
	return s.scanRouteAtDirectionPhysicalLimit(ctx, routes[0], start, end, visibleLimit, physicalLimit, ts, true)
}

func (s *ShardStore) routesForForwardScan(start []byte, end []byte) ([]distribution.Route, bool) {
	return s.routesForScan(start, end)
}

func (s *ShardStore) routesForReverseScan(start []byte, end []byte) ([]distribution.Route, bool) {
	return s.routesForScan(start, end)
}

// ReadFenceTarget names one Raft group a read fence must cover, together with
// a representative key inside it.
//
// GroupID is carried explicitly rather than left to be re-derived from Key,
// because that derivation is lossy. Redis wide-column rows can be reachable
// through two routes: the logical owner of the decoded user key, and a legacy
// route still holding rows under the raw !hs|fld| prefix. Their representative
// keys both normalize through routeKey to the same user key, so a consumer that
// re-resolves by bytes collapses the two groups into one and silently leaves the
// legacy group unfenced. A zero GroupID means "resolve from Key" and is what
// plain per-command keys use.
type ReadFenceTarget struct {
	GroupID uint64
	Key     []byte
}

// ReadFenceGroupKeysForRange returns one representative routing key for each
// Raft group that ScanAt can visit for [start, end).
//
// Prefer ReadFenceTargetsForRange: this form drops the group identity and is
// kept for callers that only need the key bytes.
func (s *ShardStore) ReadFenceGroupKeysForRange(start []byte, end []byte) [][]byte {
	targets := s.ReadFenceTargetsForRange(start, end)
	keys := make([][]byte, 0, len(targets))
	for _, target := range targets {
		keys = append(keys, target.Key)
	}
	return keys
}

// ReadFenceTargetsForRange returns one target per Raft group that ScanAt can
// visit for [start, end). It uses the same route expansion as ScanAt, so callers
// that take a snapshot outside ShardStore can fence every intersecting group
// before reading.
func (s *ShardStore) ReadFenceTargetsForRange(start []byte, end []byte) []ReadFenceTarget {
	if s == nil || s.engine == nil {
		return nil
	}
	routes, clampToRoutes := s.routesForForwardScan(start, end)
	targets := make([]ReadFenceTarget, 0, len(routes))
	seenGroups := make(map[uint64]struct{}, len(routes))
	for _, route := range routes {
		if route.GroupID != 0 {
			if _, seen := seenGroups[route.GroupID]; seen {
				continue
			}
			seenGroups[route.GroupID] = struct{}{}
		}
		targets = append(targets, ReadFenceTarget{
			GroupID: route.GroupID,
			Key:     scanReadFenceRouteKey(route, start, clampToRoutes),
		})
	}
	return targets
}

// ReadFenceRouteVersion returns the route catalog version paired with
// ReadFenceGroupKeysForRange so callers can discard reads whose route set
// changed before the scan completed.
func (s *ShardStore) ReadFenceRouteVersion() uint64 {
	if s == nil || s.engine == nil {
		return 0
	}
	return s.engine.Version()
}

func scanReadFenceRouteKey(route distribution.Route, start []byte, clampToRoutes bool) []byte {
	if clampToRoutes {
		return bytes.Clone(clampScanStart(start, route.Start))
	}
	if listRouteKey(start) != nil {
		return bytes.Clone(start)
	}
	if len(route.Start) > 0 {
		return bytes.Clone(route.Start)
	}
	return bytes.Clone(start)
}

func (s *ShardStore) AllowExactScanFallbackAfterPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, _ uint64, _ bool) bool {
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return false
	}
	g := s.exactFallbackPhysicalLimitGroup(start, end)
	if g == nil {
		return false
	}
	if _, ok := g.Store.(physicalLimitedStore); !ok {
		return false
	}
	engine := engineForGroup(g)
	return engine == nil || isLinearizableRaftLeader(ctx, engine)
}

func (s *ShardStore) exactFallbackPhysicalLimitGroup(start []byte, end []byte) *ShardGroup {
	if s == nil || s.engine == nil {
		return nil
	}
	routes, clampToRoutes := s.routesForScan(start, end)
	if len(routes) != 1 || clampToRoutes {
		return nil
	}
	g, ok := s.groupForID(routes[0].GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil
	}
	return g
}

func (s *ShardStore) routesForScan(start []byte, end []byte) ([]distribution.Route, bool) {
	routes, clampToRoutes, _ := s.routesForScanWithVersion(start, end)
	return routes, clampToRoutes
}

func (s *ShardStore) promotedBroadScanRoutes(start, end []byte) ([]distribution.Route, uint64) {
	if !generationScanNeedsAllRoutes(start, end) {
		return nil, 0
	}
	routes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	if !s.hasPromotedScanRoute(context.Background(), routes) {
		return nil, 0
	}
	return routes, version
}

func (s *ShardStore) routesForScanWithVersion(start []byte, end []byte) ([]distribution.Route, bool, uint64) {
	if routes, version := s.promotedBroadScanRoutes(start, end); routes != nil {
		return routes, false, version
	}
	if routeStart, routeEnd, ok := s3keys.ManifestScanRouteBounds(start, end); ok {
		routes, version := s.engine.GetIntersectingRoutesWithVersion(routeStart, routeEnd)
		return routes, false, version
	}
	if routeStart, routeEnd, ok := s3keys.MigrationIntentScanRouteBounds(start, end); ok {
		routes, version := s.engine.GetIntersectingRoutesWithVersion(routeStart, routeEnd)
		return routes, false, version
	}
	if routes, version, ok := s.routesForFilesystemUsageScanWithVersion(start, end); ok {
		return routes, false, version
	}
	if routes, version, ok := s.routesForS3BucketAuxiliaryScan(start, end); ok {
		return routes, false, version
	}
	if routes, version, ok := s.routesForRedisWideColumnScanWithVersion(start, end); ok {
		return routes, false, version
	}
	if routes, version, ok := s.routesForFilesystemChunkScanWithVersion(start, end); ok {
		return routes, false, version
	}
	if selected, ok := s.routesForInternalScanWithVersion(start, end); ok {
		return selected.routes, false, selected.version
	}
	routes, version := s.engine.GetIntersectingRoutesWithVersion(start, end)
	// If the scan can include internal list keys (which use a fixed prefix),
	// avoid clamping to shard range bounds because those keys may be ordered
	// before the shard range start in raw keyspace.
	if len(start) == 0 {
		return routes, false, version
	}

	return routes, true, version
}

type internalScanRouteSelection struct {
	routes  []distribution.Route
	version uint64
}

func (s *ShardStore) routesForInternalScanWithVersion(start []byte, end []byte) (internalScanRouteSelection, bool) {
	if routeKey := dynamoScanRouteKey(start, end); routeKey != nil {
		route, version, ok := s.engine.GetRouteWithVersion(routeKey)
		if !ok {
			return internalScanRouteSelection{routes: []distribution.Route{}, version: version}, true
		}
		return internalScanRouteSelection{routes: []distribution.Route{route}, version: version}, true
	}
	if isLegacyListDeltaScan(start) {
		return s.legacyListDeltaRoutesWithVersion(start, end), true
	}
	if routeStart, routeEnd, exact, ok := redisWideColumnScanRouteRange(start, end); ok {
		if !exact {
			routes, version := s.engine.GetIntersectingRoutesWithVersion(routeStart, routeEnd)
			return internalScanRouteSelection{routes: routes, version: version}, true
		}
		route, version, ok := s.engine.GetRouteWithVersion(routeStart)
		if !ok {
			return internalScanRouteSelection{routes: []distribution.Route{}, version: version}, true
		}
		return internalScanRouteSelection{routes: []distribution.Route{route}, version: version}, true
	}
	// Remaining internal collection scans route by their logical user key.
	if userKey := internalCollectionScanUserKey(start, end); userKey != nil {
		route, version, ok := s.engine.GetRouteWithVersion(userKey)
		if !ok {
			return internalScanRouteSelection{routes: []distribution.Route{}, version: version}, true
		}
		return internalScanRouteSelection{routes: []distribution.Route{route}, version: version}, true
	}
	return internalScanRouteSelection{}, false
}

func internalCollectionScanUserKey(start, end []byte) []byte {
	if key, exact, ok := listAuxiliaryScanRouteRange(start, end); ok && exact {
		return key
	}
	return scanRouteUserKey(start)
}

func (s *ShardStore) legacyListDeltaRoutesWithVersion(start, end []byte) internalScanRouteSelection {
	routes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	user, scan := legacyDeltaGenerationScan(start, end)
	if (scan && user != nil) || !isBroadLegacyListDeltaScan(start) {
		routes = routesForLegacyListDeltaScan(routes, start, end)
	}
	return internalScanRouteSelection{routes: routes, version: version}
}

func (s *ShardStore) routesForRedisWideColumnScanWithVersion(start []byte, end []byte) ([]distribution.Route, uint64, bool) {
	routeStart, routeEnd, exact, ok := redisWideColumnScanRouteRange(start, end)
	if !ok {
		return nil, 0, false
	}
	queries := []distribution.RouteQuery{{Start: routeStart, End: routeEnd, Exact: exact}}
	legacyStart, legacyEnd, hasLegacy := redisWideColumnLegacyScanRouteRange(start, end)
	if hasLegacy {
		queries = append(queries, distribution.RouteQuery{Start: legacyStart, End: legacyEnd})
	}
	resolved, version := s.engine.ResolveRoutesWithVersion(queries...)
	routes := resolved[0]
	if routes == nil {
		routes = []distribution.Route{}
	}
	if hasLegacy {
		routes = appendDistinctRoutesByGroup(routes, resolved[1])
	}
	return routes, version, true
}

func appendDistinctRoutesByGroup(routes []distribution.Route, candidates []distribution.Route) []distribution.Route {
	seen := make(map[uint64]struct{}, len(routes))
	for _, route := range routes {
		seen[route.GroupID] = struct{}{}
	}
	for _, route := range candidates {
		if _, ok := seen[route.GroupID]; ok {
			continue
		}
		seen[route.GroupID] = struct{}{}
		routes = append(routes, route)
	}
	return routes
}

func (s *ShardStore) routesForS3BucketAuxiliaryScan(start []byte, end []byte) ([]distribution.Route, uint64, bool) {
	if s == nil || s.engine == nil || !s3BucketAuxiliaryScanBounds(start, end) {
		return nil, 0, false
	}
	catalogRoutes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	routes := make([]distribution.Route, 0)
	for _, route := range catalogRoutes {
		if migrationRouteRangesIntersect(route.Start, route.End, start, end) {
			routes = append(routes, route)
		}
	}
	routeStart, routeEnd := s3BucketAuxiliaryScanRouteRange(start, end)
	for _, route := range catalogRoutes {
		if migrationRouteRangesIntersect(route.Start, route.End, routeStart, routeEnd) {
			routes = append(routes, route)
		}
	}
	return routes, version, true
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

type repeatedRawScanRouteKey struct {
	routeID        uint64
	groupID        uint64
	staged         bool
	migrationJobID uint64
	routeStart     string
	routeEnd       string
}

func dedupeRepeatedRawScanRoutes(routes []distribution.Route, keepPromotedRoutes bool) []distribution.Route {
	if len(routes) <= 1 {
		return routes
	}
	out := make([]distribution.Route, 0, len(routes))
	seen := make(map[repeatedRawScanRouteKey]struct{}, len(routes))
	for _, route := range routes {
		key := repeatedRawScanRouteDedupeKey(route, keepPromotedRoutes)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, route)
	}
	return out
}

func repeatedRawScanRouteDedupeKey(route distribution.Route, keepPromotedRoutes bool) repeatedRawScanRouteKey {
	key := repeatedRawScanRouteKey{groupID: route.GroupID}
	if routeHasStagedVisibility(route) {
		key.staged = true
		key.migrationJobID = route.MigrationJobID
		key.routeStart = string(route.Start)
		key.routeEnd = string(route.End)
	}
	if keepPromotedRoutes && route.MinWriteTSExclusive != 0 {
		key.routeID = route.RouteID
	}
	return key
}

func prepareUnclampedRawScanRoutes(routes []distribution.Route, dedupeByKey, keepPromotedRoutes bool) ([]distribution.Route, bool) {
	if routesContainStagedVisibility(routes) {
		routes = dedupeRepeatedRawScanRoutes(routes, keepPromotedRoutes)
		return orderRawScanRoutesForStagedVisibility(routes), true
	}
	if !dedupeByKey {
		routes = dedupeRepeatedRawScanRoutes(routes, keepPromotedRoutes)
	}
	return routes, dedupeByKey
}

func orderRawScanRoutesForStagedVisibility(routes []distribution.Route) []distribution.Route {
	if !routesContainStagedVisibility(routes) {
		return routes
	}
	out := make([]distribution.Route, 0, len(routes))
	staged := make([]distribution.Route, 0)
	for _, route := range routes {
		if routeHasStagedVisibility(route) {
			staged = append(staged, route)
			continue
		}
		out = append(out, route)
	}
	return append(out, staged...)
}

func routesContainStagedVisibility(routes []distribution.Route) bool {
	for _, route := range routes {
		if routeHasStagedVisibility(route) {
			return true
		}
	}
	return false
}

func (s *ShardStore) routesForExplicitGroupScanWithRouteBounds(groupID uint64, start []byte, end []byte, routeStart []byte, routeEnd []byte) ([]distribution.Route, bool, error) {
	if routeScanBoundsPresent(routeStart, routeEnd) {
		return s.routesForExplicitGroupRouteBounds(groupID, start, end, routeStart, routeEnd)
	}
	return s.routesForExplicitGroupScan(groupID, start, end)
}

func (s *ShardStore) routesForExplicitGroupRouteBounds(groupID uint64, start []byte, end []byte, routeStart []byte, routeEnd []byte) ([]distribution.Route, bool, error) {
	fallback := []distribution.Route{{GroupID: groupID}}
	if s == nil || s.engine == nil {
		return fallback, false, nil
	}
	routes := s.engine.GetIntersectingRoutes(routeStart, normalizedRouteScanEnd(routeEnd))
	matched := make([]distribution.Route, 0, len(routes))
	for _, route := range routes {
		if route.GroupID == groupID {
			matched = append(matched, route)
			continue
		}
		if routeHasStagedVisibility(route) {
			return nil, false, errors.Wrapf(ErrExplicitGroupStagedVisibilityUnresolved, "group_id=%d range=[%q,%q)", groupID, start, end)
		}
	}
	if len(matched) == 0 {
		if len(routes) > 0 && !explicitGroupResolverOwnedKey(start) {
			return nil, false, errors.Wrapf(
				ErrExplicitGroupRouteOwnerMismatch,
				"group_id=%d range=[%q,%q)", groupID, start, end)
		}
		return fallback, false, nil
	}
	return matched, false, nil
}

func (s *ShardStore) routesForExplicitGroupScan(groupID uint64, start []byte, end []byte) ([]distribution.Route, bool, error) {
	fallback := []distribution.Route{{GroupID: groupID}}
	if s == nil || s.engine == nil {
		return fallback, false, nil
	}
	routeStart, routeEnd, routeMapped := explicitGroupScanRouteBounds(start, end)
	routes := s.engine.GetIntersectingRoutes(routeStart, routeEnd)
	matched := make([]distribution.Route, 0, len(routes))
	for _, route := range routes {
		if route.GroupID == groupID {
			matched = append(matched, route)
			continue
		}
		if routeHasStagedVisibility(route) {
			return nil, false, errors.Wrapf(ErrExplicitGroupStagedVisibilityUnresolved, "group_id=%d range=[%q,%q)", groupID, start, end)
		}
	}
	if len(matched) > 0 {
		return matched, !routeMapped, nil
	}
	if len(routes) > 0 && !explicitGroupResolverOwnedKey(start) {
		return nil, false, errors.Wrapf(
			ErrExplicitGroupRouteOwnerMismatch,
			"group_id=%d range=[%q,%q)", groupID, start, end)
	}
	return fallback, false, nil
}

func explicitGroupScanRouteBounds(start []byte, end []byte) ([]byte, []byte, bool) {
	routeStart := routeKey(start)
	if len(start) == 0 {
		routeStart = []byte("")
	}
	routeEnd := end
	routeMapped := !bytes.Equal(routeStart, start)
	if end != nil {
		normalizedEnd := routeKey(end)
		if !bytes.Equal(normalizedEnd, end) {
			routeMapped = true
		}
	}
	if routeMapped && len(routeStart) != 0 {
		routeEnd = prefixScanEnd(routeStart)
	}
	return routeStart, routeEnd, routeMapped
}

const legacyListDeltaRouteCandidateCapacity = 2

func routesForLegacyListDeltaScan(catalogRoutes []distribution.Route, start []byte, end []byte) []distribution.Route {
	logicalUserKey := legacyDeltaGenerationScanKey(start)
	routes := make([]distribution.Route, 0, legacyListDeltaRouteCandidateCapacity)
	if logicalUserKey != nil {
		for _, route := range catalogRoutes {
			if routeContainsKey(route, logicalUserKey) {
				routes = append(routes, route)
				break
			}
		}
	}
	storedStart := store.ExtractListUserKey(start)
	if storedStart != nil {
		var storedEnd []byte
		if len(end) > 0 {
			storedEnd = store.ExtractListUserKey(end)
		}
		for _, route := range catalogRoutes {
			if migrationRouteRangesIntersect(route.Start, route.End, storedStart, storedEnd) {
				routes = append(routes, route)
			}
		}
	}
	return dedupeRepeatedRawScanRoutes(routes, true)
}

func isBroadLegacyListDeltaScan(start []byte) bool {
	prefix := []byte(store.LegacyListMetaDeltaPrefix)
	if !bytes.HasPrefix(start, prefix) {
		return false
	}
	logicalUserKey := store.ExtractLegacyListUserKeyFromDeltaScanPrefix(start)
	return logicalUserKey == nil || !bytes.Equal(start, store.LegacyListMetaDeltaScanPrefix(logicalUserKey))
}

// isLegacyListDeltaScan reports whether start addresses the legacy list-delta
// family at all, whether broad or scoped to a single user key.
//
// Route-group marking must cover both shapes. Redis cleanup and compaction build
// their delete elems as {Op: Del, Key: pair.Key, GroupID: pair.RouteGroupID}; a
// zero GroupID falls back to routing by the raw "!lst|meta|d|..." key rather
// than the logical list key, so after a split the delete lands on the wrong
// shard and the stale delta survives. Route *selection* still distinguishes the
// two shapes -- see routesForInternalScanWithVersion, where an exact scan is
// deliberately narrowed to the logical key's routes.
func isLegacyListDeltaScan(start []byte) bool {
	return bytes.HasPrefix(start, []byte(store.LegacyListMetaDeltaPrefix))
}

func shouldMarkRouteGroupOnScan(start []byte, explicitGroup bool, routeStart []byte, routeEnd []byte) bool {
	return !explicitGroup && !routeScanBoundsPresent(routeStart, routeEnd) && isLegacyListDeltaScan(start)
}

func scanRouteUserKey(start []byte) []byte {
	for _, extract := range scanRouteUserKeyExtractors {
		if userKey := extract(start); userKey != nil {
			return userKey
		}
	}
	return nil
}

var scanRouteUserKeyExtractors = []func([]byte) []byte{
	store.ExtractListUserKeyFromDeltaScanPrefix,
	store.ExtractListUserKey,
	store.ExtractListUserKeyFromClaimScanPrefix,
	store.ExtractHashUserKeyFromField,
	store.ExtractHashUserKeyFromDeltaScanPrefix,
	store.ExtractSetUserKeyFromMember,
	store.ExtractSetUserKeyFromDeltaScanPrefix,
	store.ExtractZSetUserKeyFromMember,
	store.ExtractZSetUserKeyFromScore,
	store.ExtractZSetUserKeyFromScoreScanPrefix,
	store.ExtractZSetUserKeyFromDeltaScanPrefix,
	store.ExtractStreamUserKeyFromMeta,
	store.ExtractStreamUserKeyFromEntryScanPrefix,
}

func (s *ShardStore) routesForFencedScanWithVersion(start []byte, end []byte, routeStart []byte, routeEnd []byte) ([]distribution.Route, bool, uint64) {
	if routeScanBoundsPresent(routeStart, routeEnd) {
		routes, version := s.engine.GetIntersectingRoutesWithVersion(routeStart, normalizedRouteScanEnd(routeEnd))
		return routes, false, version
	}
	return s.routesForScanWithVersion(start, end)
}

func routeScanBoundsPresent(routeStart []byte, routeEnd []byte) bool {
	return routeStart != nil || routeEnd != nil
}

func normalizedRouteScanEnd(routeEnd []byte) []byte {
	if len(routeEnd) == 0 {
		return nil
	}
	return routeEnd
}

type scanRouteOwnerFilterPlan struct {
	routes             []distribution.Route
	routeFilterPresent bool
	allowLegacyAbsence bool
	filterUsageOwners  bool
	dedupeByKey        bool
	legacyListDelta    bool
}

func prepareScanRouteOwnerFilters(routes []distribution.Route, start []byte, end []byte, clampToRoutes bool, routeStart []byte, routeEnd []byte) scanRouteOwnerFilterPlan {
	routeFilterPresent := routeScanBoundsPresent(routeStart, routeEnd)
	filterUsageOwners := !clampToRoutes && !routeFilterPresent && filesystemUsageScanOverlap(start, end)
	dedupeByKey := s3BucketAuxiliaryScanBounds(start, end)
	if !clampToRoutes && !routeFilterPresent {
		routes, dedupeByKey = prepareUnclampedRawScanRoutes(routes, dedupeByKey, isLegacyListDeltaScan(start))
	}
	return scanRouteOwnerFilterPlan{
		routes:             routes,
		routeFilterPresent: routeFilterPresent,
		allowLegacyAbsence: !clampToRoutes && !routeFilterPresent,
		filterUsageOwners:  filterUsageOwners,
		dedupeByKey:        dedupeByKey,
		legacyListDelta:    isLegacyListDeltaScan(start) && !routeFilterPresent,
	}
}

func (p scanRouteOwnerFilterPlan) merge(out, rows []*store.KVPair, limit int, reverse bool) []*store.KVPair {
	return mergeAndTrimScanResults(out, rows, limit, reverse, p.dedupeByKey, p.legacyListDelta)
}

func (s *ShardStore) scanRoutesAtWithReadFence(ctx context.Context, routes []distribution.Route, start []byte, end []byte, limit int, ts uint64, clampToRoutes bool, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	if s.usePromotedRouteScan(ctx, routes, start, end, unclampedScanWithoutRouteBounds(clampToRoutes, routeStart, routeEnd)) {
		return s.scanPromotedNamespace(ctx, routes, start, end, limit, ts, false, readRouteVersion)
	}
	out := make([]*store.KVPair, 0)
	plan := prepareScanRouteOwnerFilters(routes, start, end, clampToRoutes, routeStart, routeEnd)
	routes = plan.routes
	for _, route := range routes {
		scanStart := start
		scanEnd := end
		if clampToRoutes {
			scanStart = clampScanStart(start, route.Start)
			scanEnd = clampScanEnd(end, route.End)
		}

		kvs, err := s.scanRouteAtWithMigrationOwnerFilters(
			ctx, routes, route, scanStart, scanEnd, limit, ts, false, !clampToRoutes,
			readRouteVersion, routeStart, routeEnd, plan.filterUsageOwners, plan.dedupeByKey,
		)
		if err != nil {
			if s.retiredLegacyScanAbsent(ctx, err, plan, route, scanStart, scanEnd, ts, readRouteVersion) {
				continue
			}
			return nil, err
		}
		if isLegacyListDeltaScan(start) && !plan.routeFilterPresent {
			kvs = markScanRouteGroup(kvs, route.GroupID, true)
		}
		if clampToRoutes {
			out = append(out, kvs...)
			if len(out) >= limit {
				out = out[:limit]
				break
			}
			continue
		}
		out = plan.merge(out, kvs, limit, false)
	}
	return out, nil
}

func (s *ShardStore) scanRouteAtWithOptionalFilesystemUsageOwnerFilter(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
	filterUsageOwners bool,
) ([]*store.KVPair, error) {
	if filterUsageOwners {
		return s.scanRouteAtWithFilesystemUsageOwnerFilter(
			ctx, route, start, end, limit, ts, reverse, explicitGroup,
			readRouteVersion, routeStart, routeEnd,
		)
	}
	return s.scanRouteAtDirectionWithReadFence(
		ctx, route, start, end, limit, ts, reverse, explicitGroup,
		readRouteVersion, routeStart, routeEnd,
	)
}

func (s *ShardStore) scanRouteAtWithMigrationOwnerFilters(
	ctx context.Context,
	routes []distribution.Route,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
	filterUsageOwners bool,
	dedupeByKey bool,
) ([]*store.KVPair, error) {
	if filterUsageOwners {
		return s.scanRouteAtWithOptionalFilesystemUsageOwnerFilter(
			ctx, route, start, end, limit, ts, reverse, explicitGroup,
			readRouteVersion, routeStart, routeEnd, true,
		)
	}
	return s.scanRouteAtDirectionWithS3AuxiliaryOwnerFilter(
		ctx, routes, route, start, end, limit, ts, reverse, explicitGroup,
		readRouteVersion, routeStart, routeEnd, dedupeByKey,
	)
}

func (s *ShardStore) routesForFilesystemUsageScanWithVersion(start []byte, end []byte) ([]distribution.Route, uint64, bool) {
	if !filesystemUsageScanOverlap(start, end) {
		return nil, 0, false
	}
	// Keep every captured range so backup materialization remains pinned to the
	// catalog snapshot. Unclamped scan dispatch de-duplicates these by group.
	routes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	return routes, version, true
}

func (s *ShardStore) routesForFilesystemChunkScanWithVersion(start []byte, end []byte) ([]distribution.Route, uint64, bool) {
	allRoutes, version := s.engine.GetIntersectingRoutesWithVersion(nil, nil)
	if routeStart, routeEnd, ok := fskeys.ChunkScanRouteBounds(start, end); ok {
		return intersectingRoutes(allRoutes, routeStart, routeEnd), version, true
	}
	chunkStart, chunkEnd, ok := filesystemChunkScanOverlap(start, end)
	if !ok {
		return nil, version, false
	}
	routeStart, routeEnd, ok := fskeys.ChunkScanRouteBounds(chunkStart, chunkEnd)
	if !ok {
		return nil, version, false
	}
	// Raw scans can continue from the chunk keyspace into later filesystem
	// families, so include both raw and virtual chunk route groups rather than
	// narrowing the scan to chunks only.
	routes := intersectingRoutes(allRoutes, start, end)
	routes = append(routes, intersectingRoutes(allRoutes, routeStart, routeEnd)...)
	return routes, version, true
}

func intersectingRoutes(routes []distribution.Route, start []byte, end []byte) []distribution.Route {
	result := make([]distribution.Route, 0, len(routes))
	for _, route := range routes {
		if route.End != nil && bytes.Compare(route.End, start) <= 0 {
			continue
		}
		if end != nil && bytes.Compare(route.Start, end) >= 0 {
			continue
		}
		result = append(result, route)
	}
	return result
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

func (s *ShardStore) scanKeyRoutesAtWithReadFence(ctx context.Context, routes []distribution.Route, start []byte, end []byte, limit int, ts uint64, clampToRoutes bool, readRouteVersion uint64) ([][]byte, error) {
	if s.scanKeysThroughValueRoutes(ctx, routes, start, end, clampToRoutes) {
		rows, err := s.scanRoutesAtWithReadFence(ctx, routes, start, end, limit, ts, false, readRouteVersion, nil, nil)
		return keysFromKVs(rows), err
	}
	out := make([][]byte, 0)
	seenRoutes := make(map[repeatedRawScanRouteKey]struct{})
	filterUsageOwners := !clampToRoutes && filesystemUsageScanOverlap(start, end)
	for _, route := range routes {
		scanStart := start
		scanEnd := end
		if clampToRoutes {
			scanStart = clampScanStart(start, route.Start)
			scanEnd = clampScanEnd(end, route.End)
		} else {
			dedupeKey := repeatedRawScanRouteDedupeKey(route, isLegacyListDeltaScan(start))
			if _, seen := seenRoutes[dedupeKey]; seen {
				continue
			}
			seenRoutes[dedupeKey] = struct{}{}
		}

		var keys [][]byte
		var err error
		if filterUsageOwners {
			keys, err = s.scanKeyRouteAtWithFilesystemUsageOwnerFilter(
				ctx, route, scanStart, scanEnd, limit, ts, readRouteVersion,
			)
		} else {
			keys, err = s.scanKeyRouteAtWithReadFence(ctx, route, scanStart, scanEnd, limit, ts, !clampToRoutes, readRouteVersion)
		}
		if err != nil {
			return nil, err
		}
		if clampToRoutes {
			out = mergeAndTrimScanKeys(out, keys, limit)
			if len(out) >= limit {
				break
			}
			continue
		}
		out = mergeAndTrimScanKeys(out, keys, limit)
	}
	return out, nil
}

func (s *ShardStore) scanExplicitGroupKeysAtWithReadFence(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64, readRouteVersion uint64, routeStart []byte, routeEnd []byte) ([][]byte, error) {
	if limit <= 0 {
		return [][]byte{}, nil
	}
	if !routeScanBoundsPresent(routeStart, routeEnd) {
		if rows, handled, err := s.scanExplicitPromotedRoutes(ctx, groupID, start, end, limit, ts, false, readRouteVersion); handled {
			return keysFromKVs(rows), err
		}
	}
	routes, clampToRoutes, err := s.routesForExplicitGroupScanWithRouteBounds(groupID, start, end, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	return s.scanKeyRoutesAtWithReadFence(ctx, routes, start, end, limit, ts, clampToRoutes, readRouteVersion)
}

func (s *ShardStore) filterFilesystemUsageKVsForGroup(kvs []*store.KVPair, groupID uint64) []*store.KVPair {
	write := 0
	for _, pair := range kvs {
		if pair == nil || !fskeys.IsUsageRouteKey(pair.Key) || s.filesystemUsageKeyOwnedByGroup(pair.Key, groupID) {
			kvs[write] = pair
			write++
		}
	}
	clear(kvs[write:])
	return kvs[:write]
}

func (s *ShardStore) filterFilesystemUsageKeysForGroup(keys [][]byte, groupID uint64) [][]byte {
	write := 0
	for _, key := range keys {
		if !fskeys.IsUsageRouteKey(key) || s.filesystemUsageKeyOwnedByGroup(key, groupID) {
			keys[write] = key
			write++
		}
	}
	clear(keys[write:])
	return keys[:write]
}

func (s *ShardStore) filesystemUsageKeyOwnedByGroup(key []byte, groupID uint64) bool {
	owner, ok := s.engine.GetRoute(routeKey(key))
	return ok && owner.GroupID == groupID
}

const scanResultInitialCapacityLimit = 1024

func scanResultInitialCapacity(limit int) int {
	if limit <= 0 {
		return 0
	}
	return min(limit, scanResultInitialCapacityLimit)
}

//nolint:cyclop // Owner-filtered pagination must advance both scan directions without returning stale rows.
func (s *ShardStore) scanRouteAtWithFilesystemUsageOwnerFilter(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}

	out := make([]*store.KVPair, 0, scanResultInitialCapacity(limit))
	cursorStart := start
	cursorEnd := end
	for len(out) < limit {
		page, err := s.scanRouteAtDirectionWithReadFence(
			ctx, route, cursorStart, cursorEnd, limit, ts, reverse, explicitGroup,
			readRouteVersion, routeStart, routeEnd,
		)
		if err != nil {
			return nil, err
		}
		pageLen := len(page)
		advanceKey := lastKVKey(page)
		page = s.filterFilesystemUsageKVsForGroup(page, route.GroupID)
		if reverse {
			out = mergeAndTrimReverseScanResults(out, page, limit)
		} else {
			out = mergeAndTrimScanResultsWithOptions(out, page, limit, false, false)
		}
		if len(out) >= limit || pageLen < limit || advanceKey == nil {
			break
		}
		if reverse {
			if len(cursorStart) > 0 && bytes.Compare(advanceKey, cursorStart) <= 0 {
				break
			}
			cursorEnd = advanceKey
			continue
		}
		cursorStart = nextScanCursor(advanceKey)
		if cursorEnd != nil && bytes.Compare(cursorStart, cursorEnd) >= 0 {
			break
		}
	}
	return out, nil
}

func (s *ShardStore) scanKeyRouteAtWithFilesystemUsageOwnerFilter(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	readRouteVersion uint64,
) ([][]byte, error) {
	if limit <= 0 {
		return [][]byte{}, nil
	}

	out := make([][]byte, 0, scanResultInitialCapacity(limit))
	cursor := start
	for len(out) < limit {
		page, err := s.scanKeyRouteAtWithReadFence(ctx, route, cursor, end, limit, ts, true, readRouteVersion)
		if err != nil {
			return nil, err
		}
		pageLen := len(page)
		advanceKey := lastScanKey(page)
		page = s.filterFilesystemUsageKeysForGroup(page, route.GroupID)
		out = mergeAndTrimScanKeys(out, page, limit)
		if len(out) >= limit || pageLen < limit || advanceKey == nil {
			break
		}
		cursor = nextScanCursor(advanceKey)
		if end != nil && bytes.Compare(cursor, end) >= 0 {
			break
		}
	}
	return out, nil
}

func (s *ShardStore) reverseScanRoutesAtWithReadFence(
	ctx context.Context,
	routes []distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	clampToRoutes bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	if s.usePromotedRouteScan(ctx, routes, start, end, unclampedScanWithoutRouteBounds(clampToRoutes, routeStart, routeEnd)) {
		return s.scanPromotedNamespace(ctx, routes, start, end, limit, ts, true, readRouteVersion)
	}
	out := make([]*store.KVPair, 0)
	plan := prepareScanRouteOwnerFilters(routes, start, end, clampToRoutes, routeStart, routeEnd)
	routes = plan.routes
	for i := 0; i < len(routes); i++ {
		route := routes[i]
		if clampToRoutes {
			route = routes[len(routes)-1-i]
			kvs, done, err := s.clampedReverseScanRouteAtWithReadFence(ctx, route, start, end, limit, len(out), ts, readRouteVersion, routeStart, routeEnd)
			if err != nil {
				return nil, err
			}
			if done {
				break
			}
			out = append(out, kvs...)
			continue
		}

		// When clampToRoutes is false (e.g. S3 manifest scans spanning multiple
		// shards), keys from different routes may interleave in descending order.
		// Fetch up to limit from every route and merge+sort descending so the
		// result honours the ReverseScanAt contract.
		kvs, err := s.scanRouteAtWithMigrationOwnerFilters(
			ctx, routes, route, start, end, limit, ts, true, true,
			readRouteVersion, routeStart, routeEnd, plan.filterUsageOwners, plan.dedupeByKey,
		)
		if err != nil {
			if s.retiredLegacyScanAbsent(ctx, err, plan, route, start, end, ts, readRouteVersion) {
				continue
			}
			return nil, err
		}
		if isLegacyListDeltaScan(start) && !plan.routeFilterPresent {
			kvs = markScanRouteGroup(kvs, route.GroupID, true)
		}
		out = plan.merge(out, kvs, limit, true)
	}
	return out, nil
}

func (s *ShardStore) scanKeyRouteAt(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) ([][]byte, error) {
	return s.scanKeyRouteAtWithReadFence(ctx, route, start, end, limit, ts, false, 0)
}

func (g *ShardGroup) needsVisibleKeyScan(ctx context.Context, route distribution.Route) bool {
	return routeHasStagedVisibility(route) || g.generationRoute(ctx, route)
}

func (s *ShardStore) scanKeyRouteAtWithReadFence(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
) ([][]byte, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return nil, err
	}

	// keys_only reads need the same readiness proof as value scans. Without it
	// an armed source read fence still hands back old-source keys, and an armed
	// target guard hands back live-only or empty keys while the catalog watcher
	// lags -- the exact windows scanRouteAtDirection proves its way out of.
	route, err := s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, err
	}

	if engineForGroup(g) == nil {
		if g.needsVisibleKeyScan(ctx, route) {
			return scanKeysWithRefill(start, end, limit, func(cursor []byte, pageLimit int) ([][]byte, error) {
				kvs, err := s.scanVisibleRoute(ctx, g, route, cursor, end, pageLimit, ts, false)
				return keysFromKVs(kvs), err
			}, func(keys [][]byte) ([][]byte, error) {
				return s.canonicalizeRedisWideColumnScanKeys(ctx, keys, start, ts, readRouteVersion)
			})
		}
		return s.scanKeysRouteLocal(ctx, g, start, end, limit, ts, readRouteVersion)
	}

	if isLinearizableRaftLeader(ctx, engineForGroup(g)) {
		return s.scanKeysRouteAtLeader(ctx, g, route, start, end, limit, ts, readRouteVersion)
	}

	routeBoundsPresent := g.needsVisibleKeyScan(ctx, route)
	var routeStart, routeEnd []byte
	if routeBoundsPresent {
		routeStart = route.Start
		routeEnd = route.End
	}
	groupID := proxyScanGroupID(route, explicitGroup, readRouteVersion, routeStart, routeEnd)
	return s.proxyScanKeysAt(
		ctx, g, start, end, limit, ts, groupID, readRouteVersion,
		routeStart, routeEnd, routeBoundsPresent,
	)
}

func (s *ShardStore) scanKeysRouteLocal(
	ctx context.Context,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	readRouteVersion uint64,
) ([][]byte, error) {
	return scanKeysWithRefill(start, end, limit, func(cursor []byte, pageLimit int) ([][]byte, error) {
		keys, err := g.Store.ScanKeysAt(ctx, cursor, end, pageLimit, ts)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return keys, nil
	}, func(keys [][]byte) ([][]byte, error) {
		return s.canonicalizeRedisWideColumnScanKeys(ctx, keys, start, ts, readRouteVersion)
	})
}

func (s *ShardStore) scanKeysRouteAtLeader(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	readRouteVersion uint64,
) ([][]byte, error) {
	if limit <= 0 {
		return [][]byte{}, nil
	}
	if g.needsVisibleKeyScan(ctx, route) {
		return s.scanStagedKeysRouteAtLeader(ctx, g, route, start, end, limit, ts, readRouteVersion)
	}
	return s.scanUnstagedKeysRouteAtLeader(ctx, g, route, start, end, limit, ts, readRouteVersion)
}

func (s *ShardStore) scanStagedKeysRouteAtLeader(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	readRouteVersion uint64,
) ([][]byte, error) {
	return scanKeysWithRefill(start, end, limit, func(cursor []byte, pageLimit int) ([][]byte, error) {
		kvs, err := s.scanRouteAtLeader(ctx, g, route, cursor, end, pageLimit, ts, false)
		return keysFromKVs(kvs), err
	}, func(keys [][]byte) ([][]byte, error) {
		return s.canonicalizeRedisWideColumnScanKeys(ctx, keys, start, ts, readRouteVersion)
	})
}

func (s *ShardStore) scanUnstagedKeysRouteAtLeader(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	readRouteVersion uint64,
) ([][]byte, error) {
	view, err := leaderScanView(ctx, g.Store)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, scanResultInitialCapacity(limit))
	cursor := start
	for len(out) < limit {
		keys, keyKVs, lockKVs, err := readLeaderKeyPage(ctx, g.Store, view, cursor, end, limit, ts)
		if err != nil {
			return nil, err
		}
		kvs, err := s.resolveScanLocks(ctx, g, route, keyKVs, lockKVs, ts)
		if err != nil {
			return nil, err
		}
		visibleKeys, err := s.visibleScanKeysForReadFence(ctx, keysFromKVs(kvs), start, ts, readRouteVersion)
		if err != nil {
			return nil, err
		}
		out = mergeAndTrimScanKeys(out, visibleKeys, limit)

		nextCursor, ok := nextKeyScanCursor(keys, end, limit)
		if !ok {
			break
		}
		cursor = nextCursor
	}
	return out, nil
}

type keyPageReader interface {
	store.ScanReader
	ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error)
}

func readLeaderKeyPage(
	ctx context.Context,
	st store.MVCCStore,
	view store.ScanViewProvider,
	start, end []byte,
	limit int,
	ts uint64,
) (keys [][]byte, rows, locks []*store.KVPair, err error) {
	collect := func(reader keyPageReader) error {
		keys, err = reader.ScanKeysAt(ctx, start, end, limit, ts)
		if err != nil {
			return errors.WithStack(err)
		}
		rows = kvPairsFromKeys(keys)
		lockStart, lockEnd := scanLockBoundsForKVs(rows, start, end, limit)
		locks, err = scanTxnLockRangeFrom(ctx, reader, lockStart, lockEnd, ts, limit)
		return err
	}
	if view != nil {
		err = view.WithScanView(ctx, func(reader store.ScanView) error { return collect(reader) })
		return keys, rows, locks, errors.WithStack(err)
	}
	err = collect(st)
	return keys, rows, locks, err
}

func (s *ShardStore) visibleScanKeysForReadFence(ctx context.Context, keys [][]byte, start []byte, ts uint64, readRouteVersion uint64) ([][]byte, error) {
	return s.canonicalizeRedisWideColumnScanKeys(ctx, filterScanInternalKeys(keys), start, ts, readRouteVersion)
}

func (s *ShardStore) proxyScanKeysAt(
	ctx context.Context,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	groupID uint64,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
	routeBoundsPresent bool,
) ([][]byte, error) {
	return scanKeysWithRefill(start, end, limit, func(cursor []byte, pageLimit int) ([][]byte, error) {
		return s.proxyRawScanKeysAt(
			ctx, g, cursor, end, pageLimit, ts, groupID, readRouteVersion,
			routeStart, routeEnd, routeBoundsPresent,
		)
	}, nil)
}

func scanKeysWithRefill(
	start []byte,
	end []byte,
	limit int,
	scan func(cursor []byte, pageLimit int) ([][]byte, error),
	filter func(keys [][]byte) ([][]byte, error),
) ([][]byte, error) {
	if limit <= 0 {
		return [][]byte{}, nil
	}

	out := make([][]byte, 0, scanResultInitialCapacity(limit))
	cursor := start
	for len(out) < limit {
		keys, err := scan(cursor, limit)
		if err != nil {
			return nil, err
		}
		if len(keys) == 0 {
			break
		}

		visibleKeys := filterScanInternalKeys(keys)
		if filter != nil {
			visibleKeys, err = filter(visibleKeys)
			if err != nil {
				return nil, err
			}
		}
		out = mergeAndTrimScanKeys(out, visibleKeys, limit)

		nextCursor, ok := nextKeyScanCursor(keys, end, limit)
		if !ok {
			break
		}
		cursor = nextCursor
	}
	return out, nil
}

func nextKeyScanCursor(keys [][]byte, end []byte, limit int) ([]byte, bool) {
	lastKey := lastScanKey(keys)
	if len(keys) < limit || lastKey == nil {
		return nil, false
	}
	nextCursor := nextScanCursor(lastKey)
	if end != nil && bytes.Compare(nextCursor, end) >= 0 {
		return nil, false
	}
	return nextCursor, true
}

func lastScanKey(keys [][]byte) []byte {
	for i := len(keys) - 1; i >= 0; i-- {
		if keys[i] != nil {
			return keys[i]
		}
	}
	return nil
}

func (s *ShardStore) clampedReverseScanRouteAtWithReadFence(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	currentLen int,
	ts uint64,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, bool, error) {
	if currentLen >= limit {
		return nil, true, nil
	}

	scanStart := clampScanStart(start, route.Start)
	scanEnd := clampScanEnd(end, route.End)
	kvs, err := s.scanRouteAtDirectionWithReadFence(ctx, route, scanStart, scanEnd, limit-currentLen, ts, true, false, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, false, err
	}
	return kvs, false, nil
}

func (s *ShardStore) scanRouteAtDirectionWithReadFence(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	if routeScanBoundsPresent(routeStart, routeEnd) {
		return s.scanRouteAtDirectionWithReadFenceRouteFilter(ctx, route, start, end, limit, ts, reverse, explicitGroup, readRouteVersion, routeStart, routeEnd)
	}
	return s.scanRouteAtDirectionWithReadFenceOnce(ctx, route, start, end, limit, ts, reverse, explicitGroup, readRouteVersion, routeStart, routeEnd)
}

func (s *ShardStore) scanRouteAtDirectionWithS3AuxiliaryOwnerFilter(
	ctx context.Context,
	routes []distribution.Route,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
	dedupeByKey bool,
) ([]*store.KVPair, error) {
	if !dedupeByKey {
		return s.scanRouteAtDirectionWithReadFence(ctx, route, start, end, limit, ts, reverse, explicitGroup, readRouteVersion, routeStart, routeEnd)
	}
	ctx = s.s3AuxiliaryGenerationScanContext(ctx, route, start, end)
	out := make([]*store.KVPair, 0, scanResultInitialCapacity(limit))
	scanStart := start
	scanEnd := end
	for len(out) < limit {
		page, err := s.scanRouteAtDirectionWithReadFence(ctx, route, scanStart, scanEnd, limit, ts, reverse, explicitGroup, readRouteVersion, routeStart, routeEnd)
		if err != nil {
			return nil, err
		}
		filtered, err := s.filterS3AuxiliaryKVsOwnedByRoute(ctx, page, routes, route, ts, readRouteVersion)
		if err != nil {
			return nil, err
		}
		out = append(out, filtered...)
		if len(out) >= limit {
			clear(out[limit:])
			return out[:limit], nil
		}
		if len(page) < limit {
			return out, nil
		}
		lastKey := lastKVKey(page)
		if lastKey == nil {
			return out, nil
		}
		if reverse {
			scanEnd = lastKey
		} else {
			scanStart = nextScanCursor(lastKey)
		}
	}
	return out, nil
}

func (s *ShardStore) filterS3AuxiliaryKVsOwnedByRoute(
	ctx context.Context,
	kvs []*store.KVPair,
	routes []distribution.Route,
	route distribution.Route,
	ts uint64,
	readRouteVersion uint64,
) ([]*store.KVPair, error) {
	include, batches := s3BucketAuxiliaryOwnerProbePlan(kvs, routes, route)
	if err := s.applyS3BucketAuxiliaryOwnerProbeBatches(ctx, include, batches, ts, readRouteVersion); err != nil {
		return nil, err
	}
	return includedKVs(kvs, include), nil
}

func s3BucketAuxiliaryOwnerProbePlan(
	kvs []*store.KVPair,
	routes []distribution.Route,
	route distribution.Route,
) ([]bool, map[s3BucketAuxiliaryOwnerProbeRouteKey]*s3BucketAuxiliaryOwnerProbeBatch) {
	include := make([]bool, len(kvs))
	batches := make(map[s3BucketAuxiliaryOwnerProbeRouteKey]*s3BucketAuxiliaryOwnerProbeBatch)
	for i, kvp := range kvs {
		if kvp == nil {
			continue
		}
		owner, auxiliary := s3BucketAuxiliaryOwnerRoute(kvp.Key, routes)
		if auxiliary && !routeMatchesS3BucketAuxiliaryOwner(route, owner) {
			key := s3BucketAuxiliaryOwnerProbeRouteKeyFor(owner)
			batch := batches[key]
			if batch == nil {
				batch = &s3BucketAuxiliaryOwnerProbeBatch{owner: owner}
				batches[key] = batch
			}
			batch.probes = append(batch.probes, s3BucketAuxiliaryOwnerProbe{index: i, key: kvp.Key})
			continue
		}
		include[i] = true
	}
	return include, batches
}

func (s *ShardStore) applyS3BucketAuxiliaryOwnerProbeBatches(
	ctx context.Context,
	include []bool,
	batches map[s3BucketAuxiliaryOwnerProbeRouteKey]*s3BucketAuxiliaryOwnerProbeBatch,
	ts uint64,
	readRouteVersion uint64,
) error {
	for _, batch := range batches {
		keys := batch.probeKeys()
		covered, err := s.s3BucketAuxiliaryOwnerHasVersionsAt(ctx, batch.owner, keys, ts, readRouteVersion)
		if err != nil {
			return err
		}
		if len(covered) != len(batch.probes) {
			return errors.WithStack(errors.Newf("s3 auxiliary owner version probe returned %d results for %d keys", len(covered), len(batch.probes)))
		}
		for i, found := range covered {
			if found {
				continue
			}
			include[batch.probes[i].index] = true
		}
	}
	return nil
}

func includedKVs(kvs []*store.KVPair, include []bool) []*store.KVPair {
	out := make([]*store.KVPair, 0, len(kvs))
	for i, kvp := range kvs {
		if include[i] {
			out = append(out, kvp)
		}
	}
	return out
}

type s3BucketAuxiliaryOwnerProbe struct {
	index int
	key   []byte
}

type s3BucketAuxiliaryOwnerProbeBatch struct {
	owner  distribution.Route
	probes []s3BucketAuxiliaryOwnerProbe
}

func (b *s3BucketAuxiliaryOwnerProbeBatch) probeKeys() [][]byte {
	keys := make([][]byte, 0, len(b.probes))
	for _, probe := range b.probes {
		keys = append(keys, probe.key)
	}
	return keys
}

type s3BucketAuxiliaryOwnerProbeRouteKey struct {
	groupID        uint64
	routeID        uint64
	staged         bool
	migrationJobID uint64
	routeStart     string
	routeEnd       string
}

func s3BucketAuxiliaryOwnerProbeRouteKeyFor(route distribution.Route) s3BucketAuxiliaryOwnerProbeRouteKey {
	return s3BucketAuxiliaryOwnerProbeRouteKey{
		groupID:        route.GroupID,
		routeID:        route.RouteID,
		staged:         routeHasStagedVisibility(route),
		migrationJobID: route.MigrationJobID,
		routeStart:     string(route.Start),
		routeEnd:       string(route.End),
	}
}

func (s *ShardStore) s3BucketAuxiliaryOwnerHasVersionsAt(
	ctx context.Context,
	owner distribution.Route,
	keys [][]byte,
	ts uint64,
	readRouteVersion uint64,
) ([]bool, error) {
	if !routeHasStagedVisibility(owner) {
		return s.s3BucketAuxiliaryLiveOwnerHasVersionsAt(ctx, owner, keys, ts, readRouteVersion)
	}
	return s.s3BucketAuxiliaryStagedOwnerHasVersionsAt(ctx, owner, keys, ts, readRouteVersion)
}

func (s *ShardStore) s3BucketAuxiliaryLiveOwnerHasVersionsAt(
	ctx context.Context,
	owner distribution.Route,
	keys [][]byte,
	ts uint64,
	readRouteVersion uint64,
) ([]bool, error) {
	visible, ok, err := s.ownerRouteHasVersionsAtOrBefore(ctx, owner, keys, ts, readRouteVersion)
	if err != nil {
		return nil, err
	}
	return existenceProbeResults(visible, ok, owner, keys)
}

func (s *ShardStore) s3BucketAuxiliaryStagedOwnerHasVersionsAt(
	ctx context.Context,
	owner distribution.Route,
	keys [][]byte,
	ts uint64,
	readRouteVersion uint64,
) ([]bool, error) {
	stagedKeys := s3BucketAuxiliaryStagedDataKeys(owner, keys)
	staged, stagedOK, err := s.ownerRouteHasVersionsAtOrBefore(ctx, owner, stagedKeys, ts, readRouteVersion)
	if err != nil {
		return nil, err
	}

	out, liveKeys, liveIndex := s3BucketAuxiliaryLiveProbePlan(keys, staged)
	if len(liveKeys) == 0 {
		return out, nil
	}

	live, liveOK, err := s.ownerRouteHasVersionsAtOrBefore(ctx, owner, liveKeys, ts, readRouteVersion)
	if err != nil {
		return nil, err
	}
	if err := applyS3BucketAuxiliaryLiveProbeResults(out, live, liveIndex, liveKeys, owner, stagedOK && liveOK); err != nil {
		return nil, err
	}
	return out, nil
}

func s3BucketAuxiliaryStagedDataKeys(owner distribution.Route, keys [][]byte) [][]byte {
	stagedKeys := make([][]byte, 0, len(keys))
	for _, key := range keys {
		stagedKeys = append(stagedKeys, distribution.MigrationStagedDataKey(owner.MigrationJobID, key))
	}
	return stagedKeys
}

func s3BucketAuxiliaryLiveProbePlan(keys [][]byte, staged []bool) ([]bool, [][]byte, []int) {
	out := make([]bool, len(keys))
	liveKeys := make([][]byte, 0, len(keys))
	liveIndex := make([]int, 0, len(keys))
	for i, found := range staged {
		if found {
			out[i] = true
			continue
		}
		liveKeys = append(liveKeys, keys[i])
		liveIndex = append(liveIndex, i)
	}
	return out, liveKeys, liveIndex
}

func applyS3BucketAuxiliaryLiveProbeResults(
	out []bool,
	live []bool,
	liveIndex []int,
	liveKeys [][]byte,
	owner distribution.Route,
	answered bool,
) error {
	for i, found := range live {
		if found {
			out[liveIndex[i]] = true
			continue
		}
		if !answered {
			return ownerVersionProbeUnavailable(owner, liveKeys[i])
		}
	}
	return nil
}

func existenceProbeResults(found []bool, answered bool, owner distribution.Route, keys [][]byte) ([]bool, error) {
	if answered {
		return found, nil
	}
	for i, visible := range found {
		if visible {
			continue
		}
		return nil, ownerVersionProbeUnavailable(owner, keys[i])
	}
	return found, nil
}

func ownerVersionProbeUnavailable(route distribution.Route, key []byte) error {
	return errors.Wrapf(ErrLeaderNotFound, "s3 auxiliary owner version probe unavailable group_id=%d key=%q", route.GroupID, key)
}

func (s *ShardStore) ownerRouteHasVersionsAtOrBefore(
	ctx context.Context,
	owner distribution.Route,
	keys [][]byte,
	ts uint64,
	readRouteVersion uint64,
) ([]bool, bool, error) {
	if exists, ok, err := s.routeHasVersionsAtOrBefore(ctx, owner, keys, ts); ok || err != nil {
		return exists, ok, err
	}
	return s.routeHasVersionsAtOrBeforeRemote(ctx, owner, keys, ts, readRouteVersion)
}

func (s *ShardStore) routeHasVersionsAtOrBefore(
	ctx context.Context,
	route distribution.Route,
	keys [][]byte,
	ts uint64,
) ([]bool, bool, error) {
	out := make([]bool, len(keys))
	g, ok := s.groupForID(route.GroupID)
	if !ok || g.Store == nil {
		return out, true, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return out, true, err
	}
	for _, key := range keys {
		if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
			return out, true, err
		}
	}
	if engine := engineForGroup(g); engine != nil && !isLinearizableRaftLeader(ctx, engine) {
		return out, false, nil
	}
	if g.generationRoute(ctx, route) {
		return g.generationPresence(ctx, route, keys, ts)
	}
	exists, err := versionsExistAtOrBefore(ctx, g.Store, keys, ts)
	return exists, true, errors.WithStack(err)
}

func versionsExistAtOrBefore(ctx context.Context, st store.MVCCStore, keys [][]byte, ts uint64) ([]bool, error) {
	out := make([]bool, len(keys))
	versions, err := latestCandidateVersionsAt(ctx, st, keys, ts)
	if err != nil {
		return nil, err
	}
	for i, key := range keys {
		_, out[i] = versions[string(key)]
	}
	return out, nil
}

func (s *ShardStore) routeHasVersionsAtOrBeforeRemote(
	ctx context.Context,
	route distribution.Route,
	keys [][]byte,
	ts uint64,
	readRouteVersion uint64,
) ([]bool, bool, error) {
	out := make([]bool, len(keys))
	if len(keys) == 0 {
		return out, true, nil
	}
	if ts == 0 {
		return out, false, nil
	}
	cli, ok, err := s.routeVersionPresenceClient(route)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return out, false, nil
	}
	rpcCtx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	resp, err := cli.RawLatestCommitTS(rpcCtx, &pb.RawLatestCommitTSRequest{
		KeyBatch:           pb.EncodeRawLatestCommitTSKeyBatch(keys),
		ReadRouteVersion:   readRouteVersion,
		GroupId:            route.GroupID,
		VersionVisibleAtTs: ts,
	})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	if !resp.GetVersionVisibleSupported() {
		return out, false, nil
	}
	visible := resp.GetVersionVisibleResults()
	if len(visible) != len(keys) {
		return nil, false, errors.WithStack(errors.Newf("s3 auxiliary owner version probe returned %d results for %d keys", len(visible), len(keys)))
	}
	return append([]bool(nil), visible...), true, nil
}

func (s *ShardStore) routeVersionPresenceClient(route distribution.Route) (pb.RawKVClient, bool, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil {
		return nil, false, nil
	}
	engine := engineForGroup(g)
	if engine == nil {
		return nil, false, nil
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return nil, false, nil
	}
	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return nil, false, err
	}
	return pb.NewRawKVClient(conn), true, nil
}

func routeMatchesS3BucketAuxiliaryOwner(route distribution.Route, owner distribution.Route) bool {
	if route.GroupID != owner.GroupID {
		return false
	}
	if route.RouteID == 0 || owner.RouteID == 0 {
		return true
	}
	return route.RouteID == owner.RouteID
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceRouteFilter(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	filterStart, filterEnd, empty := routeScanBoundsForRoute(route, routeStart, routeEnd)
	if empty {
		return []*store.KVPair{}, nil
	}
	ctx = promotedScanRouteContext(ctx, route, filterStart, filterEnd)
	out := make([]*store.KVPair, 0, min(limit, routeFilteredScanBatchMin))
	scanStart := start
	scanEnd := end
	for len(out) < limit {
		remaining := limit - len(out)
		batchLimit := routeFilteredScanBatchLimit(remaining)
		kvs, cursorKVs, err := s.scanRouteAtDirectionWithReadFenceRouteFilterPage(ctx, route, scanStart, scanEnd, batchLimit, remaining, ts, reverse, explicitGroup, readRouteVersion, filterStart, filterEnd)
		if err != nil {
			return nil, err
		}
		out = appendRouteFilteredKVs(out, kvs, limit, filterStart, filterEnd)
		if routeFilteredScanDone(cursorKVs, batchLimit, len(out), limit) {
			break
		}
		var done bool
		scanStart, scanEnd, done = nextRouteFilteredScanWindow(cursorKVs, scanStart, scanEnd, reverse)
		if done {
			break
		}
	}
	return out, nil
}

func routeScanBoundsForRoute(route distribution.Route, routeStart []byte, routeEnd []byte) ([]byte, []byte, bool) {
	start := routeStart
	if len(route.Start) > 0 && (len(start) == 0 || bytes.Compare(route.Start, start) > 0) {
		start = route.Start
	}
	end := routeEnd
	if len(route.End) > 0 && (len(end) == 0 || bytes.Compare(route.End, end) < 0) {
		end = route.End
	}
	if len(start) > 0 && len(end) > 0 && bytes.Compare(start, end) >= 0 {
		return start, end, true
	}
	return start, end, false
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceRouteFilterPage(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	visibleLimit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, []*store.KVPair, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, nil, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return nil, nil, err
	}
	markRouteGroup := shouldMarkRouteGroupOnScan(start, explicitGroup, routeStart, routeEnd)
	engine := engineForGroup(g)

	if engine == nil {
		kvs, cursorKVs, err := s.scanRouteAtDirectionWithReadFenceRouteFilterLocalPage(ctx, g, route, start, end, limit, ts, reverse, readRouteVersion)
		return markRouteFilterPage(kvs, cursorKVs, err, route.GroupID, markRouteGroup)
	}
	if isLinearizableRaftLeader(ctx, engine) {
		kvs, cursorKVs, err := s.scanRouteAtDirectionWithReadFenceRouteFilterLeaderPage(ctx, g, route, start, end, limit, visibleLimit, ts, reverse, readRouteVersion, routeStart, routeEnd)
		return markRouteFilterPage(kvs, cursorKVs, err, route.GroupID, markRouteGroup)
	}
	kvs, cursorKVs, err := s.scanRouteAtDirectionWithReadFenceRouteFilterProxyPage(ctx, route, g, start, end, limit, ts, reverse, explicitGroup, readRouteVersion, routeStart, routeEnd)
	return markRouteFilterPage(kvs, cursorKVs, err, route.GroupID, markRouteGroup)
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceRouteFilterLocalPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	readRouteVersion uint64,
) ([]*store.KVPair, []*store.KVPair, error) {
	kvs, err := s.scanRouteLocal(ctx, g, route, start, end, limit, ts, reverse)
	if err != nil {
		return nil, nil, err
	}
	filtered, err := s.canonicalizeRedisWideColumnScanResults(ctx, filterScanInternalKVs(kvs), start, ts, readRouteVersion)
	if err != nil {
		return nil, nil, err
	}
	return filtered, kvs, nil
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceRouteFilterLeaderPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	visibleLimit int,
	ts uint64,
	reverse bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, []*store.KVPair, error) {
	kvs, cursorKVs, err := s.scanRouteAtLeaderRouteFilter(ctx, g, route, start, end, limit, visibleLimit, ts, reverse, routeStart, routeEnd)
	if err != nil {
		return nil, nil, err
	}
	kvs, err = s.canonicalizeRedisWideColumnScanResults(ctx, kvs, start, ts, readRouteVersion)
	return kvs, cursorKVs, err
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceRouteFilterProxyPage(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, []*store.KVPair, error) {
	if err := s.verifyTargetReadinessForRouteRange(ctx, g, route, routeStart, routeEnd); err != nil {
		return nil, nil, err
	}
	groupID := proxyScanGroupID(route, explicitGroup, readRouteVersion, routeStart, routeEnd)
	kvs, err := s.proxyRawScanAt(ctx, g, start, end, limit, ts, reverse, groupID, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, nil, err
	}
	filtered, err := s.canonicalizeRedisWideColumnScanResults(ctx, filterScanInternalKVs(kvs), start, ts, readRouteVersion)
	if err != nil {
		return nil, nil, err
	}
	return filtered, kvs, nil
}

func markRouteFilterPage(kvs []*store.KVPair, cursorKVs []*store.KVPair, err error, groupID uint64, markRouteGroup bool) ([]*store.KVPair, []*store.KVPair, error) {
	if err != nil {
		return nil, nil, err
	}
	return markScanRouteGroup(kvs, groupID, markRouteGroup), markScanRouteGroup(cursorKVs, groupID, markRouteGroup), nil
}

func proxyScanGroupID(route distribution.Route, explicitGroup bool, readRouteVersion uint64, routeStart []byte, routeEnd []byte) uint64 {
	if explicitGroup || readRouteVersion == 0 || routeScanBoundsPresent(routeStart, routeEnd) {
		return route.GroupID
	}
	return 0
}

func (s *ShardStore) scanRouteAtDirectionWithReadFenceOnce(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return nil, err
	}

	if isLegacyListDeltaScan(start) && !routeScanBoundsPresent(routeStart, routeEnd) && g.generationRoute(ctx, route) {
		routeStart, routeEnd = route.Start, route.End
	}

	if !reverse {
		return s.scanRouteAtForward(ctx, route, g, start, end, limit, ts, explicitGroup, readRouteVersion, routeStart, routeEnd)
	}
	return s.scanRouteAtReverse(ctx, route, g, start, end, limit, ts, explicitGroup, readRouteVersion, routeStart, routeEnd)
}

func (s *ShardStore) scanRouteAtReverse(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	markRouteGroup := shouldMarkRouteGroupOnScan(start, explicitGroup, routeStart, routeEnd)
	engine := engineForGroup(g)
	if engine == nil {
		kvs, err := s.scanRouteLocal(ctx, g, route, start, end, limit, ts, true)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		filtered, err := s.canonicalizeRedisWideColumnScanResults(ctx, filterScanInternalKVs(kvs), start, ts, readRouteVersion)
		if err != nil {
			return nil, err
		}
		return markScanRouteGroup(filtered, route.GroupID, markRouteGroup), nil
	}

	if isLinearizableRaftLeader(ctx, engine) {
		kvs, err := s.scanRouteAtLeader(ctx, g, route, start, end, limit, ts, true)
		if err != nil {
			return nil, err
		}
		kvs, err = s.canonicalizeRedisWideColumnScanResults(ctx, kvs, start, ts, readRouteVersion)
		return markScanRouteGroup(kvs, route.GroupID, markRouteGroup), err
	}

	if err := s.verifyTargetReadinessForRange(ctx, g, route, start, end); err != nil {
		return nil, err
	}
	groupID := proxyScanGroupID(route, explicitGroup, readRouteVersion, routeStart, routeEnd)
	kvs, err := s.proxyRawScanAt(ctx, g, start, end, limit, ts, true, groupID, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	// The leader's RawScanAt is expected to perform lock resolution and filtering
	// via ShardStore.ScanAt, so avoid N+1 proxy gets here.
	filtered, err := s.canonicalizeRedisWideColumnScanResults(ctx, filterScanInternalKVs(kvs), start, ts, readRouteVersion)
	if err != nil {
		return nil, err
	}
	return markScanRouteGroup(filtered, route.GroupID, markRouteGroup), nil
}

const routeFilteredScanBatchMin = 128

func routeFilteredScanBatchLimit(remaining int) int {
	if remaining <= 0 {
		return 0
	}
	limit := remaining
	if limit < routeFilteredScanBatchMin {
		limit = routeFilteredScanBatchMin
	}
	if maxLimit := store.MaxDeltaScanLimit + 1; limit > maxLimit {
		limit = maxLimit
	}
	return limit
}

func routeFilteredScanDone(kvs []*store.KVPair, batchLimit int, outLen int, limit int) bool {
	return len(kvs) == 0 || outLen >= limit || len(kvs) < batchLimit
}

func nextRouteFilteredScanWindow(kvs []*store.KVPair, scanStart []byte, scanEnd []byte, reverse bool) ([]byte, []byte, bool) {
	lastKey := kvs[len(kvs)-1].Key
	if reverse {
		scanEnd = lastKey
		done := len(scanEnd) == 0 || (scanStart != nil && bytes.Compare(scanEnd, scanStart) <= 0)
		return scanStart, scanEnd, done
	}
	scanStart = nextScanCursor(lastKey)
	done := scanEnd != nil && bytes.Compare(scanStart, scanEnd) >= 0
	return scanStart, scanEnd, done
}

func appendRouteFilteredKVs(out []*store.KVPair, kvs []*store.KVPair, limit int, routeStart []byte, routeEnd []byte) []*store.KVPair {
	for _, kvp := range kvs {
		if len(out) >= limit {
			break
		}
		if kvp == nil || !routePairInScanBounds(kvp, routeStart, routeEnd) {
			continue
		}
		out = append(out, kvp)
	}
	return out
}

func scanRouteFilteredLockBounds(kvs []*store.KVPair, filteredKVs []*store.KVPair, scanStart []byte, scanEnd []byte, pageLimit int, visibleLimit int, reverse bool) ([]byte, []byte) {
	lockStart, lockEnd := scanLockBoundsForKVsDirection(filteredKVs, scanStart, scanEnd, visibleLimit, reverse)
	pageStart, pageEnd := scanLockBoundsForKVsDirection(kvs, scanStart, scanEnd, pageLimit, reverse)
	return intersectScanBounds(lockStart, lockEnd, pageStart, pageEnd)
}

func intersectScanBounds(aStart []byte, aEnd []byte, bStart []byte, bEnd []byte) ([]byte, []byte) {
	return maxScanStart(aStart, bStart), minScanEnd(aEnd, bEnd)
}

func maxScanStart(a []byte, b []byte) []byte {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if bytes.Compare(a, b) >= 0 {
		return a
	}
	return b
}

func minScanEnd(a []byte, b []byte) []byte {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if bytes.Compare(a, b) <= 0 {
		return a
	}
	return b
}

func routePairInScanBounds(pair *store.KVPair, routeStart, routeEnd []byte) bool {
	if logical := store.ExtractLegacyListUserKeyFromDelta(pair.Key); logical != nil && store.IsListMetaDeltaValue(pair.Value) {
		return routeContainsKey(distribution.Route{Start: routeStart, End: normalizedRouteScanEnd(routeEnd)}, logical)
	}
	return routeKeyInScanBounds(pair.Key, routeStart, routeEnd)
}

func routeKeyInScanBounds(key []byte, routeStart []byte, routeEnd []byte) bool {
	if s3BucketAuxiliaryRouteInRange(key, routeStart, routeEnd) {
		return true
	}
	key = routeKey(key)
	if len(routeStart) > 0 && bytes.Compare(key, routeStart) < 0 {
		return false
	}
	if len(routeEnd) > 0 && bytes.Compare(key, routeEnd) >= 0 {
		return false
	}
	return true
}

type scanRoutePage struct {
	kvs        []*store.KVPair
	advanceKey []byte
	full       bool
}

func (s *ShardStore) scanRouteAtForward(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}

	out := make([]*store.KVPair, 0, scanResultInitialCapacity(limit))
	cursor := start
	for len(out) < limit {
		page, err := s.scanRouteAtForwardPage(ctx, route, g, cursor, end, limit, ts, explicitGroup, readRouteVersion, routeStart, routeEnd)
		if err != nil {
			return nil, err
		}
		out = mergeAndTrimScanResultsWithOptions(out, page.kvs, limit, false, false)
		if len(out) >= limit {
			break
		}
		if !page.full || page.advanceKey == nil {
			break
		}
		nextCursor := nextScanCursor(page.advanceKey)
		if end != nil && bytes.Compare(nextCursor, end) >= 0 {
			break
		}
		cursor = nextCursor
	}

	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	if len(out) > limit {
		out = out[:limit]
	}
	markRouteGroup := shouldMarkRouteGroupOnScan(start, explicitGroup, routeStart, routeEnd)
	return markScanRouteGroup(out, route.GroupID, markRouteGroup), nil
}

func (s *ShardStore) scanRouteAtForwardPage(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) (scanRoutePage, error) {
	page, err := s.scanRouteAtForwardStoredPage(ctx, route, g, start, end, limit, ts, explicitGroup, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return scanRoutePage{}, err
	}
	page.kvs, err = s.canonicalizeRedisWideColumnScanResults(ctx, page.kvs, start, ts, readRouteVersion)
	if err != nil {
		return scanRoutePage{}, err
	}
	return page, nil
}

// scanRouteAtForwardStoredPage reads one forward page like
// scanRouteAtForwardPage but returns wide-column rows as the group stores
// them, without re-reading each through the point-read path.
func (s *ShardStore) scanRouteAtForwardStoredPage(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) (scanRoutePage, error) {
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return scanRoutePage{}, err
	}
	engine := engineForGroup(g)
	if engine == nil {
		return s.scanRouteAtForwardLocalPage(ctx, g, route, start, end, limit, ts)
	}
	if isLinearizableRaftLeader(ctx, engine) {
		return s.scanRouteAtForwardLeaderPage(ctx, g, route, start, end, limit, ts)
	}
	return s.scanRouteAtForwardProxyPage(ctx, route, g, start, end, limit, ts, explicitGroup, readRouteVersion, routeStart, routeEnd)
}

func (s *ShardStore) scanRouteAtForwardLocalPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) (scanRoutePage, error) {
	raw, err := s.scanRouteLocal(ctx, g, route, start, end, limit, ts, false)
	if err != nil {
		return scanRoutePage{}, errors.WithStack(err)
	}
	return scanRoutePage{
		kvs:        filterScanInternalKVs(raw),
		advanceKey: lastKVKey(raw),
		full:       len(raw) >= limit,
	}, nil
}

func (s *ShardStore) scanRouteAtForwardLeaderPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) (scanRoutePage, error) {
	route, err := s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return scanRoutePage{}, err
	}
	raw, lockKVs, err := s.readLeaderUnfilteredPage(ctx, g, route, start, end, limit, ts, false)
	if err != nil {
		return scanRoutePage{}, err
	}
	kvs, err := s.resolveScanLocks(ctx, g, route, raw, lockKVs, ts)
	if err != nil {
		return scanRoutePage{}, err
	}
	return scanRoutePage{
		kvs:        filterScanInternalKVs(kvs),
		advanceKey: lastKVKey(raw),
		full:       len(raw) >= limit,
	}, nil
}

func (s *ShardStore) readLeaderUnfilteredPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start, end []byte,
	limit int,
	ts uint64,
	reverse bool,
) (rows, locks []*store.KVPair, err error) {
	rows, err = s.readLeaderScanPage(ctx, g, route, start, end, limit, ts, reverse, func(rows []*store.KVPair, reader store.ScanReader) error {
		lockStart, lockEnd := scanLockBoundsForKVsDirection(rows, start, end, limit, reverse)
		var err error
		locks, err = scanTxnLockRangeFrom(ctx, reader, lockStart, lockEnd, ts, limit)
		return err
	})
	return rows, locks, err
}

// readLeaderScanPage captures ordinary data and locks in one view. The caller
// resolves the captured locks after the view closes.
func (s *ShardStore) readLeaderScanPage(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start, end []byte,
	limit int,
	ts uint64,
	reverse bool,
	collectLocks func([]*store.KVPair, store.ScanReader) error,
) ([]*store.KVPair, error) {
	var view store.ScanViewProvider
	if routeHasStagedVisibility(route) || !g.generationRoute(ctx, route) {
		var err error
		view, err = leaderScanView(ctx, g.Store)
		if err != nil {
			return nil, err
		}
	}
	if view != nil {
		var rows []*store.KVPair
		err := view.WithScanView(ctx, func(reader store.ScanView) error {
			var err error
			if routeHasStagedVisibility(route) {
				rows, err = s.scanStagedRows(ctx, reader, route, start, end, limit, ts, reverse)
			} else {
				rows, err = scanPageInView(ctx, reader, start, end, limit, ts, reverse)
			}
			if err != nil {
				return err
			}
			return collectLocks(rows, reader)
		})
		return rows, errors.WithStack(err)
	}

	rows, err := s.scanVisibleRoute(ctx, g, route, start, end, limit, ts, reverse)
	if err != nil {
		return nil, err
	}
	return rows, collectLocks(rows, g.Store)
}

func leaderScanView(ctx context.Context, st store.MVCCStore) (store.ScanViewProvider, error) {
	if view, ok := st.(store.ScanViewProvider); ok {
		return view, nil
	}
	protected, err := CommitTSFenceEnabled(ctx, st)
	if err != nil {
		return nil, err
	}
	if protected {
		return nil, errors.Wrap(store.ErrNotSupported, "protected scan requires a store read view")
	}
	return nil, nil
}

func scanPageInView(ctx context.Context, reader store.ScanView, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	if reverse {
		rows, err := reader.ScanReverseAt(ctx, start, end, limit, ts, reverseKeyRowsOnly(ctx))
		return rows, errors.WithStack(err)
	}
	rows, err := reader.ScanAt(ctx, start, end, limit, ts)
	return rows, errors.WithStack(err)
}

func (s *ShardStore) scanRouteAtForwardProxyPage(
	ctx context.Context,
	route distribution.Route,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	explicitGroup bool,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) (scanRoutePage, error) {
	if err := s.verifyTargetReadinessForRange(ctx, g, route, start, end); err != nil {
		return scanRoutePage{}, err
	}
	groupID := proxyScanGroupID(route, explicitGroup, readRouteVersion, routeStart, routeEnd)
	raw, err := s.proxyRawScanAt(ctx, g, start, end, limit, ts, false, groupID, readRouteVersion, routeStart, routeEnd)
	if err != nil {
		return scanRoutePage{}, err
	}
	return scanRoutePage{
		kvs:        filterScanInternalKVs(raw),
		advanceKey: lastKVKey(raw),
		full:       len(raw) >= limit,
	}, nil
}

type physicalLimitedStore interface {
	ScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error)
	ReverseScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error)
}

func (s *ShardStore) scanRouteAtDirectionPhysicalLimit(
	ctx context.Context,
	route distribution.Route,
	start []byte,
	end []byte,
	visibleLimit int,
	physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, false, nil
	}
	if err := s.ensureReadWatermark(ctx, g, ts); err != nil {
		return nil, false, err
	}
	markRouteGroup := shouldMarkRouteGroupOnScan(start, false, nil, nil)
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, false, err
	}

	if engineForGroup(g) == nil {
		kvs, reached, err := s.scanEngineLessPhysicalLimit(ctx, g, route, start, end, visibleLimit, physicalLimit, ts, reverse)
		return markScanRouteGroup(kvs, route.GroupID, markRouteGroup), reached, err
	}

	if isLinearizableRaftLeader(ctx, engineForGroup(g)) {
		kvs, limitReached, err := s.scanReadyLeaderPhysicalLimit(ctx, g, route, start, end, visibleLimit, physicalLimit, ts, reverse)
		return markScanRouteGroup(kvs, route.GroupID, markRouteGroup), limitReached, err
	}

	// RawScanAt cannot enforce physicalLimit, so report truncation and let
	// callers fail closed instead of proxying an unbounded physical scan.
	return nil, true, nil
}

func (s *ShardStore) scanEngineLessPhysicalLimit(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start, end []byte,
	visibleLimit, physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	if g.generationRoute(ctx, route) {
		return nil, false, store.ErrNotSupported
	}
	if routeHasStagedVisibility(route) {
		kvs, err := s.scanRouteLocal(ctx, g, route, start, end, visibleLimit, ts, reverse)
		return kvs, false, err
	}
	kvs, reached, err := scanLocalPhysicalLimit(ctx, g.Store, start, end, visibleLimit, physicalLimit, ts, reverse)
	if err != nil {
		return nil, reached, errors.WithStack(err)
	}
	return filterScanInternalKVs(kvs), reached, nil
}

func (s *ShardStore) scanReadyLeaderPhysicalLimit(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	visibleLimit int,
	physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	route, err := s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, false, err
	}
	if routeHasStagedVisibility(route) {
		kvs, err := s.scanRouteAtLeader(ctx, g, route, start, end, visibleLimit, ts, reverse)
		return kvs, false, err
	}
	return s.scanRouteAtLeaderPhysicalLimit(ctx, g, route, start, end, visibleLimit, physicalLimit, ts, reverse)
}

func scanLocalPhysicalLimit(
	ctx context.Context,
	st store.MVCCStore,
	start []byte,
	end []byte,
	visibleLimit int,
	physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	scanner, ok := st.(physicalLimitedStore)
	if !ok {
		if reverse {
			kvs, err := st.ReverseScanAt(ctx, start, end, visibleLimit, ts)
			return kvs, false, errors.WithStack(err)
		}
		kvs, err := st.ScanAt(ctx, start, end, visibleLimit, ts)
		return kvs, false, errors.WithStack(err)
	}
	return scanPhysicalLimitLocal(ctx, scanner, start, end, visibleLimit, physicalLimit, ts, reverse)
}

func scanPhysicalLimitLocal(
	ctx context.Context,
	scanner physicalLimitedStore,
	start []byte,
	end []byte,
	visibleLimit int,
	physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	if reverse {
		kvs, limitReached, err := scanner.ReverseScanAtPhysicalLimit(ctx, start, end, visibleLimit, physicalLimit, ts)
		return kvs, limitReached, errors.WithStack(err)
	}
	kvs, limitReached, err := scanner.ScanAtPhysicalLimit(ctx, start, end, visibleLimit, physicalLimit, ts)
	return kvs, limitReached, errors.WithStack(err)
}

func (s *ShardStore) scanRouteLocal(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, error) {
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, err
	}
	return s.scanVisibleRoute(ctx, g, route, start, end, limit, ts, reverse)
}

func (s *ShardStore) scanRouteAtLeaderPhysicalLimit(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	visibleLimit int,
	physicalLimit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, bool, error) {
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, false, err
	}
	if g.generationRoute(ctx, route) {
		return nil, false, store.ErrNotSupported
	}
	kvs, lockKVs, limitReached, err := readLeaderPhysicalPage(ctx, g.Store, start, end, visibleLimit, physicalLimit, ts, reverse)
	if err != nil {
		return nil, limitReached, err
	}
	resolved, err := s.resolveScanLocks(ctx, g, route, kvs, lockKVs, ts)
	if err != nil {
		return nil, limitReached, err
	}
	return sortAndLimitScanResults(resolved, visibleLimit, reverse), limitReached, nil
}

func readLeaderPhysicalPage(
	ctx context.Context,
	st store.MVCCStore,
	start, end []byte,
	visibleLimit, physicalLimit int,
	ts uint64,
	reverse bool,
) (rows, locks []*store.KVPair, limitReached bool, err error) {
	view, err := leaderScanView(ctx, st)
	if err != nil {
		return nil, nil, false, err
	}
	collectLocks := func(reader store.ScanReader) error {
		lockStart, lockEnd := scanLockBoundsForKVsDirection(rows, start, end, visibleLimit, reverse)
		locks, err = scanTxnLockRangeFrom(ctx, reader, lockStart, lockEnd, ts, visibleLimit)
		return err
	}
	if view != nil {
		err = view.WithScanView(ctx, func(reader store.ScanView) error {
			var readErr error
			rows, limitReached, readErr = reader.ScanPhysicalAt(ctx, start, end, visibleLimit, physicalLimit, ts, reverse)
			if readErr != nil {
				return errors.WithStack(readErr)
			}
			return collectLocks(reader)
		})
		return rows, locks, limitReached, errors.WithStack(err)
	}

	rows, limitReached, err = scanLocalPhysicalLimit(ctx, st, start, end, visibleLimit, physicalLimit, ts, reverse)
	if err != nil {
		return nil, nil, limitReached, err
	}
	err = collectLocks(st)
	return rows, locks, limitReached, err
}

func (s *ShardStore) scanRouteAtLeader(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, error) {
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, start, end)
	if err != nil {
		return nil, err
	}
	kvs, lockKVs, err := s.readLeaderUnfilteredPage(ctx, g, route, start, end, limit, ts, reverse)
	if err != nil {
		return nil, err
	}
	return s.resolveScanLocks(ctx, g, route, kvs, lockKVs, ts)
}

const (
	stagedVisibilityMaxCandidateWindow = 8192
	stagedVisibilityWindowGrowthFactor = 2
)

func (s *ShardStore) scanRouteWithStagedVisibility(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, error) {
	if err := ensureReadTSRetained(g.Store, ts); err != nil {
		return nil, err
	}
	return s.scanStagedRows(ctx, g.Store, route, start, end, limit, ts, reverse)
}

type versionExporter interface {
	ExportVersions(context.Context, store.ExportVersionsOptions) (store.ExportVersionsResult, error)
}

type stagedScanReader interface {
	store.ScanReader
	versionExporter
}

func (s *ShardStore) scanStagedRows(ctx context.Context, reader stagedScanReader, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0, scanResultInitialCapacity(limit))
	scanStart := bytes.Clone(start)
	scanEnd := bytes.Clone(end)
	for len(out) < limit {
		remaining := limit - len(out)
		kvs, boundary, hasMore, err := s.scanRouteWithStagedVisibilityPage(ctx, reader, route, scanStart, scanEnd, remaining, ts, reverse)
		if err != nil {
			return nil, err
		}
		out = append(out, kvs...)
		if len(out) >= limit {
			clear(out[limit:])
			return out[:limit], nil
		}
		if !hasMore {
			return out, nil
		}
		if reverse {
			scanEnd = boundary
		} else {
			scanStart = exclusiveScanStartAfter(boundary)
		}
	}
	return out, nil
}

func (s *ShardStore) scanRouteWithStagedVisibilityPage(
	ctx context.Context,
	reader stagedScanReader,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
) ([]*store.KVPair, []byte, bool, error) {
	stagedStart, stagedEnd := stagedVisibilityScanBounds(route.MigrationJobID, start, end)
	window := stagedVisibilityCandidateWindow(limit)
	for {
		// Staged before live, for the reason on getAtWithStagedVisibility:
		// promotion only moves rows staged -> live, so reading the shrinking
		// side first keeps a key that is mid-promotion visible to one of the
		// two scans.
		stagedKVs, err := scanVisibleCandidates(ctx, reader, stagedStart, stagedEnd, window, ts, reverse)
		if err != nil {
			return nil, nil, false, err
		}
		liveKVs, err := scanVisibleCandidates(ctx, reader, start, end, window, ts, reverse)
		if err != nil {
			return nil, nil, false, err
		}
		versions, err := s.latestStagedVisibilityCandidates(ctx, reader, route, liveKVs, stagedKVs, ts)
		if err != nil {
			return nil, nil, false, err
		}
		out := visibleLogicalKVs(versions, ts, reverse, reverseKeyRowsOnly(ctx))
		out = filterRouteScanKVs(out, route.Start, route.End)
		liveExhausted := len(liveKVs) < window
		stagedExhausted := len(stagedKVs) < window
		boundary, hasBoundary := stagedVisibilityCandidateBoundary(liveKVs, stagedKVs, liveExhausted, stagedExhausted, reverse)
		exhausted := liveExhausted && stagedExhausted
		out = stagedVisibilityKVsWithinPageBoundary(out, boundary, hasBoundary, exhausted, reverse)
		if len(out) >= limit {
			clear(out[limit:])
			return out[:limit], boundary, !exhausted && hasBoundary, nil
		}
		if exhausted {
			return out, nil, false, nil
		}
		nextWindow := nextStagedVisibilityCandidateWindow(window)
		if nextWindow == window {
			return out, boundary, hasBoundary, nil
		}
		window = nextWindow
	}
}

func stagedVisibilityKVsWithinPageBoundary(kvs []*store.KVPair, boundary []byte, hasBoundary bool, exhausted bool, reverse bool) []*store.KVPair {
	if exhausted || !hasBoundary {
		return kvs
	}
	return stagedVisibilityKVsWithinBoundary(kvs, boundary, reverse)
}

func stagedVisibilityKVsWithinBoundary(kvs []*store.KVPair, boundary []byte, reverse bool) []*store.KVPair {
	if len(boundary) == 0 {
		return kvs
	}
	n := 0
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		cmp := bytes.Compare(kvp.Key, boundary)
		if (!reverse && cmp <= 0) || (reverse && cmp >= 0) {
			kvs[n] = kvp
			n++
		}
	}
	clear(kvs[n:])
	return kvs[:n]
}

func stagedVisibilityCandidateBoundary(liveKVs []*store.KVPair, stagedKVs []*store.KVPair, liveExhausted bool, stagedExhausted bool, reverse bool) ([]byte, bool) {
	liveBoundary := stagedVisibilityBoundary{reverse: reverse}
	for _, kvp := range liveKVs {
		if kvp == nil {
			continue
		}
		if isMigrationStagedDataKey(kvp.Key) {
			continue
		}
		liveBoundary.visit(kvp.Key)
	}
	stagedBoundary := stagedVisibilityBoundary{reverse: reverse}
	for _, kvp := range stagedKVs {
		rawKey, stagedOK := stagedVisibilityRawCandidateKey(kvp)
		if !stagedOK {
			continue
		}
		stagedBoundary.visit(rawKey)
	}
	return mergeStagedVisibilityBoundaries(liveBoundary, stagedBoundary, liveExhausted, stagedExhausted, reverse)
}

func mergeStagedVisibilityBoundaries(live stagedVisibilityBoundary, staged stagedVisibilityBoundary, liveExhausted bool, stagedExhausted bool, reverse bool) ([]byte, bool) {
	if !live.ok {
		return staged.key, staged.ok
	}
	if !staged.ok {
		return live.key, live.ok
	}
	if !liveExhausted && !stagedExhausted {
		return nearerStagedVisibilityBoundary(live.key, staged.key, reverse), true
	}
	if liveExhausted && stagedExhausted {
		return fartherStagedVisibilityBoundary(live.key, staged.key, reverse), true
	}
	if liveExhausted {
		return staged.key, true
	}
	return live.key, true
}

func nearerStagedVisibilityBoundary(a []byte, b []byte, reverse bool) []byte {
	cmp := bytes.Compare(a, b)
	if (!reverse && cmp <= 0) || (reverse && cmp >= 0) {
		return a
	}
	return b
}

func fartherStagedVisibilityBoundary(a []byte, b []byte, reverse bool) []byte {
	cmp := bytes.Compare(a, b)
	if (!reverse && cmp >= 0) || (reverse && cmp <= 0) {
		return a
	}
	return b
}

type stagedVisibilityBoundary struct {
	key     []byte
	ok      bool
	reverse bool
}

func (b *stagedVisibilityBoundary) visit(key []byte) {
	if !b.ok {
		b.key = bytes.Clone(key)
		b.ok = true
		return
	}
	cmp := bytes.Compare(key, b.key)
	if (!b.reverse && cmp > 0) || (b.reverse && cmp < 0) {
		b.key = bytes.Clone(key)
	}
}

func stagedVisibilityRawCandidateKey(kvp *store.KVPair) ([]byte, bool) {
	if kvp == nil {
		return nil, false
	}
	_, rawKey, ok := distribution.MigrationStagedDataKeyParts(kvp.Key)
	return rawKey, ok
}

func exclusiveScanStartAfter(key []byte) []byte {
	if key == nil {
		return nil
	}
	out := bytes.Clone(key)
	return append(out, 0)
}

func stagedVisibilityCandidateWindow(limit int) int {
	if limit <= 0 {
		return 0
	}
	if limit > stagedVisibilityMaxCandidateWindow {
		return stagedVisibilityMaxCandidateWindow
	}
	return limit
}

func nextStagedVisibilityCandidateWindow(window int) int {
	if window >= stagedVisibilityMaxCandidateWindow {
		return window
	}
	next := window * stagedVisibilityWindowGrowthFactor
	if next < window || next > stagedVisibilityMaxCandidateWindow {
		return stagedVisibilityMaxCandidateWindow
	}
	return next
}

// stagedVisibilityCandidateScanBudget bounds the range export that resolves a
// staged-visibility page's candidate keys in one pass.
//
// The export spans from the smallest candidate through the largest and filters
// for the candidate set, so with no budget it scans and decodes every version
// in between -- tombstoned keys and dense MVCC history included -- even though
// at most stagedVisibilityMaxCandidateWindow exact keys are wanted. A route
// whose visible rows are sparse could therefore make an ordinary scan page
// consume unbounded I/O on the serving leader.
//
// With the budget the range pass stays the fast path for the dense case, where
// the candidates sit close together, and a page that would have run away instead
// falls back to one exact-key probe per unresolved candidate -- bounded by the
// candidate count, which the caller already bounds.
const stagedVisibilityCandidateScanBudget = 1 << 20

func scanVisibleCandidates(ctx context.Context, st stagedScanReader, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	if limit <= 0 {
		return []*store.KVPair{}, nil
	}
	if reverse {
		if view, ok := st.(store.ScanView); ok {
			return scanPageInView(ctx, view, start, end, limit, ts, true)
		}
		backend, ok := st.(store.MVCCStore)
		if !ok {
			return nil, store.ErrNotSupported
		}
		return localReverseScanRows(ctx, backend, start, end, limit, ts)
	}
	kvs, err := st.ScanAt(ctx, start, end, limit, ts)
	return kvs, errors.WithStack(err)
}

func (s *ShardStore) latestStagedVisibilityCandidates(
	ctx context.Context,
	st versionExporter,
	route distribution.Route,
	liveKVs []*store.KVPair,
	stagedKVs []*store.KVPair,
	ts uint64,
) (map[string]store.MVCCVersion, error) {
	keys := stagedVisibilityCandidateKeys(liveKVs, stagedKVs)
	stagedKeys := make([][]byte, 0, len(keys))
	for _, key := range keys {
		stagedKeys = append(stagedKeys, distribution.MigrationStagedDataKey(route.MigrationJobID, key))
	}
	// Staged before live: same promotion ordering as the point read.
	stagedVersions, err := latestCandidateVersionsAt(ctx, st, stagedKeys, ts)
	if err != nil {
		return nil, err
	}
	liveVersions, err := latestCandidateVersionsAt(ctx, st, keys, ts)
	if err != nil {
		return nil, err
	}
	out := make(map[string]store.MVCCVersion, len(keys))
	for _, key := range keys {
		live, liveOK := liveVersions[string(key)]
		stagedKey := distribution.MigrationStagedDataKey(route.MigrationJobID, key)
		staged, stagedOK := stagedVersions[string(stagedKey)]
		if stagedOK {
			staged.Key = bytes.Clone(key)
		}
		if winner, ok := newerMigrationVersion(live, liveOK, staged, stagedOK); ok {
			out[string(key)] = winner
		}
	}
	return out, nil
}

func latestCandidateVersionsAt(ctx context.Context, st versionExporter, keys [][]byte, ts uint64) (map[string]store.MVCCVersion, error) {
	if len(keys) == 0 {
		return map[string]store.MVCCVersion{}, nil
	}
	candidates := make(map[string]struct{}, len(keys))
	sortedKeys := make([][]byte, 0, len(keys))
	for _, key := range keys {
		id := string(key)
		if _, exists := candidates[id]; exists {
			continue
		}
		candidates[id] = struct{}{}
		sortedKeys = append(sortedKeys, key)
	}
	sort.Slice(sortedKeys, func(i, j int) bool {
		return bytes.Compare(sortedKeys[i], sortedKeys[j]) < 0
	})
	accepted := make(map[string]struct{}, len(sortedKeys))
	result, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
		StartKey:             sortedKeys[0],
		EndKey:               prefixScanEnd(sortedKeys[len(sortedKeys)-1]),
		MaxCommitTSInclusive: ts,
		MaxVersions:          len(sortedKeys),
		MaxBytes:             ^uint64(0),
		MaxScannedBytes:      stagedVisibilityCandidateScanBudget,
		AcceptKey: func(key []byte) bool {
			_, ok := candidates[string(key)]
			return ok
		},
		AcceptVersion: func(key []byte, _ []byte) bool {
			id := string(key)
			if _, ok := accepted[id]; ok {
				return false
			}
			accepted[id] = struct{}{}
			return true
		},
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	out := make(map[string]store.MVCCVersion, len(sortedKeys))
	for _, version := range result.Versions {
		out[string(version.Key)] = version
	}
	if result.Done {
		// The export walked the whole enclosing range, so a candidate missing
		// from the result has no visible version.
		return out, nil
	}
	return probeRemainingCandidateVersionsAt(ctx, st, sortedKeys, out, ts)
}

// probeRemainingCandidateVersionsAt resolves the candidates the bounded range
// export did not reach, one exact-key probe each.
func probeRemainingCandidateVersionsAt(
	ctx context.Context,
	st versionExporter,
	sortedKeys [][]byte,
	out map[string]store.MVCCVersion,
	ts uint64,
) (map[string]store.MVCCVersion, error) {
	for _, key := range sortedKeys {
		if _, ok := out[string(key)]; ok {
			continue
		}
		version, found, err := latestMVCCVersionAt(ctx, st, key, ts)
		if err != nil {
			return nil, err
		}
		if found {
			out[string(key)] = version
		}
	}
	return out, nil
}

func stagedVisibilityCandidateKeys(liveKVs []*store.KVPair, stagedKVs []*store.KVPair) [][]byte {
	seen := make(map[string][]byte, len(liveKVs)+len(stagedKVs))
	for _, kvp := range liveKVs {
		if kvp == nil {
			continue
		}
		if isMigrationStagedDataKey(kvp.Key) {
			continue
		}
		seen[string(kvp.Key)] = bytes.Clone(kvp.Key)
	}
	for _, kvp := range stagedKVs {
		if kvp == nil {
			continue
		}
		_, rawKey, ok := distribution.MigrationStagedDataKeyParts(kvp.Key)
		if !ok {
			continue
		}
		seen[string(rawKey)] = bytes.Clone(rawKey)
	}
	out := make([][]byte, 0, len(seen))
	for _, key := range seen {
		out = append(out, key)
	}
	return out
}

func isMigrationStagedDataKey(key []byte) bool {
	_, _, ok := distribution.MigrationStagedDataKeyParts(key)
	return ok
}

func stagedVisibilityScanBounds(jobID uint64, start []byte, end []byte) ([]byte, []byte) {
	prefix := distribution.MigrationStagedDataKeyPrefix(jobID)
	scanStart := prefix
	if len(start) > 0 {
		scanStart = distribution.MigrationStagedDataKey(jobID, start)
	}
	scanEnd := prefixScanEnd(prefix)
	if len(end) > 0 {
		scanEnd = distribution.MigrationStagedDataKey(jobID, end)
	}
	return scanStart, scanEnd
}

func visibleLogicalKVs(versions map[string]store.MVCCVersion, ts uint64, reverse bool, keysOnly bool) []*store.KVPair {
	out := make([]*store.KVPair, 0, len(versions))
	for _, version := range versions {
		if !migrationVersionVisible(version, ts) {
			continue
		}
		row := &store.KVPair{Key: bytes.Clone(version.Key)}
		if !keysOnly {
			row.Value = bytes.Clone(version.Value)
		}
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool {
		cmp := bytes.Compare(out[i].Key, out[j].Key)
		if reverse {
			return cmp > 0
		}
		return cmp < 0
	})
	return out
}

func (s *ShardStore) scanRouteAtLeaderRouteFilter(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	start []byte,
	end []byte,
	limit int,
	visibleLimit int,
	ts uint64,
	reverse bool,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, []*store.KVPair, error) {
	var filteredKVs, lockKVs []*store.KVPair
	kvs, err := s.readLeaderScanPage(ctx, g, route, start, end, limit, ts, reverse, func(rows []*store.KVPair, reader store.ScanReader) error {
		filteredKVs = filterRouteScanKVs(rows, routeStart, routeEnd)
		lockStart, lockEnd := scanRouteFilteredLockBounds(rows, filteredKVs, start, end, limit, visibleLimit, reverse)
		var err error
		lockKVs, err = scanTxnLockRangeFromWithRouteFilter(ctx, reader, lockStart, lockEnd, ts, visibleLimit, routeStart, routeEnd)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	resolved, err := s.resolveScanLocks(ctx, g, route, filteredKVs, lockKVs, ts)
	if err == nil {
		sort.Slice(resolved, func(i, j int) bool {
			if reverse {
				return bytes.Compare(resolved[i].Key, resolved[j].Key) > 0
			}
			return bytes.Compare(resolved[i].Key, resolved[j].Key) < 0
		})
	}
	return resolved, kvs, err
}

func filterRouteScanKVs(kvs []*store.KVPair, routeStart []byte, routeEnd []byte) []*store.KVPair {
	if len(kvs) == 0 {
		return kvs
	}
	out := make([]*store.KVPair, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil || !routePairInScanBounds(kvp, routeStart, routeEnd) {
			continue
		}
		out = append(out, kvp)
	}
	return out
}

func scanLockBoundsForKVs(kvs []*store.KVPair, scanStart []byte, scanEnd []byte, limit int) ([]byte, []byte) {
	return scanLockBoundsForKVsDirection(kvs, scanStart, scanEnd, limit, false)
}

func scanLockBoundsForKVsDirection(kvs []*store.KVPair, scanStart []byte, scanEnd []byte, limit int, reverse bool) ([]byte, []byte) {
	if len(kvs) < limit {
		return scanStart, scanEnd
	}
	firstUserKey, lastUserKey, ok := observedScanUserBounds(kvs)
	if ok {
		if reverse {
			if len(scanStart) == 0 || bytes.Compare(firstUserKey, scanStart) > 0 {
				scanStart = firstUserKey
			}
			return scanStart, scanEnd
		}
		return scanStart, boundScanEnd(scanEnd, nextScanCursor(lastUserKey))
	}
	if reverse {
		return scanStart, scanEnd
	}
	if lastKey := lastKVKey(kvs); lastKey != nil {
		return scanStart, boundScanEnd(scanEnd, nextScanCursor(lastKey))
	}
	return scanStart, scanEnd
}

func boundScanEnd(scanEnd []byte, bound []byte) []byte {
	if scanEnd == nil || bytes.Compare(bound, scanEnd) < 0 {
		return bound
	}
	return scanEnd
}

func observedScanUserBounds(kvs []*store.KVPair) ([]byte, []byte, bool) {
	var minKey []byte
	var maxKey []byte
	seen := false
	for _, kvp := range kvs {
		userKey, ok := scanUserKey(kvp)
		if !ok {
			continue
		}
		if !seen || bytes.Compare(userKey, minKey) < 0 {
			minKey = userKey
		}
		if !seen || bytes.Compare(userKey, maxKey) > 0 {
			maxKey = userKey
		}
		seen = true
	}
	if !seen {
		return nil, nil, false
	}
	return minKey, maxKey, true
}

func scanUserKey(kvp *store.KVPair) ([]byte, bool) {
	if kvp == nil || kvp.Key == nil {
		return nil, false
	}
	if isMigrationStagedDataKey(kvp.Key) {
		return nil, false
	}
	if !isTxnInternalKey(kvp.Key) {
		return kvp.Key, true
	}
	return txnUserKeyFromLockKey(kvp.Key)
}

func mergeAndTrimScanResultsWithOptions(out []*store.KVPair, kvs []*store.KVPair, limit int, reverse bool, dedupeByKey bool) []*store.KVPair {
	return mergeAndTrimScanResults(out, kvs, limit, reverse, dedupeByKey, false)
}

func mergeAndTrimScanResults(out, kvs []*store.KVPair, limit int, reverse, dedupeByKey, matchGroup bool) []*store.KVPair {
	if len(kvs) == 0 {
		return out
	}
	if dedupeByKey || matchGroup {
		out = appendReplacingScanKVs(out, kvs, matchGroup)
	} else {
		out = append(out, kvs...)
	}
	return sortAndLimitScanResults(out, limit, reverse)
}

func sortAndLimitScanResults(out []*store.KVPair, limit int, reverse bool) []*store.KVPair {
	sort.Slice(out, func(i, j int) bool {
		cmp := bytes.Compare(out[i].Key, out[j].Key)
		if reverse {
			return cmp > 0
		}
		return cmp < 0
	})
	if len(out) <= limit {
		return out
	}
	clear(out[limit:])
	return out[:limit]
}

func dedupeSortedScanResults(kvs []*store.KVPair) []*store.KVPair {
	write := 0
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		if write > 0 && bytes.Equal(kvs[write-1].Key, kvp.Key) {
			continue
		}
		kvs[write] = kvp
		write++
	}
	clear(kvs[write:])
	return kvs[:write]
}

func mergeAndTrimScanKeys(out [][]byte, keys [][]byte, limit int) [][]byte {
	if len(keys) == 0 {
		return out
	}
	out = append(out, keys...)
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	write := 0
	for _, key := range out {
		if key == nil {
			continue
		}
		if write > 0 && bytes.Equal(out[write-1], key) {
			continue
		}
		out[write] = key
		write++
	}
	clear(out[write:])
	out = out[:write]
	if len(out) <= limit {
		return out
	}
	clear(out[limit:])
	return out[:limit]
}

func mergeAndTrimReverseScanResults(out []*store.KVPair, kvs []*store.KVPair, limit int) []*store.KVPair {
	return mergeAndTrimScanResultsWithOptions(out, kvs, limit, true, false)
}

func appendReplacingScanKVs(out, kvs []*store.KVPair, matchGroup bool) []*store.KVPair {
	type identity struct {
		raw   string
		group uint64
	}
	keyFor := func(row *store.KVPair) identity {
		key := identity{raw: string(row.Key)}
		if matchGroup {
			key.group = row.RouteGroupID
		}
		return key
	}
	indexByKey := make(map[identity]int, len(out)+len(kvs))
	for i, kvp := range out {
		if kvp == nil {
			continue
		}
		indexByKey[keyFor(kvp)] = i
	}
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		key := keyFor(kvp)
		if idx, ok := indexByKey[key]; ok {
			out[idx] = kvp
			continue
		}
		indexByKey[key] = len(out)
		out = append(out, kvp)
	}
	return out
}

func kvPairsFromKeys(keys [][]byte) []*store.KVPair {
	kvs := make([]*store.KVPair, 0, len(keys))
	for _, key := range keys {
		if key == nil {
			continue
		}
		kvs = append(kvs, &store.KVPair{Key: key})
	}
	return kvs
}

func keysFromKVs(kvs []*store.KVPair) [][]byte {
	keys := make([][]byte, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil || kvp.Key == nil {
			continue
		}
		keys = append(keys, kvp.Key)
	}
	return keys
}

func lastKVKey(kvs []*store.KVPair) []byte {
	for i := len(kvs) - 1; i >= 0; i-- {
		if kvs[i] == nil || kvs[i].Key == nil {
			continue
		}
		return kvs[i].Key
	}
	return nil
}

func filterScanInternalKeys(keys [][]byte) [][]byte {
	if len(keys) == 0 {
		return keys
	}
	out := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if key == nil || isScanInternalKey(key) {
			continue
		}
		out = append(out, key)
	}
	return out
}

func (s *ShardStore) groupForID(groupID uint64) (*ShardGroup, bool) {
	g, ok := s.groups[groupID]
	return g, ok
}

func clampScanStart(start []byte, routeStart []byte) []byte {
	if start == nil {
		return routeStart
	}
	if bytes.Compare(start, routeStart) < 0 {
		return routeStart
	}
	return start
}

func clampScanEnd(end []byte, routeEnd []byte) []byte {
	if routeEnd == nil {
		return end
	}
	if end == nil {
		return routeEnd
	}
	if bytes.Compare(end, routeEnd) > 0 {
		return routeEnd
	}
	return end
}

func (s *ShardStore) PutAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g == nil || g.Store == nil {
		return store.ErrNotSupported
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return err
	}
	if err := ensureRouteWriteTimestampFloor(route, key, commitTS); err != nil {
		return err
	}
	if err := s.ensureS3BucketAuxiliaryWriteTimestampFloor(key, commitTS); err != nil {
		return err
	}
	return errors.WithStack(g.Store.PutAt(ctx, key, value, commitTS, expireAt))
}

func (s *ShardStore) DeleteAt(ctx context.Context, key []byte, commitTS uint64) error {
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g == nil || g.Store == nil {
		return store.ErrNotSupported
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return err
	}
	if err := ensureRouteWriteTimestampFloor(route, key, commitTS); err != nil {
		return err
	}
	if err := s.ensureS3BucketAuxiliaryWriteTimestampFloor(key, commitTS); err != nil {
		return err
	}
	return errors.WithStack(g.Store.DeleteAt(ctx, key, commitTS))
}

func (s *ShardStore) PutWithTTLAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g == nil || g.Store == nil {
		return store.ErrNotSupported
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return err
	}
	if err := ensureRouteWriteTimestampFloor(route, key, commitTS); err != nil {
		return err
	}
	if err := s.ensureS3BucketAuxiliaryWriteTimestampFloor(key, commitTS); err != nil {
		return err
	}
	return errors.WithStack(g.Store.PutWithTTLAt(ctx, key, value, commitTS, expireAt))
}

func (s *ShardStore) ExpireAt(ctx context.Context, key []byte, expireAt uint64, commitTS uint64) error {
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g == nil || g.Store == nil {
		return store.ErrNotSupported
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return err
	}
	if err := ensureRouteWriteTimestampFloor(route, key, commitTS); err != nil {
		return err
	}
	if err := s.ensureS3BucketAuxiliaryWriteTimestampFloor(key, commitTS); err != nil {
		return err
	}
	if routeHasStagedVisibility(route) {
		return s.expireStagedVisibleAt(ctx, g, route, key, expireAt, commitTS)
	}
	return errors.WithStack(g.Store.ExpireAt(ctx, key, expireAt, commitTS))
}

// expireStagedVisibleAt applies an expiration to the version visible through
// the staged/live merge.
//
// Between cutover and promotion a key can be visible through its staged alias
// while the live key is missing, older, or tombstoned by a newer staged delete.
// Resolve the staged/live winner before writing the expiration, then record the
// result as a live MVCC version, which is where every other post-cutover write
// goes.
func (s *ShardStore) expireStagedVisibleAt(
	ctx context.Context,
	g *ShardGroup,
	route distribution.Route,
	key []byte,
	expireAt uint64,
	commitTS uint64,
) error {
	// Staged before live. Reading live first lets a promotion land in between
	// and leave the staged probe empty, so the older live payload would be
	// copied into a fresh version at commitTS -- a permanent rollback of the
	// value rather than a TTL on the current one.
	stagedKey := distribution.MigrationStagedDataKey(route.MigrationJobID, key)
	staged, stagedOK, err := latestMVCCVersionAt(ctx, g.Store, stagedKey, commitTS)
	if err != nil {
		return err
	}
	live, liveOK, err := latestMVCCVersionAt(ctx, g.Store, key, commitTS)
	if err != nil {
		return err
	}
	if stagedOK {
		staged.Key = bytes.Clone(key)
	}
	winner, ok := newerMigrationVersion(live, liveOK, staged, stagedOK)
	if !ok || !migrationVersionVisible(winner, commitTS) {
		return store.ErrKeyNotFound
	}
	return errors.WithStack(g.Store.PutWithTTLAt(ctx, key, winner.Value, commitTS, expireAt))
}

func (s *ShardStore) LatestCommitTS(ctx context.Context, key []byte) (uint64, bool, error) {
	return s.LatestCommitTSWithReadFence(ctx, key, 0)
}

func (s *ShardStore) LatestCommitTSWithReadFence(ctx context.Context, key []byte, readRouteVersion uint64) (uint64, bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return 0, false, err
	}
	route, g, routeVersion, ok := s.routeAndGroupForKeyWithVersion(key)
	readRouteVersion = max(readRouteVersion, routeVersion)
	if !ok || g.Store == nil {
		return 0, false, nil
	}

	if engineForGroup(g) == nil {
		ts, exists, err := s.localLatestCommitTS(ctx, g, route, key)
		if err != nil {
			return 0, false, errors.WithStack(err)
		}
		return ts, exists, nil
	}

	// Avoid returning a stale watermark when our local raft instance is a
	// deposed leader. Lease-aware: on lease hit we skip the read-index
	// round-trip (same rationale as isLinearizableRaftLeader).
	if engine := engineForGroup(g); isLeaderEngine(engine) {
		if _, err := leaseReadEngineCtx(ctx, engine); err == nil {
			ts, exists, err := s.localLatestCommitTS(ctx, g, route, key)
			if err != nil {
				return 0, false, errors.WithStack(err)
			}
			return ts, exists, nil
		}
	}

	if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
		return 0, false, err
	}
	return s.proxyLatestCommitTS(ctx, g, key, readRouteVersion)
}

func (s *ShardStore) LatestCommitTSGroupWithReadFence(ctx context.Context, key []byte, groupID uint64, readRouteVersion uint64) (uint64, bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if groupID == 0 {
		return s.LatestCommitTSWithReadFence(ctx, key, readRouteVersion)
	}
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return 0, false, err
	}
	g, ok := s.groupForID(groupID)
	if !ok || g.Store == nil {
		return 0, false, nil
	}
	route, _, err := s.routeForExplicitGroupKey(groupID, key)
	if err != nil {
		return 0, false, err
	}

	if engineForGroup(g) == nil {
		ts, exists, err := s.localLatestCommitTS(ctx, g, route, key)
		return ts, exists, errors.WithStack(err)
	}

	if engine := engineForGroup(g); isLeaderEngine(engine) {
		if _, err := leaseReadEngineCtx(ctx, engine); err == nil {
			ts, exists, err := s.localLatestCommitTS(ctx, g, route, key)
			return ts, exists, errors.WithStack(err)
		}
	}

	if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
		return 0, false, err
	}
	return s.proxyLatestCommitTSGroup(ctx, g, key, groupID, readRouteVersion)
}

func (s *ShardStore) VersionsExistAtOrBeforeGroupWithReadFence(ctx context.Context, keys [][]byte, groupID uint64, ts uint64, readRouteVersion uint64) ([]bool, bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	if groupID == 0 {
		return s.versionsExistAtOrBeforeWithReadFence(ctx, keys, ts, readRouteVersion)
	}
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, false, err
	}
	out := make([]bool, len(keys))
	for _, batch := range s.explicitPresenceBatches(groupID, keys) {
		visible, answered, err := s.routeHasVersionsAtOrBefore(ctx, batch.route, batch.keys, ts)
		if err != nil || !answered {
			return nil, answered, err
		}
		for i, pos := range batch.positions {
			out[pos] = visible[i]
		}
	}
	return out, true, nil
}

type explicitPresenceBatch struct {
	route     distribution.Route
	keys      [][]byte
	positions []int
}

func (s *ShardStore) explicitPresenceBatches(groupID uint64, keys [][]byte) []*explicitPresenceBatch {
	resolve := s.explicitPresenceRoute
	if s.engine != nil {
		if snap, ok := s.engine.Current(); ok {
			resolve = func(group uint64, key []byte) distribution.Route {
				return explicitPresenceRouteAt(snap, group, key)
			}
		}
	}
	var batches []*explicitPresenceBatch
	byRoute := make(map[uint64]*explicitPresenceBatch)
	for i, key := range keys {
		route := resolve(groupID, key)
		batch := byRoute[route.RouteID]
		if batch == nil {
			batch = &explicitPresenceBatch{route: route}
			batches = append(batches, batch)
			byRoute[route.RouteID] = batch
		}
		batch.keys = append(batch.keys, key)
		batch.positions = append(batch.positions, i)
	}
	return batches
}

func explicitPresenceRouteAt(snap distribution.RouteHistorySnapshot, group uint64, key []byte) distribution.Route {
	if start, end, auxiliary := s3BucketAuxiliaryRouteRange(key); auxiliary {
		return explicitS3PresenceRouteAt(snap, group, key, start, end)
	}
	if primary, ok := snap.RouteOf(routeKey(key)); ok {
		if primary.GroupID == group {
			return primary
		}
		if legacy := legacyPointRouteKey(key); legacy != nil {
			if route, found := snap.RouteOf(legacy); found && route.GroupID == group {
				return route
			}
		}
	}
	return distribution.Route{GroupID: group}
}

func explicitS3PresenceRouteAt(snap distribution.RouteHistorySnapshot, group uint64, key, start, end []byte) distribution.Route {
	owner, found := snap.RouteOf(start)
	if !found {
		owner, found = s3BucketAuxiliaryOwnerRouteFromRange(start, end, snap.IntersectingRoutes(start, end))
	}
	if found && owner.GroupID == group {
		return owner
	}
	if route, ok := snap.RouteOf(routeKey(key)); ok && route.GroupID == group {
		return route
	}
	return distribution.Route{GroupID: group}
}

func (s *ShardStore) versionsExistAtOrBeforeWithReadFence(ctx context.Context, keys [][]byte, ts uint64, readRouteVersion uint64) ([]bool, bool, error) {
	ctx = migrationServingReadContext(ctx, readRouteVersion)
	out := make([]bool, len(keys))
	if err := s.awaitReadRouteVersion(ctx, readRouteVersion); err != nil {
		return nil, false, err
	}
	for i, key := range keys {
		route, _, _, ok := s.routeAndGroupForKeyWithVersion(key)
		if !ok {
			continue
		}
		exists, answered, err := s.routeHasVersionsAtOrBefore(ctx, route, [][]byte{key}, ts)
		if err != nil || !answered {
			return out, answered, err
		}
		out[i] = exists[0]
	}
	return out, true, nil
}

func (s *ShardStore) localLatestCommitTS(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte) (uint64, bool, error) {
	route, err := s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return 0, false, err
	}
	if g.generationRoute(ctx, route) {
		binding, metadata, err := g.generationFor(ctx, route, key, nextScanCursor(key))
		if err != nil {
			return 0, false, err
		}
		ts, exists, err := binding.LatestConflictCommitTS(ctx, metadata, key)
		return ts, exists, errors.WithStack(err)
	}
	if !routeHasStagedVisibility(route) {
		liveTS, liveExists, err := g.Store.LatestCommitTS(ctx, key)
		return liveTS, liveExists, errors.WithStack(err)
	}
	return latestStagedCommitTS(ctx, g, route, key)
}

func latestStagedCommitTS(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte) (uint64, bool, error) {
	// Staged before live: same promotion ordering as every other pair of
	// probes across the two namespaces.
	stagedTS, stagedExists, err := g.Store.LatestCommitTS(ctx, distribution.MigrationStagedDataKey(route.MigrationJobID, key))
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	liveTS, liveExists, err := g.Store.LatestCommitTS(ctx, key)
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	switch {
	case !liveExists:
		return stagedTS, stagedExists, nil
	case !stagedExists:
		return liveTS, true, nil
	case stagedTS >= liveTS:
		return stagedTS, true, nil
	default:
		return liveTS, true, nil
	}
}

func (s *ShardStore) proxyLatestCommitTS(ctx context.Context, g *ShardGroup, key []byte, readRouteVersion uint64) (uint64, bool, error) {
	engine := engineForGroup(g)
	if engine == nil {
		return 0, false, nil
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return 0, false, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return 0, false, err
	}

	ctx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	cli := pb.NewRawKVClient(conn)
	resp, err := cli.RawLatestCommitTS(ctx, &pb.RawLatestCommitTSRequest{Key: key, ReadRouteVersion: readRouteVersion})
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	return resp.Ts, resp.Exists, nil
}

func (s *ShardStore) proxyLatestCommitTSGroup(ctx context.Context, g *ShardGroup, key []byte, groupID uint64, readRouteVersion uint64) (uint64, bool, error) {
	engine := engineForGroup(g)
	if engine == nil {
		return 0, false, nil
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return 0, false, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return 0, false, err
	}

	ctx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	cli := pb.NewRawKVClient(conn)
	resp, err := cli.RawLatestCommitTS(ctx, &pb.RawLatestCommitTSRequest{
		Key:              key,
		GroupId:          groupID,
		ReadRouteVersion: readRouteVersion,
	})
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	return resp.Ts, resp.Exists, nil
}

func (s *ShardStore) maybeResolveTxnLock(ctx context.Context, g *ShardGroup, key []byte, readTS uint64) error {
	lock, ok, err := loadTxnLockAt(ctx, g, key, readTS)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	return s.resolveTxnLockForKey(ctx, g, key, lock)
}

func loadTxnLockAt(ctx context.Context, g *ShardGroup, key []byte, ts uint64) (txnLock, bool, error) {
	if g == nil || g.Store == nil {
		return txnLock{}, false, nil
	}
	// Only consider locks visible at the provided read timestamp.
	lockBytes, err := g.Store.GetAt(ctx, txnLockKey(key), ts)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return txnLock{}, false, nil
		}
		return txnLock{}, false, errors.WithStack(err)
	}
	lock, err := decodeTxnLock(lockBytes)
	if err != nil {
		return txnLock{}, false, errors.WithStack(err)
	}
	return lock, true, nil
}

func (s *ShardStore) resolveTxnLockForKey(ctx context.Context, g *ShardGroup, key []byte, lock txnLock) error {
	// Check primary transaction status to decide commit/rollback.
	status, commitTS, err := s.primaryTxnStatus(ctx, lock)
	if err != nil {
		return err
	}
	switch status {
	case txnStatusCommitted:
		return applyTxnResolution(ctx, g, pb.Phase_COMMIT, lock.StartTS, commitTS, lock.PrimaryKey, [][]byte{key})
	case txnStatusRolledBack:
		abortTS := abortTSFrom(lock.StartTS, commitTS)
		if abortTS <= lock.StartTS {
			// Defensive check: While uint64 overflow is not expected in normal operation,
			// this handles the edge case where startTS==^uint64(0) or a bug causes overflow.
			// Prevents violating the FSM invariant resolveTS > startTS (fsm.go:258).
			return NewTxnLockedErrorWithDetail(key, "timestamp overflow")
		}
		return applyTxnResolution(ctx, g, pb.Phase_ABORT, lock.StartTS, abortTS, lock.PrimaryKey, [][]byte{key})
	case txnStatusPending:
		return NewTxnLockedError(key)
	default:
		return errors.Wrapf(ErrTxnInvalidMeta, "unknown txn status for key %s", string(key))
	}
}

type scanItem struct {
	kvp    *store.KVPair
	skip   bool
	locked bool
}

type lockTxnKey struct {
	startTS uint64
	primary string
}

type lockTxnStatus struct {
	status   txnStatus
	commitTS uint64
}

type lockResolutionBatch struct {
	phase      pb.Phase
	startTS    uint64
	resolveTS  uint64
	primaryKey []byte
	keys       [][]byte
	seen       map[string]struct{}
}

type scanLockPlan struct {
	items             []scanItem
	itemIndex         map[string]int
	statusCache       map[lockTxnKey]lockTxnStatus
	resolutionBatches map[lockTxnKey]*lockResolutionBatch
	batchOrder        []lockTxnKey
	cleanupNow        uint64
}

func newScanLockPlan(size int) *scanLockPlan {
	return &scanLockPlan{
		items:             make([]scanItem, 0, size),
		itemIndex:         make(map[string]int, size),
		statusCache:       make(map[lockTxnKey]lockTxnStatus),
		resolutionBatches: make(map[lockTxnKey]*lockResolutionBatch),
		batchOrder:        make([]lockTxnKey, 0),
		cleanupNow:        hlcWallNow(),
	}
}

func (s *ShardStore) resolveScanLocks(ctx context.Context, g *ShardGroup, route distribution.Route, kvs []*store.KVPair, lockKVs []*store.KVPair, ts uint64) ([]*store.KVPair, error) {
	if len(kvs) == 0 && len(lockKVs) == 0 {
		return kvs, nil
	}
	if g == nil || g.Store == nil {
		return []*store.KVPair{}, nil
	}

	plan, err := s.planScanLockResolutions(ctx, g, kvs, lockKVs, ts)
	if err != nil {
		return nil, err
	}
	if err := applyScanLockResolutions(ctx, g, plan); err != nil {
		return nil, err
	}
	return s.materializeScanLockResults(ctx, g, route, ts, plan.items)
}

func (s *ShardStore) planScanLockResolutions(ctx context.Context, g *ShardGroup, kvs []*store.KVPair, lockKVs []*store.KVPair, ts uint64) (*scanLockPlan, error) {
	plan := newScanLockPlan(len(kvs) + len(lockKVs))
	for _, kvp := range lockKVs {
		if err := s.planScanLockFromLockKVP(ctx, plan, kvp); err != nil {
			return nil, err
		}
	}
	for _, kvp := range kvs {
		if err := s.planScanLockItem(ctx, g, ts, plan, kvp); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func (s *ShardStore) planScanLockFromLockKVP(ctx context.Context, plan *scanLockPlan, kvp *store.KVPair) error {
	if kvp == nil {
		return nil
	}
	userKey, ok := txnUserKeyFromLockKey(kvp.Key)
	if !ok {
		return nil
	}

	lock, err := decodeTxnLock(kvp.Value)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(lock.PrimaryKey) == 0 {
		return errors.Wrapf(ErrTxnInvalidMeta, "missing txn primary key for key %s", string(userKey))
	}

	return s.planLockedUserKey(ctx, plan, userKey, lock)
}

func (s *ShardStore) planScanLockItem(ctx context.Context, g *ShardGroup, ts uint64, plan *scanLockPlan, kvp *store.KVPair) error {
	if kvp == nil || isScanInternalKey(kvp.Key) {
		plan.items = append(plan.items, scanItem{skip: true})
		return nil
	}
	if _, exists := plan.itemIndex[string(kvp.Key)]; exists {
		return nil
	}

	lock, locked, err := loadTxnLockAt(ctx, g, kvp.Key, ts)
	if err != nil {
		return err
	}
	if !locked {
		appendScanItem(plan, kvp, false)
		return nil
	}
	return s.planLockedUserKey(ctx, plan, kvp.Key, lock)
}

func (s *ShardStore) planLockedUserKey(ctx context.Context, plan *scanLockPlan, userKey []byte, lock txnLock) error {
	if len(lock.PrimaryKey) == 0 {
		return errors.Wrapf(ErrTxnInvalidMeta, "missing txn primary key for key %s", string(userKey))
	}

	txnKey := lockTxnKey{startTS: lock.StartTS, primary: string(lock.PrimaryKey)}
	state, err := s.cachedLockTxnStatus(ctx, plan, lock, txnKey)
	if err != nil {
		return err
	}
	phase, resolveTS, err := lockResolutionForStatus(state, lock, userKey, plan.cleanupNow)
	if err != nil {
		return err
	}
	appendScanLockResolutionBatch(plan, txnKey, phase, resolveTS, lock, userKey)
	appendScanItem(plan, &store.KVPair{Key: userKey}, true)
	return nil
}

func (s *ShardStore) cachedLockTxnStatus(ctx context.Context, plan *scanLockPlan, lock txnLock, txnKey lockTxnKey) (lockTxnStatus, error) {
	if state, ok := plan.statusCache[txnKey]; ok {
		return state, nil
	}
	status, commitTS, err := s.primaryTxnStatus(ctx, lock)
	if err != nil {
		return lockTxnStatus{}, err
	}
	state := lockTxnStatus{status: status, commitTS: commitTS}
	plan.statusCache[txnKey] = state
	return state, nil
}

func lockResolutionForStatus(state lockTxnStatus, lock txnLock, key []byte, cleanupNow uint64) (pb.Phase, uint64, error) {
	switch state.status {
	case txnStatusPending:
		return pb.Phase_NONE, 0, NewTxnLockedError(key)
	case txnStatusCommitted:
		return pb.Phase_COMMIT, state.commitTS, nil
	case txnStatusRolledBack:
		abortTS := cleanupTSWithNow(lock.StartTS, cleanupNow)
		if abortTS <= lock.StartTS {
			return pb.Phase_NONE, 0, NewTxnLockedErrorWithDetail(key, "timestamp overflow")
		}
		return pb.Phase_ABORT, abortTS, nil
	default:
		return pb.Phase_NONE, 0, errors.Wrapf(ErrTxnInvalidMeta, "unknown txn status for key %s", string(key))
	}
}

func appendScanLockResolutionBatch(plan *scanLockPlan, txnKey lockTxnKey, phase pb.Phase, resolveTS uint64, lock txnLock, key []byte) {
	batch, exists := plan.resolutionBatches[txnKey]
	if !exists {
		batch = &lockResolutionBatch{
			phase:      phase,
			startTS:    lock.StartTS,
			resolveTS:  resolveTS,
			primaryKey: lock.PrimaryKey,
			keys:       make([][]byte, 0, 1),
			seen:       map[string]struct{}{},
		}
		plan.resolutionBatches[txnKey] = batch
		plan.batchOrder = append(plan.batchOrder, txnKey)
	}
	keyID := string(key)
	if _, duplicated := batch.seen[keyID]; duplicated {
		return
	}
	batch.seen[keyID] = struct{}{}
	batch.keys = append(batch.keys, key)
}

func appendScanItem(plan *scanLockPlan, kvp *store.KVPair, locked bool) {
	if kvp == nil || kvp.Key == nil {
		return
	}
	keyID := string(kvp.Key)
	if idx, exists := plan.itemIndex[keyID]; exists {
		if locked {
			plan.items[idx].locked = true
		}
		return
	}

	plan.itemIndex[keyID] = len(plan.items)
	plan.items = append(plan.items, scanItem{kvp: kvp, locked: locked})
}

func txnUserKeyFromLockKey(lockKey []byte) ([]byte, bool) {
	if !bytes.HasPrefix(lockKey, []byte(txnLockPrefix)) {
		return nil, false
	}
	return bytes.Clone(lockKey[len(txnLockPrefix):]), true
}

func scanTxnLockRangeFrom(ctx context.Context, reader store.ScanReader, start, end []byte, ts uint64, limit int) ([]*store.KVPair, error) {
	lockStart, lockEnd := txnLockScanBounds(start, end)
	return scanTxnLockPagesAt(ctx, reader, lockStart, lockEnd, ts, boundedTxnLockScanLimit(limit))
}

func scanTxnLockRangeFromWithRouteFilter(ctx context.Context, reader store.ScanReader, start []byte, end []byte, ts uint64, limit int, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	if !routeScanBoundsPresent(routeStart, routeEnd) {
		return scanTxnLockRangeFrom(ctx, reader, start, end, ts, limit)
	}

	lockStart, lockEnd := txnLockScanBounds(start, end)
	return scanTxnLockPagesAtWithRouteFilter(ctx, reader, lockStart, lockEnd, ts, boundedTxnLockScanLimit(limit), routeStart, routeEnd)
}

func scanTxnLockPagesAt(ctx context.Context, st store.ScanReader, start []byte, end []byte, ts uint64, limit int) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0, min(limit, lockPageLimit))
	cursor := start
	for {
		lockKVs, nextCursor, done, err := scanTxnLockPageAt(ctx, st, cursor, end, ts)
		if err != nil {
			return nil, err
		}
		out = append(out, lockKVs...)
		if len(out) > limit {
			return nil, errors.Wrapf(ErrTxnLocked, "scan lock budget exceeded for range [%q,%q)", string(start), string(end))
		}
		if done {
			return out, nil
		}
		cursor = nextCursor
	}
}

func scanTxnLockPagesAtWithRouteFilter(ctx context.Context, st store.ScanReader, start []byte, end []byte, ts uint64, limit int, routeStart []byte, routeEnd []byte) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0, min(limit, lockPageLimit))
	cursor := start
	scanned := 0
	rawLimit := routeFilteredRawLockScanLimit(limit)
	for {
		lockKVs, nextCursor, done, err := scanTxnLockPageAt(ctx, st, cursor, end, ts)
		if err != nil {
			return nil, err
		}
		scanned += len(lockKVs)
		for _, kvp := range lockKVs {
			if kvp == nil || !routeKeyInScanBounds(kvp.Key, routeStart, routeEnd) {
				continue
			}
			out = append(out, kvp)
			if len(out) > limit {
				return nil, errors.Wrapf(ErrTxnLocked, "scan lock budget exceeded for range [%q,%q)", string(start), string(end))
			}
		}
		if scanned >= rawLimit && !done {
			return nil, errors.Wrapf(ErrTxnLocked, "route-filtered lock scan budget exceeded for range [%q,%q)", string(start), string(end))
		}
		if done {
			return out, nil
		}
		cursor = nextCursor
	}
}

func routeFilteredRawLockScanLimit(limit int) int {
	if limit <= 0 {
		return lockPageLimit
	}
	if limit > maxRouteFilteredLockScan/routeFilteredLockScanFactor {
		return maxRouteFilteredLockScan
	}
	return limit * routeFilteredLockScanFactor
}

const lockPageLimit = 256
const maxTxnLockScanResults = 1024
const routeFilteredLockScanFactor = 8
const maxRouteFilteredLockScan = 8192

func boundedTxnLockScanLimit(limit int) int {
	if limit < lockPageLimit {
		return lockPageLimit
	}
	if limit > maxTxnLockScanResults {
		return maxTxnLockScanResults
	}
	return limit
}

func scanTxnLockPageAt(ctx context.Context, st store.ScanReader, start []byte, end []byte, ts uint64) ([]*store.KVPair, []byte, bool, error) {
	lockKVs, err := st.ScanAt(ctx, start, end, lockPageLimit, ts)
	if err != nil {
		return nil, nil, false, errors.WithStack(err)
	}
	if len(lockKVs) == 0 || len(lockKVs) < lockPageLimit {
		return lockKVs, nil, true, nil
	}

	last := lockKVs[len(lockKVs)-1]
	if last == nil || len(last.Key) == 0 {
		return lockKVs, nil, true, nil
	}

	nextCursor := nextScanCursor(last.Key)
	if end != nil && bytes.Compare(nextCursor, end) >= 0 {
		return lockKVs, nil, true, nil
	}

	return lockKVs, nextCursor, false, nil
}

func nextScanCursor(lastKey []byte) []byte {
	next := make([]byte, len(lastKey)+1)
	copy(next, lastKey)
	return next
}

func txnLockScanBounds(start []byte, end []byte) ([]byte, []byte) {
	lockStart := txnLockKey(start)
	if end != nil {
		return lockStart, txnLockKey(end)
	}
	return lockStart, prefixScanEnd([]byte(txnLockPrefix))
}

func prefixScanEnd(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	out := bytes.Clone(prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] == ^byte(0) {
			continue
		}
		out[i]++
		return out[:i+1]
	}
	return nil
}

func applyScanLockResolutions(ctx context.Context, g *ShardGroup, plan *scanLockPlan) error {
	for _, txnKey := range plan.batchOrder {
		batch := plan.resolutionBatches[txnKey]
		if err := applyTxnResolution(ctx, g, batch.phase, batch.startTS, batch.resolveTS, batch.primaryKey, batch.keys); err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardStore) materializeScanLockResults(ctx context.Context, g *ShardGroup, route distribution.Route, ts uint64, items []scanItem) ([]*store.KVPair, error) {
	out := make([]*store.KVPair, 0, len(items))
	for _, item := range items {
		if item.skip {
			continue
		}
		if !item.locked {
			out = append(out, item.kvp)
			continue
		}
		v, err := s.localGetAt(ctx, g, route, item.kvp.Key, ts)
		if err != nil {
			if errors.Is(err, store.ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		if reverseKeyRowsOnly(ctx) {
			v = nil
		}
		out = append(out, &store.KVPair{Key: item.kvp.Key, Value: v})
	}
	return out, nil
}

func filterScanInternalKVs(kvs []*store.KVPair) []*store.KVPair {
	if len(kvs) == 0 {
		return kvs
	}
	out := make([]*store.KVPair, 0, len(kvs))
	for _, kvp := range kvs {
		if kvp == nil {
			continue
		}
		if isScanInternalKey(kvp.Key) {
			continue
		}
		out = append(out, kvp)
	}
	return out
}

func isScanInternalKey(key []byte) bool {
	return isTxnInternalKey(key) || isMigrationStagedDataKey(key)
}

func markScanRouteGroup(kvs []*store.KVPair, groupID uint64, mark bool) []*store.KVPair {
	if !mark || groupID == 0 {
		return kvs
	}
	for _, kvp := range kvs {
		if kvp != nil {
			kvp.RouteGroupID = groupID
		}
	}
	return kvs
}

type txnStatus int

const (
	txnStatusPending txnStatus = iota
	txnStatusCommitted
	txnStatusRolledBack
)

func (s *ShardStore) primaryTxnStatus(ctx context.Context, secondaryLock txnLock) (txnStatus, uint64, error) {
	primaryKey, startTS := secondaryLock.PrimaryKey, secondaryLock.StartTS
	status, commitTS, done, err := s.primaryTxnRecordedStatus(ctx, primaryKey, startTS)
	if err != nil || done {
		return status, commitTS, err
	}

	lock, locked, err := s.primaryTxnLock(ctx, primaryKey, startTS)
	if err != nil {
		return txnStatusPending, 0, err
	}
	if !locked {
		// Secondaries are prepared before the primary. Its absent lock is not
		// an abort decision while this secondary's lease is still live.
		if !txnLockExpired(secondaryLock) {
			return txnStatusPending, 0, nil
		}
		return s.expiredPrimaryTxnStatus(ctx, primaryKey, startTS)
	}
	if !txnLockExpired(lock) {
		return txnStatusPending, 0, nil
	}
	return s.expiredPrimaryTxnStatus(ctx, primaryKey, startTS)
}

func (s *ShardStore) primaryTxnRecordedStatus(ctx context.Context, primaryKey []byte, startTS uint64) (txnStatus, uint64, bool, error) {
	commitTS, committed, err := s.txnCommitTS(ctx, primaryKey, startTS)
	if err != nil {
		return txnStatusPending, 0, false, err
	}
	if committed {
		return txnStatusCommitted, commitTS, true, nil
	}

	rolledBack, err := s.hasTxnRollback(ctx, primaryKey, startTS)
	if err != nil {
		return txnStatusPending, 0, false, err
	}
	if rolledBack {
		return txnStatusRolledBack, 0, true, nil
	}
	return txnStatusPending, 0, false, nil
}

func (s *ShardStore) primaryTxnLock(ctx context.Context, primaryKey []byte, startTS uint64) (txnLock, bool, error) {
	lock, ok, err := s.loadTxnLock(ctx, primaryKey)
	if err != nil {
		return txnLock{}, false, err
	}
	if !ok || lock.StartTS != startTS {
		return txnLock{}, false, nil
	}
	return lock, true, nil
}

func txnLockExpired(lock txnLock) bool {
	return lock.TTLExpireAt != 0 && hlcWallNow() > lock.TTLExpireAt
}

func (s *ShardStore) expiredPrimaryTxnStatus(ctx context.Context, primaryKey []byte, startTS uint64) (txnStatus, uint64, error) {
	aborted, err := s.tryAbortExpiredPrimary(ctx, primaryKey, startTS)
	if err != nil {
		return s.statusAfterAbortFailure(ctx, primaryKey, startTS)
	}
	if aborted {
		return txnStatusRolledBack, 0, nil
	}
	return txnStatusPending, 0, nil
}

func (s *ShardStore) statusAfterAbortFailure(ctx context.Context, primaryKey []byte, startTS uint64) (txnStatus, uint64, error) {
	if commitTS, committed, err := s.txnCommitTS(ctx, primaryKey, startTS); err == nil && committed {
		return txnStatusCommitted, commitTS, nil
	}
	if rolledBack, err := s.hasTxnRollback(ctx, primaryKey, startTS); err == nil && rolledBack {
		return txnStatusRolledBack, 0, nil
	}
	// Keep reads conservative when timeout cleanup cannot be confirmed.
	return txnStatusPending, 0, nil
}

func (s *ShardStore) txnCommitTS(ctx context.Context, primaryKey []byte, startTS uint64) (uint64, bool, error) {
	b, err := s.GetAt(ctx, txnCommitKey(primaryKey, startTS), ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	cts, derr := decodeTxnCommitRecord(b)
	if derr != nil {
		return 0, false, errors.WithStack(derr)
	}
	return cts, true, nil
}

func (s *ShardStore) hasTxnRollback(ctx context.Context, primaryKey []byte, startTS uint64) (bool, error) {
	_, err := s.GetAt(ctx, txnRollbackKey(primaryKey, startTS), ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *ShardStore) loadTxnLock(ctx context.Context, primaryKey []byte) (txnLock, bool, error) {
	lockBytes, err := s.GetAt(ctx, txnLockKey(primaryKey), ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return txnLock{}, false, nil
		}
		return txnLock{}, false, err
	}
	lock, derr := decodeTxnLock(lockBytes)
	if derr != nil {
		return txnLock{}, false, errors.WithStack(derr)
	}
	return lock, true, nil
}

func (s *ShardStore) tryAbortExpiredPrimary(ctx context.Context, primaryKey []byte, startTS uint64) (bool, error) {
	pg, ok, err := s.groupForTxnPrimary(primaryKey)
	if err != nil {
		return false, err
	}
	if !ok || pg == nil || pg.Txn == nil {
		return false, nil
	}
	// No commitTS available here; we're aborting an expired lock with no commit record.
	// Pass 0 for commitTS to explicitly indicate it's not available; abortTSFrom will
	// use startTS+1 if representable.
	abortTS := abortTSFrom(startTS, 0)
	if abortTS <= startTS {
		// Defensive check: While uint64 overflow is not expected in normal operation,
		// this handles the edge case where startTS==^uint64(0) or a bug causes overflow.
		// Prevents violating the FSM invariant resolveTS > startTS (fsm.go:258).
		return false, nil
	}
	if err := applyTxnResolution(ctx, pg, pb.Phase_ABORT, startTS, abortTS, primaryKey, [][]byte{primaryKey}); err != nil {
		return false, err
	}
	return true, nil
}

func applyTxnResolution(ctx context.Context, g *ShardGroup, phase pb.Phase, startTS, commitTS uint64, primaryKey []byte, keys [][]byte) error {
	if g == nil || g.Txn == nil {
		return errors.WithStack(store.ErrNotSupported)
	}
	manifest, found, err := localTwoGroupManifestForLock(ctx, g, primaryKey, startTS)
	if err != nil {
		return err
	}
	if found {
		if g.twoGroupTerminalResolver == nil {
			return errors.WithStack(ErrTwoGroupAdmission)
		}
		return g.twoGroupTerminalResolver(ctx, manifest, phase)
	}
	meta := &pb.Mutation{
		Op:    pb.Op_PUT,
		Key:   []byte(txnMetaPrefix),
		Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, CommitTS: commitTS}),
	}
	muts := make([]*pb.Mutation, 0, len(keys)+1)
	muts = append(muts, meta)
	for _, k := range keys {
		muts = append(muts, &pb.Mutation{Op: pb.Op_PUT, Key: k})
	}
	_, err = g.Txn.Commit(ctx, []*pb.Request{{IsTxn: true, Phase: phase, Ts: startTS, Mutations: muts}})
	return errors.WithStack(err)
}

func cleanupTSWithNow(startTS, now uint64) uint64 {
	next := startTS + 1
	if now > next {
		return now
	}
	return next
}

// ApplyMutations applies a batch of mutations to the correct shard store.
//
// All mutations must belong to the same shard. Cross-shard mutation batches are
// not supported.
func (s *ShardStore) ApplyMutations(ctx context.Context, mutations []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	group, err := s.resolveSingleShardGroup(mutations)
	if err != nil || group == nil {
		return err
	}
	if err := s.ensureMutationWriteTimestampFloors(mutations, commitTS); err != nil {
		return err
	}
	if err := s.verifyMutationRoutes(ctx, mutations, readKeys, commitTS); err != nil {
		return err
	}
	readKeys = s.readKeysWithStagedVisibilityAliases(group, readKeys)
	readKeys = s.readKeysWithStagedVisibilityMutationAliases(group, readKeys, mutations)
	return errors.WithStack(group.Store.ApplyMutations(ctx, mutations, readKeys, startTS, commitTS))
}

func (s *ShardStore) verifyMutationRoutes(ctx context.Context, mutations []*store.KVPairMutation, readKeys [][]byte, commitTS uint64) error {
	for _, mut := range mutations {
		if err := s.verifyMutationWriteRoute(ctx, mut.Key, commitTS); err != nil {
			return err
		}
	}
	for _, key := range readKeys {
		route, g, ok := s.routeAndGroupForKey(key)
		if !ok || g == nil || g.Store == nil {
			return store.ErrNotSupported
		}
		if err := s.verifyTargetReadinessForRange(ctx, g, route, key, nextScanCursor(key)); err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardStore) verifyMutationWriteRoute(ctx context.Context, key []byte, commitTS uint64) error {
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g == nil || g.Store == nil {
		return store.ErrNotSupported
	}
	var err error
	route, err = s.targetReadyRouteForRange(ctx, g, route, key, nextScanCursor(key))
	if err != nil {
		return err
	}
	if err := ensureRouteWriteTimestampFloor(route, key, commitTS); err != nil {
		return err
	}
	return s.ensureS3BucketAuxiliaryWriteTimestampFloor(key, commitTS)
}

// ApplyMutationsRaft is the raft-apply variant; see store.MVCCStore for the
// durability contract. Only the FSM may call this method.
func (s *ShardStore) ApplyMutationsRaft(ctx context.Context, mutations []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	group, err := s.resolveSingleShardGroup(mutations)
	if err != nil || group == nil {
		return err
	}
	readKeys = s.readKeysWithStagedVisibilityAliases(group, readKeys)
	readKeys = s.readKeysWithStagedVisibilityMutationAliases(group, readKeys, mutations)
	return errors.WithStack(group.Store.ApplyMutationsRaft(ctx, mutations, readKeys, startTS, commitTS))
}

// ApplyMutationsRaftAt is the raft-entry-index-aware variant. Threads
// appliedIndex through to the single owning shard so the leaf can
// bundle metaAppliedIndex with the mutation. See PR #910 design §2.
func (s *ShardStore) ApplyMutationsRaftAt(ctx context.Context, mutations []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error {
	group, err := s.resolveSingleShardGroup(mutations)
	if err != nil || group == nil {
		return err
	}
	readKeys = s.readKeysWithStagedVisibilityAliases(group, readKeys)
	readKeys = s.readKeysWithStagedVisibilityMutationAliases(group, readKeys, mutations)
	return errors.WithStack(group.Store.ApplyMutationsRaftAt(ctx, mutations, readKeys, startTS, commitTS, appliedIndex))
}

func (s *ShardStore) ApplyMutationsRaftAtFenced(ctx context.Context, mutations []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error {
	group, err := s.resolveSingleShardGroup(mutations)
	if err != nil || group == nil {
		return err
	}
	if err := s.ensureMutationWriteTimestampFloors(mutations, commitTS); err != nil {
		return err
	}
	readKeys = s.readKeysWithStagedVisibilityAliases(group, readKeys)
	readKeys = s.readKeysWithStagedVisibilityMutationAliases(group, readKeys, mutations)
	return errors.WithStack(group.Store.ApplyMutationsRaftAtFenced(ctx, mutations, readKeys, startTS, commitTS, appliedIndex))
}

func ensureRouteWriteTimestampFloor(route distribution.Route, key []byte, commitTS uint64) error {
	if route.MinWriteTSExclusive == 0 || commitTS == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteTimestampTooLow, "key %q routeKey %q commit_ts=%d floor=%d", key, routeKey(key), commitTS, route.MinWriteTSExclusive)
}

// logicalRouteFloorKey returns the logical Redis user key whose route floor
// also governs this raw key, or nil when the raw key already routes as itself.
func logicalRouteFloorKey(key []byte) []byte {
	logical := routeFilterKey(key)
	if logical == nil || bytes.Equal(logical, routeKey(key)) {
		return nil
	}
	return logical
}

// ensureLogicalRouteWriteAllowed applies the logical user key's write floor to
// a Redis auxiliary row. List-delta/claim and stream rows are placed by their
// raw key, but every other part of the system treats the user key as their
// owner: route-bound scans classify them with routeFilterKey, and prefix-write
// floors go through routesForRedisListPrefixWrite. Checking only the raw-key
// route therefore lets a fenced user key keep accepting auxiliary writes.
func ensureLogicalRouteWriteAllowed(engine *distribution.Engine, key []byte, commitTS uint64) error {
	if engine == nil {
		return nil
	}
	logical := logicalRouteFloorKey(key)
	if logical == nil {
		return nil
	}
	route, ok := engine.GetRoute(logical)
	if !ok {
		return nil
	}
	return ensureRouteWriteAllowed(route, key, commitTS)
}

func ensureRouteWriteAllowed(route distribution.Route, key []byte, commitTS uint64) error {
	if route.MinWriteTSExclusive == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return routeWriteTimestampFloorError(route, key, commitTS)
}

func routeWriteTimestampFloorError(route distribution.Route, key []byte, commitTS uint64) error {
	return errors.Join(
		errors.Wrapf(ErrRouteWriteTimestampTooLow, "key %q routeKey %q commit_ts=%d floor=%d", key, routeKey(key), commitTS, route.MinWriteTSExclusive),
		store.NewWriteConflictError(key),
	)
}

func (s *ShardStore) routesForPrefixWrite(prefix []byte) []distribution.Route {
	if routes, ok := s.routesForRedisWideColumnPrefixWrite(prefix); ok {
		return routes
	}
	if routes, ok := s.routesForRedisInternalPrefixWrite(prefix); ok {
		return routes
	}
	if routes, ok := s.routesForRedisListPrefixWrite(prefix); ok {
		return routes
	}
	if routes, ok := s.routesForDynamoPrefixWrite(prefix); ok {
		return routes
	}
	if routes, ok := s.routesForS3PrefixWrite(prefix); ok {
		return routes
	}
	return s.engine.GetIntersectingRoutes(prefix, prefixScanEnd(prefix))
}

func (s *ShardStore) routesForS3PrefixWrite(prefix []byte) ([]distribution.Route, bool) {
	routeStart, ok := s3keys.BucketScopedRoutePrefix(prefix)
	if !ok {
		return nil, false
	}
	return s.engine.GetIntersectingRoutes(routeStart, prefixScanEnd(routeStart)), true
}

func (s *ShardStore) routesForDynamoPrefixWrite(prefix []byte) ([]distribution.Route, bool) {
	for _, family := range dynamoTablePrefixWriteFamilies {
		if bytes.HasPrefix(family, prefix) {
			return s.engine.GetIntersectingRoutes(nil, nil), true
		}
		if !bytes.HasPrefix(prefix, family) {
			continue
		}
		route := dynamoRouteKey(prefix)
		if route == nil {
			return s.engine.GetIntersectingRoutes(nil, nil), true
		}
		return s.routesForLogicalPrefixWriteRange(route, nil, true), true
	}
	return nil, false
}

func routesForPrefixWriteForEngine(engine *distribution.Engine, prefix []byte) []distribution.Route {
	if engine == nil {
		return nil
	}
	return (&ShardStore{engine: engine}).routesForPrefixWrite(prefix)
}

func (s *ShardStore) routesForRedisWideColumnPrefixWrite(prefix []byte) ([]distribution.Route, bool) {
	routeStart, routeEnd, exact, ok := redisWideColumnScanRouteRange(prefix, prefixScanEnd(prefix))
	if !ok {
		return nil, false
	}
	return s.routesForLogicalPrefixWriteRange(routeStart, routeEnd, exact), true
}

func (s *ShardStore) routesForRedisInternalPrefixWrite(prefix []byte) ([]distribution.Route, bool) {
	if !bytes.HasPrefix(prefix, redisInternalRoutePrefixBytes) && !bytes.HasPrefix(redisInternalRoutePrefixBytes, prefix) {
		return nil, false
	}
	if !bytes.HasPrefix(prefix, redisInternalRoutePrefixBytes) {
		return s.engine.GetIntersectingRoutes(nil, nil), true
	}
	rest := prefix[len(redisInternalRoutePrefix):]
	sep := bytes.IndexByte(rest, '|')
	if sep < 0 || sep+1 >= len(rest) {
		return s.engine.GetIntersectingRoutes(nil, nil), true
	}
	routeStart := rest[sep+1:]
	return s.engine.GetIntersectingRoutes(routeStart, prefixScanEnd(routeStart)), true
}

func (s *ShardStore) routesForRedisListPrefixWrite(prefix []byte) ([]distribution.Route, bool) {
	if routeStart, exact, ok := listAuxiliaryScanRouteRange(prefix, prefixScanEnd(prefix)); ok {
		return s.routesForLogicalPrefixWriteRange(routeStart, nil, exact), true
	}
	for _, family := range [][]byte{[]byte(store.ListMetaPrefix), []byte(store.ListItemPrefix)} {
		if bytes.HasPrefix(family, prefix) {
			return s.engine.GetIntersectingRoutes(nil, nil), true
		}
		if !bytes.HasPrefix(prefix, family) {
			continue
		}
		if bytes.Equal(family, []byte(store.ListItemPrefix)) {
			return s.engine.GetIntersectingRoutes(nil, nil), true
		}
		routeStart := prefix[len(family):]
		if len(routeStart) == 0 {
			return s.engine.GetIntersectingRoutes(nil, nil), true
		}
		return s.engine.GetIntersectingRoutes(routeStart, prefixScanEnd(routeStart)), true
	}
	return nil, false
}

func (s *ShardStore) routesForLogicalPrefixWriteRange(routeStart []byte, routeEnd []byte, exact bool) []distribution.Route {
	if exact {
		route, ok := s.engine.GetRoute(routeStart)
		if !ok {
			return nil
		}
		return []distribution.Route{route}
	}
	return s.engine.GetIntersectingRoutes(routeStart, routeEnd)
}

func (s *ShardStore) ensureMutationWriteTimestampFloors(mutations []*store.KVPairMutation, commitTS uint64) error {
	if commitTS == 0 {
		return nil
	}
	for _, mut := range mutations {
		if mut == nil || len(mut.Key) == 0 || isTxnInternalKey(mut.Key) {
			continue
		}
		route, _, ok := s.routeAndGroupForKey(mut.Key)
		if !ok {
			return store.ErrNotSupported
		}
		if err := ensureRouteWriteTimestampFloor(route, mut.Key, commitTS); err != nil {
			return err
		}
		if err := s.ensureS3BucketAuxiliaryWriteTimestampFloor(mut.Key, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardStore) ensureS3BucketAuxiliaryWriteTimestampFloor(key []byte, commitTS uint64) error {
	if s == nil || s.engine == nil || commitTS == 0 {
		return nil
	}
	start, end, ok := s3BucketAuxiliaryRouteRange(key)
	if !ok {
		return nil
	}
	for _, route := range s.engine.GetIntersectingRoutes(start, end) {
		if route.MinWriteTSExclusive != 0 && commitTS <= route.MinWriteTSExclusive {
			return errors.Wrapf(ErrRouteWriteTimestampTooLow, "key %q route range [%q,%q) commit_ts=%d floor=%d", key, start, end, commitTS, route.MinWriteTSExclusive)
		}
	}
	return nil
}

func (s *ShardStore) readKeysWithStagedVisibilityAliases(group *ShardGroup, readKeys [][]byte) [][]byte {
	if len(readKeys) == 0 {
		return readKeys
	}
	out := readKeys
	copied := false
	for _, key := range readKeys {
		alias, ok := s.stagedVisibilityReadKeyAlias(group, key)
		if !ok {
			continue
		}
		if !copied {
			out = append([][]byte(nil), readKeys...)
			copied = true
		}
		out = append(out, alias)
	}
	return out
}

func (s *ShardStore) readKeysWithStagedVisibilityMutationAliases(group *ShardGroup, readKeys [][]byte, mutations []*store.KVPairMutation) [][]byte {
	out := readKeys
	copied := false
	for _, mut := range mutations {
		if mut == nil {
			continue
		}
		alias, ok := s.stagedVisibilityReadKeyAlias(group, mut.Key)
		if !ok {
			continue
		}
		if !copied {
			out = append([][]byte(nil), readKeys...)
			copied = true
		}
		out = append(out, alias)
	}
	return out
}

func (s *ShardStore) stagedVisibilityReadKeyAlias(group *ShardGroup, key []byte) ([]byte, bool) {
	if s == nil || s.engine == nil || group == nil || len(key) == 0 {
		return nil, false
	}
	if _, _, ok := distribution.MigrationStagedDataKeyParts(key); ok {
		return nil, false
	}
	route, g, ok := s.routeAndGroupForKey(key)
	if !ok || g != group || !routeHasStagedVisibility(route) {
		return nil, false
	}
	return distribution.MigrationStagedDataKey(route.MigrationJobID, key), true
}

// resolveSingleShardGroup returns the shard group that owns every
// mutation in the batch, or an error if the batch is cross-shard or
// references an unknown group. A nil group with nil error means "empty
// batch — caller should no-op".
func (s *ShardStore) resolveSingleShardGroup(mutations []*store.KVPairMutation) (*ShardGroup, error) {
	if len(mutations) == 0 {
		return nil, nil
	}
	firstGroup, ok := s.groupForKey(mutations[0].Key)
	if !ok || firstGroup == nil || firstGroup.Store == nil {
		return nil, store.ErrNotSupported
	}
	for i := 1; i < len(mutations); i++ {
		g, ok := s.groupForKey(mutations[i].Key)
		if !ok || g == nil || g.Store == nil {
			return nil, store.ErrNotSupported
		}
		if g != firstGroup {
			return nil, errors.WithStack(ErrCrossShardMutationBatchNotSupported)
		}
	}
	return firstGroup, nil
}

// DeletePrefixAt applies a prefix delete to every shard in the store.
func (s *ShardStore) DeletePrefixAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.deletePrefixEverywhere(ctx, prefix, excludePrefix, commitTS,
		func(g *ShardGroup, p, exclude []byte) error {
			return g.Store.DeletePrefixAt(ctx, p, exclude, commitTS)
		})
}

// DeletePrefixAtRaft is the raft-apply variant of DeletePrefixAt.
func (s *ShardStore) DeletePrefixAtRaft(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.deletePrefixEverywhere(ctx, prefix, excludePrefix, commitTS,
		func(g *ShardGroup, p, exclude []byte) error {
			return g.Store.DeletePrefixAtRaft(ctx, p, exclude, commitTS)
		})
}

// deletePrefixEverywhere is the shared body of DeletePrefixAt and
// DeletePrefixAtRaft: prove the floors and migration readiness once, then let
// each group delete its staged aliases before the live prefix. Only the
// per-group delete call differs between the two.
func (s *ShardStore) deletePrefixEverywhere(
	ctx context.Context,
	prefix []byte,
	excludePrefix []byte,
	commitTS uint64,
	deleteOne func(g *ShardGroup, prefix, excludePrefix []byte) error,
) error {
	if err := s.ensurePrefixWriteTimestampFloors(prefix, commitTS); err != nil {
		return err
	}
	routes, err := s.verifyPrefixDeleteRoutes(ctx, prefix, commitTS)
	if err != nil {
		return err
	}
	for groupID, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		deleteStagedPrefix := func(stagedPrefix []byte, stagedExcludePrefix []byte) error {
			return deleteOne(g, stagedPrefix, stagedExcludePrefix)
		}
		if err := deleteStagedVisibilityPrefixes(routesForGroupID(routes, groupID), prefix, excludePrefix, deleteStagedPrefix); err != nil {
			return err
		}
		if err := deleteOne(g, prefix, excludePrefix); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

// DeletePrefixAtRaftAt is the raft-entry-index-aware variant. The
// caller's raft entry index applies only to the local group whose
// FSM is driving this apply; on a multi-group ShardStore, fanning
// the SAME index across other groups would corrupt their
// metaAppliedIndex. The single-group case (the common case for an
// FSM-local DeletePrefixAtRaft path) gets the correct bundling; the
// multi-group broadcast case is treated as "passive" — peer groups
// receive the prefix-delete without a meta-key bump (their own raft
// applies will catch up the index on the next mutation).
//
// In practice the FSM call sites that issue raft-DeletePrefix
// operate against a single group's store; the multi-group ShardStore
// is the receiver only when an aggregate (admin / coordinator) path
// is replaying a global FLUSHALL, which is not raft-applied.
func (s *ShardStore) DeletePrefixAtRaftAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS, appliedIndex uint64) error {
	return s.DeletePrefixesAtRaftAt(ctx, []store.PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS, appliedIndex)
}

func (s *ShardStore) DeletePrefixesAtRaftAt(ctx context.Context, deletes []store.PrefixDelete, commitTS, appliedIndex uint64) error {
	if len(deletes) == 0 {
		return nil
	}
	stagedByGroup := make(map[*ShardGroup][]store.PrefixDelete)
	for _, del := range deletes {
		// Migration readiness and source fences are proved before any floor or
		// staged planning: a prefix delete that sweeps a range mid-cutover must
		// be refused, not merely floor-checked.
		if _, err := s.verifyPrefixDeleteRoutes(ctx, del.Prefix, commitTS); err != nil {
			return err
		}
		if err := s.ensurePrefixWriteTimestampFloors(del.Prefix, commitTS); err != nil {
			return err
		}
		for _, staged := range s.stagedVisibilityPrefixDeletes(del.Prefix, del.ExcludePrefix) {
			stagedByGroup[staged.group] = append(stagedByGroup[staged.group], store.PrefixDelete{
				Prefix:        staged.prefix,
				ExcludePrefix: staged.excludePrefix,
			})
		}
	}
	for _, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		groupDeletes := make([]store.PrefixDelete, 0, len(deletes)+len(stagedByGroup[g]))
		groupDeletes = append(groupDeletes, deletes...)
		groupDeletes = append(groupDeletes, stagedByGroup[g]...)
		// Pass appliedIndex through to every group. In the
		// single-group call-path (the production raft-apply case)
		// this is correct: appliedIndex IS that group's raft entry
		// index. In a hypothetical multi-group call, only one group
		// would see the matching index and the rest would treat it
		// as a non-monotonic stray write — but the rest of the
		// raft-apply contract (single FSM per raft log) makes that
		// case impossible to reach in production. Tests that
		// exercise ShardStore.DeletePrefixAtRaftAt across multiple
		// groups MUST pass appliedIndex=0 to opt out.
		if err := g.Store.DeletePrefixesAtRaftAt(ctx, groupDeletes, commitTS, appliedIndex); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

type stagedVisibilityPrefixDelete struct {
	group         *ShardGroup
	prefix        []byte
	excludePrefix []byte
}

func (s *ShardStore) ensurePrefixWriteTimestampFloors(prefix []byte, commitTS uint64) error {
	if s == nil || s.engine == nil || commitTS == 0 {
		return nil
	}
	start, end := routePrefixRange(prefix)
	for _, route := range s.engine.GetIntersectingRoutes(start, end) {
		if route.MinWriteTSExclusive != 0 && commitTS <= route.MinWriteTSExclusive {
			return errors.Wrapf(ErrRouteWriteTimestampTooLow, "prefix %q route range [%q,%q) commit_ts=%d floor=%d", prefix, start, end, commitTS, route.MinWriteTSExclusive)
		}
	}
	return nil
}

func (s *ShardStore) stagedVisibilityPrefixDeletes(prefix []byte, excludePrefix []byte) []stagedVisibilityPrefixDelete {
	if s == nil || s.engine == nil {
		return nil
	}
	start, end := routePrefixRange(prefix)
	routes := s.engine.GetIntersectingRoutes(start, end)
	out := make([]stagedVisibilityPrefixDelete, 0, len(routes))
	seen := make(map[string]struct{}, len(routes))
	for _, route := range routes {
		if !routeHasStagedVisibility(route) {
			continue
		}
		g := s.groups[route.GroupID]
		if g == nil || g.Store == nil {
			continue
		}
		stagedPrefix := distribution.MigrationStagedDataKey(route.MigrationJobID, prefix)
		var stagedExclude []byte
		if excludePrefix != nil {
			stagedExclude = distribution.MigrationStagedDataKey(route.MigrationJobID, excludePrefix)
		}
		dedupeKey := string(stagedPrefix) + "\x00" + string(stagedExclude)
		if _, ok := seen[dedupeKey]; ok {
			continue
		}
		seen[dedupeKey] = struct{}{}
		out = append(out, stagedVisibilityPrefixDelete{group: g, prefix: stagedPrefix, excludePrefix: stagedExclude})
	}
	return out
}

func (s *ShardStore) verifyPrefixDeleteRoutes(ctx context.Context, prefix []byte, commitTS uint64) ([]distribution.Route, error) {
	if s == nil || s.engine == nil {
		return nil, nil
	}
	routeStart, routeEnd := routePrefixRange(prefix)
	routes := s.engine.GetIntersectingRoutes(routeStart, routeEnd)
	if len(routes) == 0 {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	coverageRequired, err := s.prefixDeleteRequiresCoverage(ctx, routes, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	return s.verifiedPrefixDeleteRoutes(ctx, routes, routeStart, routeEnd, commitTS, coverageRequired)
}

func (s *ShardStore) verifiedPrefixDeleteRoutes(ctx context.Context, routes []distribution.Route, routeStart, routeEnd []byte, commitTS uint64, coverageRequired bool) ([]distribution.Route, error) {
	verified := make([]distribution.Route, 0, len(routes))
	cursor := routeStart
	for _, route := range routes {
		start, end := prefixDeleteRouteIntersection(route, routeStart, routeEnd)
		if coverageRequired && bytes.Compare(start, cursor) > 0 {
			return nil, errors.WithStack(ErrRouteCutoverPending)
		}
		proofRoutes, err := s.verifyPrefixDeleteRoute(ctx, route, start, end, commitTS)
		if err != nil {
			return nil, err
		}
		verified = append(verified, proofRoutes...)
		if len(end) == 0 || bytes.Equal(end, routeEnd) {
			return verified, nil
		}
		cursor = end
	}
	if coverageRequired {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	return verified, nil
}

func (s *ShardStore) prefixDeleteRequiresCoverage(ctx context.Context, routes []distribution.Route, start, end []byte) (bool, error) {
	for _, route := range routes {
		g, ok := s.groupForID(route.GroupID)
		if !ok || g == nil || g.Store == nil {
			return false, store.ErrNotSupported
		}
		view, err := readMigrationServingState(ctx, g.Store)
		if err != nil {
			return false, err
		}
		if migrationApplyIntersects(view, []migrationApplyRange{{start: start, end: end}}) {
			return true, nil
		}
	}
	return false, nil
}

func prefixDeleteRouteIntersection(route distribution.Route, start, end []byte) ([]byte, []byte) {
	if bytes.Compare(route.Start, start) > 0 {
		start = route.Start
	}
	if len(end) == 0 || (len(route.End) > 0 && bytes.Compare(route.End, end) < 0) {
		end = route.End
	}
	return start, end
}

func (s *ShardStore) verifyPrefixDeleteRoute(ctx context.Context, route distribution.Route, routeStart []byte, routeEnd []byte, commitTS uint64) ([]distribution.Route, error) {
	g, ok := s.groupForID(route.GroupID)
	if !ok || g == nil || g.Store == nil {
		return nil, store.ErrNotSupported
	}
	proofRoutes, err := s.targetReadyRoutesForRouteRange(ctx, g, route, routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	for _, proofRoute := range proofRoutes {
		if err := verifyRouteWriteFloor(proofRoute, commitTS); err != nil {
			return nil, err
		}
	}
	return proofRoutes, nil
}

func routesForGroupID(routes []distribution.Route, groupID uint64) []distribution.Route {
	out := make([]distribution.Route, 0, len(routes))
	for _, route := range routes {
		if route.GroupID == groupID {
			out = append(out, route)
		}
	}
	return out
}

func deleteStagedVisibilityPrefixes(routes []distribution.Route, prefix []byte, excludePrefix []byte, deletePrefix func([]byte, []byte) error) error {
	seen := make(map[uint64]struct{})
	for _, route := range routes {
		if !routeHasStagedVisibility(route) {
			continue
		}
		if _, ok := seen[route.MigrationJobID]; ok {
			continue
		}
		seen[route.MigrationJobID] = struct{}{}
		stagedPrefix := distribution.MigrationStagedDataKey(route.MigrationJobID, prefix)
		var stagedExcludePrefix []byte
		if len(excludePrefix) > 0 {
			stagedExcludePrefix = distribution.MigrationStagedDataKey(route.MigrationJobID, excludePrefix)
		}
		if err := deletePrefix(stagedPrefix, stagedExcludePrefix); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func (s *ShardStore) LastCommitTS() uint64 {
	var max uint64
	for _, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		if ts := g.Store.LastCommitTS(); ts > max {
			max = ts
		}
	}
	return max
}

// GlobalCommittedTimestampFloor returns a strict, leader-fenced maximum over
// every data group. Unlike GlobalLastCommitTS helpers used by best-effort read
// snapshots, this method never falls back to a stale local follower watermark:
// inability to reach any group's authoritative leader fails the TSO term
// initialization closed.
func (s *ShardStore) GlobalCommittedTimestampFloor(ctx context.Context) (uint64, error) {
	if s == nil {
		return 0, errors.WithStack(ErrTSOCommitFloorUnavailable)
	}
	ids, err := s.tsoCommitFloorGroupIDs()
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	if len(ids) == 1 {
		return s.singleGroupCommittedTimestampFloor(ctx, ids[0])
	}
	return s.parallelCommittedTimestampFloor(ctx, ids)
}

// CommittedTimestampFloorForKeys fences only the data groups that own keys.
// DynamoDB table metadata, items, and seals share a table route, so an outage
// in an unrelated group must not prevent a write to a healthy table.
func (s *ShardStore) CommittedTimestampFloorForKeys(ctx context.Context, keys [][]byte) (uint64, error) {
	ts, _, err := s.CommittedTimestampFloorForKeysWithTargets(ctx, keys)
	return ts, err
}

func (s *ShardStore) committedFloorKeyGroups(keys [][]byte) ([]uint64, error) {
	if s == nil || len(keys) == 0 {
		return nil, errors.WithStack(ErrTSOCommitFloorUnavailable)
	}
	seen := make(map[uint64]struct{}, len(keys))
	ids := make([]uint64, 0, len(keys))
	for _, key := range keys {
		route, group, ok := s.routeAndGroupForKey(key)
		if !ok || route.GroupID == 0 || group == nil || group.Store == nil {
			return nil, errors.Wrapf(ErrTSOCommitFloorUnavailable, "key %q has no data group", key)
		}
		if _, exists := seen[route.GroupID]; !exists {
			seen[route.GroupID] = struct{}{}
			ids = append(ids, route.GroupID)
		}
	}
	return ids, nil
}

// CommittedTimestampFloorForKeysWithTargets returns the very group identities
// used for the barrier, so callers never reconstruct authority from a later route.
func (s *ShardStore) CommittedTimestampFloorForKeysWithTargets(ctx context.Context, keys [][]byte) (uint64, []ReadFenceTarget, error) {
	ids, err := s.committedFloorKeyGroups(keys)
	if err != nil {
		return 0, nil, err
	}
	var ts uint64
	if len(ids) == 1 {
		ts, err = s.singleGroupCommittedTimestampFloor(ctx, ids[0])
	} else {
		ts, err = s.parallelCommittedTimestampFloor(ctx, ids)
	}
	if err != nil {
		return 0, nil, err
	}
	targets := make([]ReadFenceTarget, 0, len(ids))
	for _, id := range ids {
		targets = append(targets, ReadFenceTarget{GroupID: id})
	}
	return ts, targets, nil
}

func (s *ShardStore) tsoCommitFloorGroupIDs() ([]uint64, error) {
	ids := make([]uint64, 0, len(s.groups))
	for groupID, group := range s.groups {
		if groupID == 0 {
			continue
		}
		if group == nil || group.Store == nil {
			return nil, errors.Wrapf(ErrTSOCommitFloorUnavailable,
				"data group %d has no local store", groupID)
		}
		ids = append(ids, groupID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func (s *ShardStore) singleGroupCommittedTimestampFloor(ctx context.Context, groupID uint64) (uint64, error) {
	ts, err := s.authoritativeGroupLastCommitTS(ctx, groupID, s.groups[groupID])
	if err != nil {
		return 0, errors.Wrapf(err, "tso commit floor: group %d", groupID)
	}
	return ts, nil
}

// GroupCommittedTimestampFloor returns the local group's watermark only after
// a ReadIndex fence proves this node is still that group's leader. It is the
// server-side contract for remote TSO term initialization; callers must not
// substitute a node-global or follower-local watermark.
func (s *ShardStore) GroupCommittedTimestampFloor(ctx context.Context, groupID uint64) (uint64, error) {
	if s == nil || groupID == 0 {
		return 0, errors.WithStack(ErrTSOCommitFloorUnavailable)
	}
	group, ok := s.groups[groupID]
	if !ok || group == nil || group.Store == nil {
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"data group %d is not available on this node", groupID)
	}
	engine := engineForGroup(group)
	if !isLeaderEngine(engine) {
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"data group %d is not led by this node", groupID)
	}
	readCtx, cancel := context.WithTimeout(nonNilTSOContext(ctx), proxyForwardTimeout)
	defer cancel()
	readIndex, err := linearizableReadEngineCtx(readCtx, engine)
	if err != nil {
		// Preserve the typed transfer signal so protocol adapters can return a
		// leadership error for a read fence rejected before dispatch.
		if errors.Is(err, raftengine.ErrLeadershipTransferInProgress) {
			return 0, fmt.Errorf("fence data group %d leader: %w: %w", groupID, err, ErrTSOCommitFloorUnavailable)
		}
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"fence data group %d leader: %v", groupID, err)
	}
	ts := group.Store.LastCommitTS()
	traceRawReadFloor(ctx, groupID, readIndex, ts)
	return ts, nil
}

// AuthoritativeGroupCommittedTimestampFloor follows the group's current
// leader while retaining the explicit physical group identity of a range
// read. GroupCommittedTimestampFloor itself remains leader-local for RPCs.
func (s *ShardStore) AuthoritativeGroupCommittedTimestampFloor(ctx context.Context, groupID uint64) (uint64, error) {
	if s == nil || groupID == 0 {
		return 0, errors.WithStack(ErrTSOCommitFloorUnavailable)
	}
	group := s.groups[groupID]
	if engineForGroup(group) == nil {
		return s.authoritativeGroupLastCommitTS(ctx, groupID, group)
	}
	return admittedOperation(ctx, s.operationAdmission, groupID, AdmissionData, func(owned context.Context) (uint64, error) {
		return s.authoritativeGroupLastCommitTS(owned, groupID, group)
	})
}

func (s *ShardStore) parallelCommittedTimestampFloor(ctx context.Context, ids []uint64) (uint64, error) {
	eg, egctx := errgroup.WithContext(nonNilTSOContext(ctx))
	eg.SetLimit(min(len(ids), maxTSOCommitFloorConcurrency))
	var mu sync.Mutex
	var maxTS uint64
	for _, groupID := range ids {
		eg.Go(func() error {
			ts, err := s.authoritativeGroupLastCommitTS(egctx, groupID, s.groups[groupID])
			if err != nil {
				return errors.Wrapf(err, "tso commit floor: group %d", groupID)
			}
			mu.Lock()
			maxTS = max(maxTS, ts)
			mu.Unlock()
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return 0, errors.WithStack(err)
	}
	return maxTS, nil
}

func (s *ShardStore) authoritativeGroupLastCommitTS(ctx context.Context, groupID uint64, group *ShardGroup) (uint64, error) {
	engine := engineForGroup(group)
	if engine == nil {
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"data group %d has no raft engine", groupID)
	}
	if isLeaderEngine(engine) {
		if ts, err := s.GroupCommittedTimestampFloor(ctx, groupID); err == nil {
			return ts, nil
		} else if isLeaderEngine(engine) {
			return 0, errors.Wrapf(err, "tso commit floor: group %d local leader fence", groupID)
		}
		// Leadership may have changed between State and ReadIndex. Resolve the
		// newly published leader below instead of trusting the local watermark.
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"data group %d has no known leader", groupID)
	}
	requestCtx, cancel := context.WithTimeout(nonNilTSOContext(ctx), proxyForwardTimeout)
	defer cancel()
	resp, err := s.remoteStartupGroupFloor(requestCtx, groupID, addr)
	if err != nil {
		return 0, errors.Wrapf(ErrTSOCommitFloorUnavailable,
			"read data group %d leader %s watermark: %v", groupID, addr, err)
	}
	if !resp.GetLeaderFenced() || resp.GetGroupId() != groupID {
		return 0, errors.Wrapf(
			stderrors.Join(ErrTSOCommitFloorUnavailable, ErrTSOProtocolUnsupported),
			"data group %d leader %s returned unfenced watermark for group %d",
			groupID, addr, resp.GetGroupId(),
		)
	}
	return resp.GetTs(), nil
}

// LastAppliedIndex aggregates the durable applied-index across every
// shard group, returning the MIN over all groups that report one.
//
// MIN is the right aggregator because the kvFSM is per-shard in
// production — each shard's FSM independently asks "is MY group's
// applied index at least as fresh as MY group's snapshot?" — and
// ShardStore is NEVER used as the FSM's f.store in production today
// (the FSM holds a *pebbleStore directly; ShardStore is the
// coordinator-facing fanout wrapper). This method exists as a
// defensive forward in case a future refactor uses ShardStore from
// the apply path; reporting MIN guarantees the cold-start skip gate
// would refuse to skip whenever ANY group lags, matching the
// conservative "over-restore beats under-restore" rule (PR #910
// design §4).
//
// (0, false, nil) when no group reports a value — strictly-additive
// fallback per design §4.
func (s *ShardStore) LastAppliedIndex() (uint64, bool, error) {
	var (
		minIdx    uint64
		anyReport bool
	)
	for _, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		reader, ok := g.Store.(interface {
			LastAppliedIndex() (uint64, bool, error)
		})
		if !ok {
			continue
		}
		idx, present, err := reader.LastAppliedIndex()
		if err != nil {
			return 0, false, errors.WithStack(err)
		}
		if !present {
			// One group has no meta key. Conservative: report
			// missing so the cold-start skip gate falls back.
			return 0, false, nil
		}
		if !anyReport || idx < minIdx {
			minIdx = idx
		}
		anyReport = true
	}
	if !anyReport {
		return 0, false, nil
	}
	return minIdx, true, nil
}

// SetDurableAppliedIndex broadcasts the bump to every group store
// that exposes the writer seam.
//
// This is purely defensive — in production today the FSM holds a
// *pebbleStore directly; ShardStore is never f.store. Were it ever
// wired through the FSM apply path, broadcasting the same idx across
// groups would corrupt their per-group metaAppliedIndex semantics
// (each group has its own raft log with its own entry numbering).
// For that hypothetical, the test convention from
// DeletePrefixAtRaftAt applies: tests MUST pass idx=0 to opt out, or
// not use ShardStore as the writer at all. Returns the first
// per-group error.
func (s *ShardStore) SetDurableAppliedIndex(idx uint64) error {
	for _, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		writer, ok := g.Store.(interface {
			SetDurableAppliedIndex(idx uint64) error
		})
		if !ok {
			continue
		}
		if err := writer.SetDurableAppliedIndex(idx); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

// WriteConflictCountsByPrefix aggregates OCC conflict counts across
// every shard group owned by this ShardStore. Per-shard counts share
// the same "<kind>|<key_prefix>" label schema, so a simple sum gives
// the node-wide view. The result is always non-nil.
func (s *ShardStore) WriteConflictCountsByPrefix() map[string]uint64 {
	out := map[string]uint64{}
	for _, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		for label, count := range g.Store.WriteConflictCountsByPrefix() {
			out[label] += count
		}
	}
	return out
}

func (s *ShardStore) Compact(ctx context.Context, minTS uint64) error {
	for gid, g := range s.groups {
		if g == nil || g.Store == nil {
			continue
		}
		_, err := admittedOperation(ctx, s.operationAdmission, gid, AdmissionMaintenance, func(owned context.Context) (struct{}, error) {
			return struct{}{}, g.Store.Compact(owned, minTS)
		})
		if err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func (s *ShardStore) Snapshot() (store.Snapshot, error) {
	return nil, store.ErrNotSupported
}

func (s *ShardStore) ExportVersions(context.Context, store.ExportVersionsOptions) (store.ExportVersionsResult, error) {
	return store.ExportVersionsResult{}, store.ErrNotSupported
}

func (s *ShardStore) ImportVersions(context.Context, store.ImportVersionsOptions) (store.ImportVersionsResult, error) {
	return store.ImportVersionsResult{}, store.ErrNotSupported
}

func (s *ShardStore) ImportVersionsRaft(context.Context, store.ImportVersionsOptions) (store.ImportVersionsResult, error) {
	return store.ImportVersionsResult{}, store.ErrNotSupported
}

func (s *ShardStore) MigrationHLCFloor(context.Context, uint64) (uint64, error) {
	return 0, store.ErrNotSupported
}

func (s *ShardStore) RetireMigration(context.Context, uint64) error {
	return store.ErrNotSupported
}

func (s *ShardStore) RetireMigrationRaft(context.Context, uint64, uint64) error {
	return store.ErrNotSupported
}

func (s *ShardStore) Restore(_ io.Reader) error {
	return store.ErrNotSupported
}

func (s *ShardStore) Close() error {
	var first error
	for _, g := range s.groups {
		if err := s.closeGroup(g); err != nil && first == nil {
			first = err
		}
	}

	if err := s.connCache.Close(); err != nil && first == nil {
		first = err
	}

	return first
}

func (s *ShardStore) closeGroup(g *ShardGroup) error {
	if g == nil {
		return nil
	}

	var first error
	// MVCC store lifecycle is owned by raft group runtimes; avoid closing it
	// here to prevent double-close during process shutdown.
	if closer, ok := g.Txn.(io.Closer); ok {
		if err := closer.Close(); err != nil && first == nil {
			first = errors.WithStack(err)
		}
	}

	return first
}

func (s *ShardStore) groupForKey(key []byte) (*ShardGroup, bool) {
	_, g, ok := s.routeAndGroupForKey(key)
	return g, ok
}

func (s *ShardStore) verifyExplicitGroupRoutesForRange(ctx context.Context, groupID uint64, routes []distribution.Route, routeStart []byte, routeEnd []byte) error {
	g, ok := s.groupForID(groupID)
	if !ok || g == nil || g.Store == nil {
		// A store-less group (the dedicated TSO group) holds no rows, so there
		// is no migration readiness to prove and nothing a scan could return.
		// Refusing here would turn an empty scan into an error.
		return nil
	}
	for _, route := range routes {
		if err := s.verifyTargetReadinessForRouteRange(ctx, g, route, routeStart, routeEnd); err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardStore) routeAndGroupForKey(key []byte) (distribution.Route, *ShardGroup, bool) {
	route, g, _, ok := s.routeAndGroupForKeyWithVersion(key)
	return route, g, ok
}

func (s *ShardStore) routeAndGroupForKeyWithVersion(key []byte) (distribution.Route, *ShardGroup, uint64, bool) {
	if s == nil || s.engine == nil {
		return distribution.Route{}, nil, 0, false
	}
	if start, end, auxiliary := s3BucketAuxiliaryRouteRange(key); auxiliary {
		routes, version := s.engine.GetIntersectingRoutesWithVersion(start, end)
		if route, ok := s3BucketAuxiliaryOwnerRouteFromRange(start, end, routes); ok {
			g, groupOK := s.groups[route.GroupID]
			return route, g, version, groupOK
		}
		return distribution.Route{}, nil, version, false
	}
	route, version, ok := s.engine.GetRouteWithVersion(routeKey(key))
	if !ok {
		return distribution.Route{}, nil, version, false
	}
	g, ok := s.groups[route.GroupID]
	return route, g, version, ok
}

func (s *ShardStore) s3BucketAuxiliaryOwnerRouteForKey(key []byte) (distribution.Route, bool) {
	if s == nil || s.engine == nil {
		return distribution.Route{}, false
	}
	start, end, ok := s3BucketAuxiliaryRouteRange(key)
	if !ok {
		return distribution.Route{}, false
	}
	return s3BucketAuxiliaryOwnerRouteFromRange(start, end, s.engine.GetIntersectingRoutes(start, end))
}

func (s *ShardStore) proxyRawGet(ctx context.Context, g *ShardGroup, req *pb.RawGetRequest) (store.VersionedValue, error) {
	engine := engineForGroup(g)
	if engine == nil {
		return store.VersionedValue{}, unavailablePointRead(req.NeedCommitTs)
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return store.VersionedValue{}, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return store.VersionedValue{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	return readRawPoint(ctx, conn, req)
}

func (s *ShardStore) proxyRawScanAt(
	ctx context.Context,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	reverse bool,
	groupID uint64,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
) ([]*store.KVPair, error) {
	engine := engineForGroup(g)
	if engine == nil {
		return nil, store.ErrNotSupported
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return nil, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	cli := pb.NewRawKVClient(conn)
	groupID, routeStart, routeEnd = generationProxyScanBounds(ctx, groupID, routeStart, routeEnd)
	keysOnly := reverse && reverseKeyRowsOnly(ctx)
	resp, err := readRawScanPages(ctx, cli, &pb.RawScanAtRequest{
		StartKey:           start,
		EndKey:             end,
		Limit:              int64(limit),
		Ts:                 ts,
		Reverse:            reverse,
		KeysOnly:           keysOnly,
		GroupId:            groupID,
		ReadRouteVersion:   readRouteVersion,
		RouteStart:         bytes.Clone(routeStart),
		RouteEnd:           bytes.Clone(routeEnd),
		RouteBoundsPresent: routeScanBoundsPresent(routeStart, routeEnd),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return rawScanResponseRows(resp, keysOnly), nil
}

func (s *ShardStore) proxyRawScanKeysAt(
	ctx context.Context,
	g *ShardGroup,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	groupID uint64,
	readRouteVersion uint64,
	routeStart []byte,
	routeEnd []byte,
	routeBoundsPresent bool,
) ([][]byte, error) {
	engine := engineForGroup(g)
	if engine == nil {
		return nil, store.ErrNotSupported
	}
	addr := leaderAddrFromEngine(engine)
	if addr == "" {
		return nil, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := s.connCache.ConnFor(addr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, proxyForwardTimeout)
	defer cancel()
	cli := pb.NewRawKVClient(conn)
	resp, err := readRawScanPages(ctx, cli, &pb.RawScanAtRequest{
		StartKey:           start,
		EndKey:             end,
		Limit:              int64(limit),
		Ts:                 ts,
		GroupId:            groupID,
		ReadRouteVersion:   readRouteVersion,
		KeysOnly:           true,
		RouteStart:         bytes.Clone(routeStart),
		RouteEnd:           bytes.Clone(routeEnd),
		RouteBoundsPresent: routeBoundsPresent,
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}

	out := make([][]byte, 0, len(resp.Kv))
	for _, kvp := range resp.Kv {
		if kvp == nil {
			continue
		}
		out = append(out, bytes.Clone(kvp.Key))
	}
	return out, nil
}

var _ store.MVCCStore = (*ShardStore)(nil)
