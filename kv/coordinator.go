package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/keyviz"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

const redirectForwardTimeout = 5 * time.Second

// dispatchLeaderRetryBudget bounds how long Dispatch keeps absorbing
// transient leader-unavailable errors (no leader resolvable yet, local
// node just stepped down, forwarded RPC bounced off a stale leader).
// gRPC callers expect linearizable semantics — i.e. an operation either
// commits atomically or fails definitively — so the coordinator hides
// raft-internal leader churn behind a bounded retry instead of leaking
// "not leader" / "leader not found" errors out through the API.
//
// The budget is large enough to cover one or two complete re-elections
// even on a slow runner (etcd/raft randomised election timeout up to
// ~1s), and small enough that a permanent loss of quorum still surfaces
// to the caller in bounded time.
const dispatchLeaderRetryBudget = 5 * time.Second

// dispatchLeaderRetryInterval is the poll interval between retries.
const dispatchLeaderRetryInterval = 25 * time.Millisecond

// hlcPhysicalWindowMs is the duration in milliseconds that the Raft-agreed
// physical ceiling extends ahead of the current wall clock. The leader commits
// ceiling = now + window, and renews before the window expires. A new leader
// inherits the committed ceiling so it never issues timestamps that collide
// with the previous leader's window. Keep this comfortably above the renewal
// proposal timeout so a renewal queued behind write-heavy Raft traffic still
// lands with a future ceiling.
const hlcPhysicalWindowMs int64 = 20_000

// hlcRenewalInterval controls how often the leader proposes a new ceiling.
// Keep the renewal interval and proposal timeout below the physical window;
// this provides timing margin but cannot prevent expiry after repeated failures.
const hlcRenewalInterval = time.Second

// hlcRenewalProposalTimeout bounds a single HLC lease-renewal proposal. This is
// intentionally longer than hlcRenewalInterval: under write-heavy Redis proxy
// traffic, a renewal can sit behind normal Raft proposals for more than one
// tick, and timing it out there causes avoidable fail-closed timestamp
// refusals.
const hlcRenewalProposalTimeout = dispatchLeaderRetryBudget

// CoordinatorOption is a functional option for Coordinate constructors.
type CoordinatorOption func(*Coordinate)

// WithHLC sets a pre-created HLC on the coordinator. Use this together with
// NewKvFSMWithHLC so the FSM and coordinator share the same clock instance:
// the FSM advances physicalCeiling on every applied HLC lease entry, and the
// coordinator reads it inside Next() to floor new timestamps above the
// previous leader's committed window.
func WithHLC(hlc *HLC) CoordinatorOption {
	return func(c *Coordinate) {
		c.clock = hlc
	}
}

// WithTSOAllocator routes coordinator-owned persistence timestamps through a
// TSO-compatible allocator. When unset, the coordinator keeps using its shared
// HLC directly.
func WithTSOAllocator(alloc TimestampAllocator) CoordinatorOption {
	return func(c *Coordinate) {
		c.tsAllocator = alloc
	}
}

// TimestampAllocator exposes the configured allocator to coordinator
// decorators without widening the Coordinator interface.
func (c *Coordinate) TimestampAllocator() TimestampAllocator {
	if c == nil {
		return nil
	}
	return c.tsAllocator
}

// LeaseReadObserver records lease-read fast-path vs slow-path outcomes
// without coupling kv to a concrete monitoring backend. It is called once
// per LeaseRead invocation that actually evaluates the lease (the initial
// type-assertion/LeaseDuration==0 short-circuits are NOT counted because
// they indicate the engine does not participate in lease reads at all).
//
// Implementations MUST be safe for concurrent use and MUST NOT block; the
// observer is invoked on the Redis GET hot path.
type LeaseReadObserver interface {
	// ObserveLeaseRead is called with hit=true when the lease fast path
	// served the read from local AppliedIndex, or hit=false when the
	// coordinator fell back to a full LinearizableRead (expired lease,
	// engine reported non-leader, or leader-loss callback raced with
	// the request).
	ObserveLeaseRead(hit bool)
}

// WithLeaseReadObserver wires a LeaseReadObserver onto a Coordinate.
// This is the mechanism monitoring uses to surface the lease-hit ratio
// panel on the Redis hot-path dashboard (see
// the "Hot Path" row in monitoring/grafana/dashboards/elastickv-redis-summary.json).
//
// Typed-nil guard: a caller passing a typed-nil pointer
// (e.g. `var o *myObserver; WithLeaseReadObserver(o)`) produces an
// interface value that is NOT equal to nil under the normal `!= nil`
// check, yet invoking ObserveLeaseRead would panic. Normalise here
// with reflect.Value.IsNil so the hot-path nil check in LeaseRead
// stays a single branch on a real nil interface.
func WithLeaseReadObserver(observer LeaseReadObserver) CoordinatorOption {
	return func(c *Coordinate) {
		c.leaseObserver = normalizeLeaseObserver(observer)
	}
}

// SetHLCLeaseRenewalBlocker installs a predicate that suppresses background
// HLC lease-renewal proposals while it returns true.
func (c *Coordinate) SetHLCLeaseRenewalBlocker(blocked func() bool) {
	if c == nil {
		return
	}
	c.hlcRenewalBlocked = blocked
}

// WithSampler wires a keyviz sampler onto the single-group coordinator.
// routeID must be the catalog route ID covering the single group; a zero routeID
// disables sampling so callers cannot accidentally emit unroutable rows.
func (c *Coordinate) WithSampler(s keyviz.Sampler, routeID uint64) *Coordinate {
	if c == nil {
		return c
	}
	if routeID == 0 {
		c.samplerConfig.Store(nil)
		return c
	}
	c.samplerConfig.Store(&samplerConfig{sampler: s, routeID: routeID})
	return c
}

// WithSamplerRouteResolver wires keyviz sampling with a route lookup evaluated
// for every observed key. Single-group deployments need this after a range
// split, when one fixed startup RouteID no longer covers the keyspace.
func (c *Coordinate) WithSamplerRouteResolver(s keyviz.Sampler, resolve func(key []byte) (uint64, bool)) *Coordinate {
	if c == nil {
		return c
	}
	if s == nil || resolve == nil {
		c.samplerConfig.Store(nil)
		return c
	}
	c.samplerConfig.Store(&samplerConfig{sampler: s, resolve: resolve})
	return c
}

// normalizeLeaseObserver flattens a typed-nil LeaseReadObserver to an
// untyped nil interface so downstream `observer != nil` checks behave
// as expected.
func normalizeLeaseObserver(observer LeaseReadObserver) LeaseReadObserver {
	if observer == nil {
		return nil
	}
	v := reflect.ValueOf(observer)
	switch v.Kind() { //nolint:exhaustive
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Chan, reflect.Map, reflect.Slice:
		if v.IsNil() {
			return nil
		}
	}
	return observer
}

func NewCoordinatorWithEngine(txm Transactional, engine raftengine.Engine, opts ...CoordinatorOption) *Coordinate {
	c := &Coordinate{
		transactionManager: txm,
		engine:             engine,
		clock:              NewHLC(),
		log:                slog.Default(),
	}
	for _, opt := range opts {
		opt(c)
	}
	// Resolve the optional LeaseProvider capability once here so the
	// LeaseRead / refreshLeaseAfterDispatch hot paths test a cached
	// field instead of repeating the interface type assertion per call.
	// engine is never reassigned after construction, so the cached value
	// stays valid for the Coordinate's lifetime.
	// Register a leader-loss hook so the lease is invalidated the instant
	// the engine notices a state transition out of the leader role,
	// rather than waiting for wall-clock expiry of the current lease.
	// Keep the deregister func so Close() can release the callback
	// slot; owners with a shorter lifetime than the engine (tests,
	// one-shot tools) MUST call Close() to avoid leaking a closure
	// pointing into this Coordinate.
	if lp, ok := engine.(raftengine.LeaseProvider); ok {
		c.lp = lp
		c.deregisterLeaseCb = lp.RegisterLeaderLossCallback(func() {
			c.lease.invalidate()
			c.invalidateTimestampWindow()
		})
	}
	return c
}

// Close releases any engine-side registrations (currently the
// leader-loss callback) held by this Coordinate. It is safe to call
// on a nil receiver and multiple times. Owners whose lifetime matches
// the engine's do not need to call Close; owners who discard the
// Coordinate before closing the engine MUST.
func (c *Coordinate) Close() error {
	if c == nil {
		return nil
	}
	if c.deregisterLeaseCb != nil {
		c.deregisterLeaseCb()
		c.deregisterLeaseCb = nil
	}
	return nil
}

// hlcLeaseEntryLen is the byte length of a serialised HLC lease Raft entry:
// 1 tag byte + 8 bytes big-endian int64 ceiling ms.
const hlcLeaseEntryLen = 9 //nolint:mnd

// marshalHLCLeaseRenew encodes a physical ceiling into a Raft log entry.
// Format: [raftEncodeHLCLease][8 bytes big-endian int64 ceiling ms].
func marshalHLCLeaseRenew(ceilingMs int64) []byte {
	out := make([]byte, hlcLeaseEntryLen)
	out[0] = raftEncodeHLCLease
	binary.BigEndian.PutUint64(out[1:], uint64(ceilingMs)) //nolint:gosec // ceilingMs is a Unix ms timestamp, always positive
	return out
}

type CoordinateResponse struct {
	CommitIndex uint64
	CommitTS    uint64
}

type Coordinate struct {
	operationAdmission OperationAdmission
	transactionManager Transactional
	engine             raftengine.Engine
	// lp caches the engine's optional LeaseProvider capability so the
	// LeaseRead hot path (and refreshLeaseAfterDispatch) test a single
	// field for nil instead of performing an interface type assertion on
	// every call. It is set once in NewCoordinatorWithEngine and is nil
	// when the engine does not implement raftengine.LeaseProvider. The
	// engine field is never reassigned after construction, so this stays
	// in sync without a lock.
	lp    raftengine.LeaseProvider
	clock *HLC
	// tsAllocator is an optional TSO-backed timestamp source. It is used only
	// on the leader-side allocation path; follower redirects continue to leave
	// timestamps blank so the eventual leader allocates them.
	tsAllocator TimestampAllocator
	connCache   GRPCConnCache
	log         *slog.Logger
	lease       leaseState
	// hlcRenewalBlocked lets startup code temporarily suppress background HLC
	// lease proposals while another startup-only Raft mutation must run first.
	hlcRenewalBlocked func() bool
	hlcRecoveryMu     sync.Mutex
	// deregisterLeaseCb removes the leader-loss callback registered
	// against engine at construction. Long-lived Coordinates don't
	// need to call it (the engine will be closed after them), but
	// short-lived test coordinators sharing an engine MUST invoke
	// Close() to release the callback slot.
	deregisterLeaseCb func()
	// leaseObserver records lease-read hit/miss outcomes for metrics
	// (nil when no observer is attached; LeaseRead short-circuits the
	// nil check so production does not pay an interface call when
	// monitoring is disabled).
	leaseObserver LeaseReadObserver
	samplerConfig atomic.Pointer[samplerConfig]
}

var _ Coordinator = (*Coordinate)(nil)
var _ AppliedReadTimestampVoucher = (*Coordinate)(nil)
var _ AppliedReadTimestampVoucherRevoker = (*Coordinate)(nil)
var _ AppliedReadTimestampVoucherSupport = (*Coordinate)(nil)

// VouchAppliedReadTimestamp is a no-op for the single-group coordinator. The
// sharded coordinator consumes vouchers before cross-group StartTS validation.
func (c *Coordinate) VouchAppliedReadTimestamp(uint64, AppliedReadTimestampVoucherRef) error {
	return nil
}

// RevokeAppliedReadTimestamp is a no-op for the single-group coordinator.
func (c *Coordinate) RevokeAppliedReadTimestamp(uint64, AppliedReadTimestampVoucherRef) {}

func (c *Coordinate) SupportsAppliedReadTimestampVoucher() bool { return true }

type samplerRouteResolveFunc func(key []byte) (uint64, bool)

type samplerConfig struct {
	sampler keyviz.Sampler
	routeID uint64
	resolve samplerRouteResolveFunc
}

type Coordinator interface {
	Dispatch(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error)
	IsLeader() bool
	VerifyLeader(ctx context.Context) error
	LinearizableRead(ctx context.Context) (uint64, error)
	RaftLeader() string
	IsLeaderForKey(key []byte) bool
	VerifyLeaderForKey(ctx context.Context, key []byte) error
	RaftLeaderForKey(key []byte) string
	Clock() *HLC
}

// LeaseReadTimeThrough samples Unix time for absolute protocol expirations.
// The applied index, snapshot watermark and future HLC lease ceiling are all
// different from this wall clock.
func LeaseReadTimeThrough(c Coordinator, ctx context.Context) (time.Time, error) {
	if c == nil {
		return time.Time{}, errors.WithStack(ErrLeaderNotFound)
	}
	if timed, ok := c.(interface {
		LeaseReadTime(context.Context) (time.Time, error)
	}); ok {
		instant, err := timed.LeaseReadTime(ctx)
		return instant, errors.WithStack(err)
	}
	if _, err := LeaseReadThrough(c, ctx); err != nil {
		return time.Time{}, err
	}
	return localLeaseTime(c)
}

func localLeaseTime(c Coordinator) (time.Time, error) {
	instant := time.Now().Truncate(time.Millisecond)
	if !c.IsLeader() {
		return time.Time{}, errors.WithStack(ErrLeaderNotFound)
	}
	return instant, nil
}

// LeaseReadableCoordinator is the optional capability implemented by
// coordinators that participate in the leader-local lease read path
// (see docs/design/2026_04_20_implemented_lease_read.md). Callers that want lease reads
// should type-assert to this interface and fall back to
// LinearizableRead when the assertion fails, following the same
// pattern as raftengine.LeaseProvider. Keeping the lease methods OFF
// the Coordinator interface avoids breaking existing external
// implementations that predate the lease-read feature.
type LeaseReadableCoordinator interface {
	LeaseRead(ctx context.Context) (uint64, error)
	LeaseReadForKey(ctx context.Context, key []byte) (uint64, error)
}

// ReadObserver records a key-routed read for KeyViz only. It does
// not establish freshness or fetch data. Callers must not use it for a read
// already observed by LeaseReadForKey or LinearizableReadForKey.
type ReadObserver interface {
	ObserveReadForKey(ctx context.Context, key []byte)
}

// ObserveReadForKeyThrough is a no-op for coordinators without telemetry support.
func ObserveReadForKeyThrough(c Coordinator, ctx context.Context, key []byte) {
	if observer, ok := c.(ReadObserver); ok {
		observer.ObserveReadForKey(ctx, key)
	}
}

// MarkUnattributableClientReadThrough is a no-op without sampler support.
// A zero route ID invalidates read attribution across all routes in the
// serving node's sampler; this does not propagate to other nodes.
func MarkUnattributableClientReadThrough(c Coordinator, routeID uint64) {
	if marker, ok := c.(keyviz.UnattributableClientReadMarker); ok {
		marker.MarkUnattributableClientRead(routeID)
	}
}

// LeaseReadThrough is a helper that calls LeaseRead when the
// coordinator supports it, falling back to LinearizableRead otherwise.
// Adapter call sites use this so they don't have to repeat the
// type-assertion dance.
func LeaseReadThrough(c Coordinator, ctx context.Context) (uint64, error) {
	if lr, ok := c.(LeaseReadableCoordinator); ok {
		idx, err := lr.LeaseRead(ctx)
		return idx, errors.WithStack(err)
	}
	idx, err := c.LinearizableRead(ctx)
	return idx, errors.WithStack(err)
}

// LeaseReadForKeyThrough is the key-routed counterpart of
// LeaseReadThrough.
func LeaseReadForKeyThrough(c Coordinator, ctx context.Context, key []byte) (uint64, error) {
	if lr, ok := c.(LeaseReadableCoordinator); ok {
		idx, err := lr.LeaseReadForKey(ctx, key)
		return idx, errors.WithStack(err)
	}
	idx, err := c.LinearizableRead(ctx)
	return idx, errors.WithStack(err)
}

type leaseFenceContextKey struct{}

func leaseReadObservedByCaller(ctx context.Context) bool {
	return ctx != nil && ctx.Value(leaseFenceContextKey{}) == true
}

// LeaseReadFenceForKeys checks each key owner once when the coordinator
// exposes routing. The caller records the actual reads separately. Keep
// all checks on one deadline, without fanning out a goroutine per key.
func LeaseReadFenceForKeys(ctx context.Context, c Coordinator, keys [][]byte) error {
	if c == nil || ctx == nil || len(keys) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}
	ctx = context.WithValue(ctx, leaseFenceContextKey{}, true)
	if len(keys) > 1 {
		keys = LeaseReadGroupKeys(c, keys)
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if _, err := LeaseReadForKeyThrough(c, ctx, key); err != nil {
			return err
		}
	}
	return errors.WithStack(ctx.Err())
}

// AllGroupsLeaseReadableCoordinator is the optional capability implemented
// by coordinators that own more than one Raft group and can establish the
// lease freshness bound on EVERY group in a single call. Multi-shard read
// handlers (Scan, GSI/whole-table Query) need this because the underlying
// scan visits all intersecting routes across all groups, whereas the plain
// LeaseRead only fences the default group. Single-group coordinators do not
// implement it: LeaseReadAllGroupsThrough falls back to LeaseRead so they
// still issue exactly one lease read.
type AllGroupsLeaseReadableCoordinator interface {
	// LeaseReadAllGroups establishes the lease freshness bound on every
	// group the coordinator owns, failing closed on the first group that
	// cannot confirm its lease. The freshness bound is what a multi-shard
	// read relies on, so a returned error MUST abort the read.
	LeaseReadAllGroups(ctx context.Context) error
}

// AllGroupsLeaseTimestampCoordinator extends the all-group barrier with the
// greatest commit timestamp applied by any fenced group leader.
type AllGroupsLeaseTimestampCoordinator interface {
	LeaseReadAllGroupsTimestamp(ctx context.Context) (uint64, error)
}

// LeaseReadAllGroupsThrough establishes the lease freshness bound across
// every shard group a multi-shard read can touch. When the coordinator owns
// multiple groups (AllGroupsLeaseReadableCoordinator) it fences all of them;
// otherwise it falls back to the single-group LeaseRead path so a
// single-group deployment still issues exactly one lease read. Adapter call
// sites use this for keyless reads (Scan, whole-table/GSI Query fallback)
// that the per-key LeaseReadForKey cannot route to one group.
func LeaseReadAllGroupsThrough(c Coordinator, ctx context.Context) error {
	if ag, ok := c.(AllGroupsLeaseReadableCoordinator); ok {
		return errors.WithStack(ag.LeaseReadAllGroups(ctx))
	}
	_, err := LeaseReadThrough(c, ctx)
	return errors.WithStack(err)
}

// LeaseReadAllGroupsTimestampThrough returns the greatest leader-side commit
// timestamp when the coordinator exposes it. Legacy coordinators still execute
// their all-group barrier and return a zero watermark to their caller.
func LeaseReadAllGroupsTimestampThrough(c Coordinator, ctx context.Context) (uint64, error) {
	if ag, ok := c.(AllGroupsLeaseTimestampCoordinator); ok {
		ts, err := ag.LeaseReadAllGroupsTimestamp(ctx)
		return ts, errors.WithStack(err)
	}
	if err := LeaseReadAllGroupsThrough(c, ctx); err != nil {
		return 0, err
	}
	return 0, nil
}

// GroupRoutableCoordinator is the optional capability implemented by
// coordinators that can resolve the owning Raft group of a key without
// any I/O. Callers that need to lease-check a set of keys use it to
// deduplicate by group: keys that resolve to the same group share one
// lease read instead of issuing one per key. Single-group coordinators
// do not implement it, so callers must fall back to per-key dedup.
type GroupRoutableCoordinator interface {
	// EngineGroupIDForKey returns the owning group ID, or 0 when the
	// key cannot be routed.
	EngineGroupIDForKey(key []byte) uint64
}

// RaftMember describes one member of the Raft group that owns a key. The
// adapter layer uses this read-only view for peer-local side channels whose
// payloads deliberately do not enter the Raft log.
type RaftMember struct {
	NodeID   string
	Address  string
	Suffrage string
}

// RaftMembershipCoordinator is the optional capability implemented by
// coordinators that can expose both cluster-wide and per-key Raft membership.
// It does not establish a read fence; callers must use it only for peer
// discovery and keep correctness decisions behind their own quorum checks.
type RaftMembershipCoordinator interface {
	RaftMembers(ctx context.Context) ([]RaftMember, error)
	RaftMembersForKey(ctx context.Context, key []byte) ([]RaftMember, error)
}

// LeaseReadGroupKey returns a representative key per distinct owning
// group for the supplied keys, so callers can issue one lease read per
// group rather than one per key. The returned slice preserves the order
// of first appearance. When the coordinator does not implement
// GroupRoutableCoordinator (single-group deployments) every distinct key
// is returned unchanged so the caller's per-key dedup still bounds the
// work. Keys that cannot be routed (group ID 0) are never collapsed —
// each is kept as its own representative so the lease check still runs
// and surfaces the routing failure.
// LeaseReadForGroupThrough runs the lease read against an already-resolved group
// when the coordinator supports it, falling back to the key-resolved path.
func LeaseReadForGroupThrough(c Coordinator, ctx context.Context, groupID uint64, key []byte) (uint64, error) {
	if groupID != 0 {
		if lr, ok := c.(groupLeaseReader); ok {
			idx, err := lr.LeaseReadForGroup(ctx, groupID)
			return idx, errors.WithStack(err)
		}
	}
	return LeaseReadForKeyThrough(c, ctx, key)
}

// GroupLeaderRoutableCoordinator is satisfied by coordinators that can answer
// leadership for an already-resolved group id, so a read fence does not have to
// re-derive the group from a representative key.
type GroupLeaderRoutableCoordinator interface {
	IsLeaderForGroup(groupID uint64) bool
	RaftLeaderForGroup(groupID uint64) string
}

// LocalLeaderGroupsCoordinator is the optional capability implemented by
// coordinators that know which data groups this process currently leads.
// Background maintenance uses it to scan only those groups instead of the whole
// keyspace. known is false when the coordinator cannot tell -- a decorator whose
// inner coordinator lacks the capability -- and callers must treat that as
// unknown, not as leading no group: a decorator answering "no groups" there
// silently stopped the Redis TTL-inline migration.
type LocalLeaderGroupsCoordinator interface {
	LocalLeaderGroupIDs() (ids []uint64, known bool)
}

// LocalLeaderGroupIDsThrough returns the data groups c leads, with known false
// when c does not expose the capability. Decorators forward through it so an
// inner coordinator without the capability stays unknown.
func LocalLeaderGroupIDsThrough(c Coordinator) ([]uint64, bool) {
	lg, ok := c.(LocalLeaderGroupsCoordinator)
	if !ok {
		return nil, false
	}
	return lg.LocalLeaderGroupIDs()
}

// LeaseReadGroupTargets collapses targets to one per Raft group, preferring the
// group id a target already carries over re-deriving it from the key bytes. A
// target with GroupID 0 falls back to key resolution, which is what plain
// per-command keys need.
//
// The distinction matters for Redis wide-column ranges: the owner target and the
// legacy raw-prefix target normalize to the same user key, so resolving both from
// bytes would dedup them into a single group and leave the legacy group unfenced.
func LeaseReadGroupTargets(c Coordinator, targets []ReadFenceTarget) []ReadFenceTarget {
	router, ok := c.(GroupRoutableCoordinator)
	if !ok {
		return targets
	}
	out := make([]ReadFenceTarget, 0, len(targets))
	seen := make(map[uint64]struct{}, len(targets))
	for _, target := range targets {
		gid := target.GroupID
		if gid == 0 {
			gid = router.EngineGroupIDForKey(target.Key)
		}
		if gid == 0 {
			// Unroutable: keep it so the lease check runs and fails
			// closed instead of silently skipping the shard.
			out = append(out, target)
			continue
		}
		if _, dup := seen[gid]; dup {
			continue
		}
		seen[gid] = struct{}{}
		// Emit the target unchanged. The id resolved above is only a dedup
		// token: Coordinate returns a synthetic constant from
		// EngineGroupIDForKey so single-group deployments collapse to one
		// lease, and promoting that onto the target would hand a routing
		// path an id no group map contains.
		out = append(out, target)
	}
	return out
}

func LeaseReadGroupKeys(c Coordinator, keys [][]byte) [][]byte {
	router, ok := c.(GroupRoutableCoordinator)
	if !ok {
		return keys
	}
	reps := make([][]byte, 0, len(keys))
	seen := make(map[uint64]struct{}, len(keys))
	for _, key := range keys {
		gid := router.EngineGroupIDForKey(key)
		if gid == 0 {
			// Unroutable: keep it so the lease check runs and fails
			// closed instead of silently skipping the shard.
			reps = append(reps, key)
			continue
		}
		if _, dup := seen[gid]; dup {
			continue
		}
		seen[gid] = struct{}{}
		reps = append(reps, key)
	}
	return reps
}

func (c *Coordinate) Dispatch(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	return admittedOperation(ctx, c.operationAdmission, coordinateSingleGroupID, AdmissionData, func(owned context.Context) (*CoordinateResponse, error) {
		return c.dispatchWithRetry(owned, reqs)
	})
}

func validateLegacyCoordinatorRequest(reqs *OperationGroup[OP]) error {
	if err := validateOperationGroupForDispatch(reqs); err != nil {
		return err
	}
	if reqs.DynamoItemReceipt {
		return ErrDynamoReceiptInactive
	}
	// Single-group production servers use ShardedCoordinator for version CAS.
	if reqs.Elems[0].Op == CompareAndSwap {
		return errors.WithStack(ErrVersionCASUnavailable)
	}
	return nil
}

func (c *Coordinate) dispatchWithRetry(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	if err := validateLegacyCoordinatorRequest(reqs); err != nil {
		return nil, err
	}

	// Wrap the actual dispatch in a bounded retry loop so that transient
	// leader-unavailable errors (no leader resolvable yet, local node just
	// stepped down, forwarded RPC bounced off a stale leader) are absorbed
	// inside the coordinator instead of leaking out through the gRPC API.
	// The gRPC contract is linearizable: a single client call either
	// commits atomically or returns a definitive error. "Leader not found"
	// during a re-election is neither, so we wait briefly for the cluster
	// to re-stabilise. Non-leader errors that exceed the retry budget are
	// surfaced unchanged for callers to observe.
	leaderAssignsTS := coordinatorAssignsTimestamps(reqs)
	deadline := time.Now().Add(dispatchLeaderRetryBudget)
	// Reuse a single Timer across retries. time.After would allocate a
	// fresh timer per iteration whose Go runtime entry lingers until the
	// interval elapses, producing a short-term leak proportional to the
	// retry rate. Under heavy mid-dispatch leader churn this is a hot
	// loop, so we Reset the timer in place instead. Go 1.23+ timer
	// semantics make Reset on an unfired/expired Timer safe without an
	// explicit drain.
	timer := time.NewTimer(dispatchLeaderRetryInterval)
	defer timer.Stop()
	// boundedCtx caps every dispatchOnce call by the retry deadline so
	// that a forward RPC inside redirect (which itself uses
	// context.WithTimeout(ctx, redirectForwardTimeout)) can never run
	// past the advertised dispatchLeaderRetryBudget. Without this bound,
	// a near-expiry iteration could legitimately enter dispatchOnce and
	// then sit in cli.Forward for the full 5s redirectForwardTimeout —
	// the wall-clock check between iterations would trip on the next
	// pass, but the offending call has already exceeded the budget.
	// context.WithDeadline picks the earlier of the caller's deadline
	// and ours, so callers with a tighter deadline still get their
	// own cancellation semantics.
	boundedCtx, cancelBounded := context.WithDeadline(ctx, deadline)
	defer cancelBounded()
	var lastResp *CoordinateResponse
	// lastErr tracks the most recent dispatchOnce result. lastTransientErr
	// separately retains the most recent TRANSIENT leader error we
	// actually observed from a leader-routing failure, distinct from a
	// context.DeadlineExceeded that boundedCtx propagates when our
	// retry budget fires mid-attempt. The distinction matters for the
	// final surfaced error: see finalDispatchErr.
	var lastErr, lastTransientErr error
	for {
		lastResp, lastErr = c.dispatchOnce(boundedCtx, reqs)
		// A successful dispatch means the commit already happened on
		// the raft FSM. Do NOT let a racing caller cancellation
		// convert that success into a reported failure: returning
		// ctx.Err() now would mask the commit, and a client that
		// retries a non-idempotent write could observe duplicate
		// effects. This ordering MUST run before the ctx.Err() check
		// below.
		if lastErr == nil {
			return lastResp, nil
		}
		// A canceled RPC may already have committed on the leader. Preserve
		// the unknown decision instead of replacing it with ctx.Err().
		// Caller cancellation takes precedence over ordinary dispatch
		// failures, but it cannot turn an unknown commit into a claimed
		// non-effect. The helper preserves that distinction.
		if err := callerCancellationUnlessOutcomeUnknown(ctx, lastErr); err != nil {
			return lastResp, errors.WithStack(err)
		}
		if !shouldRetryDispatch(lastErr) {
			return lastResp, finalDispatchErr(lastErr, lastTransientErr, deadline)
		}
		lastTransientErr = lastErr
		if !time.Now().Before(deadline) {
			return lastResp, lastErr
		}
		if err := prepareDispatchRetry(ctx, reqs, leaderAssignsTS, timer, deadline); err != nil {
			return lastResp, err
		}
		// Re-check the deadline AFTER the back-off sleep. If the budget
		// expired while we slept, do not start another dispatchOnce —
		// boundedCtx would just cancel it immediately, but exiting here
		// keeps the surfaced error as the last transient leader signal
		// instead of a context-deadline error from inside the gRPC
		// stack.
		if !time.Now().Before(deadline) {
			return lastResp, lastErr
		}
	}
}

func callerCancellationUnlessOutcomeUnknown(ctx context.Context, lastErr error) error {
	if errors.Is(lastErr, ErrTransactionOutcomeUnknown) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// coordinatorAssignsTimestamps reports whether the caller expects the
// coordinator to mint StartTS/CommitTS on this dispatch. When true, each
// retry MUST reset the timestamps back to zero so dispatchOnce re-issues
// against the post-churn leader's HLC.
func coordinatorAssignsTimestamps(reqs *OperationGroup[OP]) bool {
	if !reqs.IsTxn {
		return false
	}
	return reqs.StartTS == 0
}

// shouldRetryDispatch reports whether Dispatch should loop again on the
// error returned by dispatchOnce. Only transient leader-unavailable
// signals qualify; a nil error and every other non-retryable error
// (write conflict, validation, etc.) must surface unchanged.
func shouldRetryDispatch(err error) bool {
	if err == nil {
		return false
	}
	return isTransientLeaderError(err)
}

// finalDispatchErr picks the error Dispatch surfaces when the retry
// loop terminates via shouldRetryDispatch == false. There are two
// cases:
//
//   - The attempt returned a genuine non-transient error (write
//     conflict, validation failure, etc.) while the budget was still
//     healthy. Return lastErr unchanged; the caller needs the real
//     failure reason, not a stale leader signal.
//   - Our bounded retry budget fired mid-attempt, so dispatchOnce
//     propagates a context.DeadlineExceeded from boundedCtx rather
//     than a genuine failure. That deadline is just how the retry
//     loop noticed it ran out; the *actual* failure mode is the
//     transient leader churn we saw during the window. Return
//     lastTransientErr so clients see "leader unavailable" instead
//     of an internal gRPC timeout after bounded retries.
//
// The time.Now() check distinguishes the two: if now ≥ deadline, the
// budget is exhausted and the most recent non-transient lastErr is
// the deadline marker, not a real business error.
func finalDispatchErr(lastErr, lastTransientErr error, deadline time.Time) error {
	if errors.Is(lastErr, ErrTransactionOutcomeUnknown) {
		return lastErr
	}
	if lastTransientErr != nil && !time.Now().Before(deadline) {
		return lastTransientErr
	}
	return lastErr
}

// waitForDispatchRetry sleeps for interval on timer or until ctx fires,
// whichever comes first. A ctx cancellation returns a wrapped ctx.Err()
// so gRPC clients can distinguish "I gave up waiting" from "cluster is
// unavailable"; timer expiry returns nil and the caller loops again.
//
// The sleep is additionally capped at time.Until(deadline). Without
// that cap, a caller that hits the retry budget with <interval left
// would sleep the full interval — pushing total Dispatch latency up
// to one dispatchLeaderRetryInterval past the advertised
// dispatchLeaderRetryBudget. Capping keeps the budget strictly
// bounded: on return the caller's next time.Now().Before(deadline)
// check trips and the loop exits with the last transient error.
func waitForDispatchRetry(ctx context.Context, timer *time.Timer, interval time.Duration, deadline time.Time) error {
	sleep := interval
	if until := time.Until(deadline); until > 0 && until < sleep {
		sleep = until
	}
	timer.Reset(sleep)
	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-timer.C:
		return nil
	}
}

// prepareDispatchRetry groups the pre-back-off bookkeeping Dispatch
// must do between attempts: clear StartTS/CommitTS when the caller
// asked the coordinator to mint them (so the next dispatchOnce issues
// against the post-churn HLC instead of a stale timestamp that could
// trip fsm.validateConflicts), then sleep one retry interval — or
// return ctx.Err() wrapped if the caller cancels during the sleep.
// Factored out of Dispatch to keep that function's cyclomatic
// complexity under the cyclop threshold without shuffling semantics.
func prepareDispatchRetry(ctx context.Context, reqs *OperationGroup[OP], leaderAssignsTS bool, timer *time.Timer, deadline time.Time) error {
	if leaderAssignsTS {
		reqs.StartTS = 0
		reqs.CommitTS = 0
	}
	return waitForDispatchRetry(ctx, timer, dispatchLeaderRetryInterval, deadline)
}

// dispatchOnce runs a single Dispatch attempt without retry. It is the
// transactional unit retried by Dispatch on transient leader errors.
//
// StartTS issuance is intentionally inside the per-attempt path: if a
// previous attempt was rejected by a stale leader, the new leader's
// HLC must mint a fresh StartTS so it floors above any committed
// physical-ceiling lease. Re-using the previous StartTS could violate
// monotonicity across the leader transition.
func (c *Coordinate) dispatchOnce(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	return admittedOperation(ctx, c.operationAdmission, coordinateSingleGroupID, AdmissionData, func(owned context.Context) (*CoordinateResponse, error) {
		return c.dispatchAdmitted(owned, reqs)
	})
}

func (c *Coordinate) dispatchAdmitted(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	if !c.IsLeader() {
		c.observeElems(reqs.Elems, reqs.KeyVizLabel)
		return c.redirect(ctx, reqs)
	}

	if reqs.IsTxn && reqs.StartTS == 0 {
		// Leader-only timestamp issuance to avoid divergence across shards.
		// When the leader assigns StartTS, also clear any caller-provided
		// CommitTS so dispatchTxn generates both timestamps consistently.
		// A caller-supplied CommitTS without a matching StartTS could produce
		// CommitTS <= StartTS (an invalid transaction).
		startTS, err := c.nextStartTS(ctx)
		if err != nil {
			return nil, err
		}
		reqs.StartTS = startTS
		reqs.CommitTS = 0
	}

	// Sample the clock AND the lease generation BEFORE dispatching.
	//   * dispatchStart: any real quorum confirmation happens at or
	//     after this instant, so using it as the lease-extension base
	//     is strictly conservative (window can only be SHORTER than
	//     the actual safety window, never longer). Sampled from the
	//     monotonic-raw clock so NTP slew/step cannot push the lease
	//     past its true safety window (see internal/monoclock).
	//   * expectedGen: if a leader-loss callback fires between this
	//     sample and the post-dispatch extend, the generation will
	//     have advanced; extend(expectedGen) will see the mismatch
	//     and refuse to resurrect the lease. Capturing gen INSIDE
	//     extend would observe the post-invalidate value as current.
	dispatchStart := monoclock.Now()
	expectedGen := c.lease.generation()
	var resp *CoordinateResponse
	var err error
	if reqs.IsTxn {
		resp, err = c.dispatchTxn(ctx, reqs.Elems, reqs.ReadKeys, reqs.StartTS, reqs.CommitTS, reqs.PrevCommitTS, reqs.ObservedRouteVersion, reqs.KeyVizLabel, reqs.PrimaryKey, reqs.TxnAttemptID)
	} else {
		resp, err = c.dispatchRaw(ctx, reqs.Elems, reqs.KeyVizLabel, reqs.OperationID)
	}
	c.refreshLeaseAfterDispatch(resp, err, dispatchStart, expectedGen)
	return resp, err
}

// isTransientLeaderError reports whether err is a transient
// leader-unavailable signal worth retrying inside Dispatch.
//
// Three distinct conditions qualify:
//   - ErrLeaderNotFound — no leader address resolvable on this node yet
//     (election in progress, or the previous leader stepped down and the
//     successor has not propagated). Recoverable as soon as a new leader
//     publishes its identity.
//   - isLeadershipLossError — the etcd/raft engine rejected a Propose
//     because it just lost leadership (ErrNotLeader / ErrLeadershipLost
//     / ErrLeadershipTransferInProgress). Recoverable by re-routing
//     through the new leader (redirect path).
//   - A locally typed leadership rejection before submission.
//
// Business-logic failures (write conflict, validation, etc.) are NOT
// covered here — those must surface to the caller unchanged so client
// retry logic can distinguish "system was unavailable" from "your write
// was rejected on its merits".
func isTransientLeaderError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrTransactionOutcomeUnknown) {
		return false
	}
	if errors.Is(err, ErrLeaderNotFound) {
		return true
	}
	return isLeadershipLossError(err)
}

// refreshLeaseAfterDispatch extends the lease only when the dispatch
// produced a real Raft commit. CommitIndex == 0 means the underlying
// transaction manager short-circuited (empty-input Commit, no-op
// Abort), and refreshing would be unsound because no quorum
// confirmation happened.
//
// On err != nil the lease is invalidated ONLY when isLeadershipLossError
// reports a real leadership-loss signal (non-leader rejection,
// ErrLeadershipLost, transfer-in-progress). Business-logic failures
// such as write conflicts or validation errors are NOT leadership
// signals and must not invalidate the lease -- doing so would force
// every subsequent read onto the slow LinearizableRead path and defeat
// the lease's purpose. RegisterLeaderLossCallback plus the
// State()==StateLeader fast-path guard cover real leader loss.
func (c *Coordinate) refreshLeaseAfterDispatch(resp *CoordinateResponse, err error, dispatchStart monoclock.Instant, expectedGen uint64) {
	if err != nil {
		// Only invalidate on errors that actually signal leadership
		// loss. Write conflicts and validation errors are business-
		// logic failures that do NOT mean this node stopped being
		// leader; invalidating for them would force every subsequent
		// read into the slow LinearizableRead path and defeat the
		// lease. Engine.RegisterLeaderLossCallback and the fast-path
		// State() == StateLeader guard cover real leader loss.
		if isLeadershipLossError(err) {
			c.lease.invalidate()
		}
		return
	}
	if resp == nil || resp.CommitIndex == 0 {
		return
	}
	if c.lp == nil {
		return
	}
	c.lease.extend(dispatchStart.Add(c.lp.LeaseDuration()), expectedGen)
}

func (c *Coordinate) IsLeader() bool {
	return isLeaderEngine(c.engine)
}

func (c *Coordinate) IsTimestampLeader() bool {
	return c.IsLeader()
}

func (c *Coordinate) invalidateTimestampWindow() {
	if c == nil {
		return
	}
	invalidateTimestampWindow(c.tsAllocator)
}

// IsLeaderAcceptingWrites reports whether this node is leader and not currently
// transferring leadership. Background proposers should gate on this to avoid
// piling up dropped proposals while a transfer is in flight.
func (c *Coordinate) IsLeaderAcceptingWrites() bool {
	return isLeaderAcceptingWrites(c.engine)
}

func (c *Coordinate) VerifyLeader(ctx context.Context) error {
	return verifyLeaderEngineCtx(ctx, c.engine)
}

// RaftLeader returns the current leader's address as known by this node.
func (c *Coordinate) RaftLeader() string {
	return leaderAddrFromEngine(c.engine)
}

func (c *Coordinate) Clock() *HLC {
	return c.clock
}

// ProposeHLCLease proposes a new physical ceiling to the Raft cluster.
// Only the current leader should call this; followers silently ignore
// proposals from non-leaders via Raft's leader-only write guarantee.
//
// A successful propose is a quorum-acked Raft commit, exactly the same
// confirmation Dispatch relies on, so it also warms the leader-local
// read lease. The lease-extension base (dispatchStart) and the
// invalidation generation are sampled BEFORE the propose, mirroring
// refreshLeaseAfterDispatch: the window can only ever be SHORTER than
// the true safety window, and a leader-loss callback that fires during
// the propose advances the generation so extend refuses to resurrect a
// stale lease. This is the background warm-up that flattens the
// read-only lease-expiry sawtooth on idle-write workloads -- no extra
// goroutine, no change to the lease window/duration semantics.
//
// On a leadership-loss propose error the lease is invalidated eagerly,
// mirroring refreshLeaseAfterDispatch's error branch exactly: when
// Propose returns the loss before the async RegisterLeaderLossCallback
// fires, a stale-warm lease must not survive on a non-leader node for
// the callback latency window. Non-leadership errors (no quorum,
// validation) are NOT leadership signals and must not tear down a warm
// lease -- doing so would force every read onto the slow path.
func (c *Coordinate) ProposeHLCLease(ctx context.Context, ceilingMs int64) error {
	dispatchStart := monoclock.Now()
	expectedGen := c.lease.generation()
	_, err := admittedOperation(ctx, c.operationAdmission, coordinateSingleGroupID, AdmissionHLC, func(owned context.Context) (*raftengine.ProposalResult, error) {
		return c.engine.Propose(owned, marshalHLCLeaseRenew(ceilingMs))
	})
	if err != nil {
		if isLeadershipLossError(err) {
			c.lease.invalidate()
		}
		return errors.WithStack(err)
	}
	c.extendLeaseAfterRenewal(dispatchStart, expectedGen)
	return nil
}

func (c *Coordinate) RecoverHLCLease(ctx context.Context) error {
	if c == nil || c.clock == nil {
		return errors.WithStack(errHLCLeaseRecoveryUnavailable)
	}
	c.hlcRecoveryMu.Lock()
	defer c.hlcRecoveryMu.Unlock()
	if !hlcCeilingExhausted(c.clock) {
		return nil
	}
	if !c.IsLeaderAcceptingWrites() {
		return errors.WithStack(errHLCLeaseRecoveryUnavailable)
	}
	if c.hlcRenewalBlocked != nil && c.hlcRenewalBlocked() {
		return errors.WithStack(errHLCLeaseRecoveryBlocked)
	}
	rctx, cancel := hlcRecoveryContext(ctx)
	defer cancel()
	ceilingMs := hlcRecoveryCeiling(c.clock)
	return errors.Wrap(c.ProposeHLCLease(rctx, ceilingMs), "recover hlc lease")
}

// extendLeaseAfterRenewal warms the read lease after a successful HLC
// ceiling propose. It is the renewal-path counterpart of
// refreshLeaseAfterDispatch's success branch: the propose was a
// quorum-acked commit, so the lease can be extended by LeaseDuration
// measured from dispatchStart (sampled before the propose). extend
// rejects the refresh if expectedGen no longer matches -- i.e. a
// leader-loss invalidation raced the propose -- so a node that stopped
// being leader during the propose cannot widen its lease-read window.
func (c *Coordinate) extendLeaseAfterRenewal(dispatchStart monoclock.Instant, expectedGen uint64) {
	lp, ok := c.engine.(raftengine.LeaseProvider)
	if !ok {
		return
	}
	c.lease.extend(dispatchStart.Add(lp.LeaseDuration()), expectedGen)
}

// RunHLCLeaseRenewal runs a background loop that periodically proposes a new
// physical ceiling to the Raft cluster while this node is the leader.
//
// The ceiling is set to now + hlcPhysicalWindowMs and is renewed every
// hlcRenewalInterval. While renewals keep succeeding, the committed ceiling and
// NextFenced fail-closed check prevent timestamp issuance after the safe window
// has expired.
//
// RunHLCLeaseRenewal blocks until ctx is cancelled; call it in a goroutine.
func (c *Coordinate) RunHLCLeaseRenewal(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	var children sync.WaitGroup
	defer children.Wait()
	// Schedule relative to proposal launch, not completion. A renewal proposal
	// may legitimately take longer than hlcRenewalInterval under load; letting
	// the next tick launch a fresher ceiling keeps logical counter headroom
	// available while the older proposal is still bounded by its own timeout.
	timer := time.NewTimer(hlcRenewalInterval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			if c.hlcRenewalBlocked != nil && c.hlcRenewalBlocked() {
				timer.Reset(hlcRenewalInterval)
				continue
			}
			if c.IsLeaderAcceptingWrites() {
				children.Add(1)
				go func() {
					defer children.Done()
					<-c.renewHLCLeaseAsync(ctx)
				}()
			}
			timer.Reset(hlcRenewalInterval)
		case <-ctx.Done():
			return
		}
	}
}

func (c *Coordinate) renewHLCLeaseAsync(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	ceilingMs := time.Now().UnixMilli() + hlcPhysicalWindowMs
	go func() {
		defer close(done)
		pctx, cancel := context.WithTimeout(ctx, hlcRenewalProposalTimeout)
		defer cancel()
		if err := c.ProposeHLCLease(pctx, ceilingMs); err != nil {
			c.log.WarnContext(ctx, "hlc lease renewal failed",
				slog.Int64("ceiling_ms", ceilingMs),
				slog.Any("err", err),
			)
		}
	}()
	return done
}

func (c *Coordinate) IsLeaderForKey(_ []byte) bool {
	return c.IsLeader()
}

// LeadershipForKey reports local leadership and the current Raft term for the
// single group that owns every key handled by Coordinate.
func (c *Coordinate) LeadershipForKey(_ []byte) (bool, uint64) {
	return leadershipForEngine(c.engine)
}

// GroupLeadership reports leadership for Coordinate's single Raft group.
func (c *Coordinate) GroupLeadership(_ uint64) (bool, uint64) {
	return leadershipForEngine(c.engine)
}

func (c *Coordinate) VerifyLeaderForKey(ctx context.Context, _ []byte) error {
	return c.VerifyLeader(ctx)
}

func (c *Coordinate) RaftLeaderForKey(_ []byte) string {
	return c.RaftLeader()
}

func (c *Coordinate) LinearizableRead(ctx context.Context) (uint64, error) {
	return linearizableReadEngineCtx(ctx, c.engine)
}

func (c *Coordinate) LinearizableReadForKey(ctx context.Context, key []byte) (uint64, error) {
	c.observeRead(ctx, key)
	return c.LinearizableRead(ctx)
}

// ObserveReadForKey records leader-local KeyViz evidence without a Raft read.
func (c *Coordinate) ObserveReadForKey(ctx context.Context, key []byte) {
	if c != nil && c.IsLeaderForKey(key) {
		c.observeRead(ctx, key)
	}
}

func (c *Coordinate) MarkUnattributableClientRead(routeID uint64) {
	if cfg := c.samplerSnapshot(); cfg != nil {
		if marker, ok := cfg.sampler.(keyviz.UnattributableClientReadMarker); ok {
			marker.MarkUnattributableClientRead(routeID)
		}
	}
}

// LeaseRead returns a read fence backed by a leader-local lease when
// available, falling back to a full LinearizableRead when no fast
// path is live or the engine does not implement LeaseProvider.
//
// The PRIMARY lease path is maintained inside the engine from ongoing
// MsgAppResp / MsgHeartbeatResp traffic, so that path does not rely
// on callers sampling time.Now() before the slow path to "extend" a
// lease afterwards. The earlier pre-read sampling was racy under
// congestion: if a LinearizableRead took longer than LeaseDuration,
// the extension would land already expired and the lease never
// warmed up. The engine-driven anchor is refreshed every heartbeat
// independent of read latency.
//
// The SECONDARY caller-side lease remains as a rollout fallback,
// still populated by the original pre-read sampling; it covers the
// narrow window between startup and the first quorum heartbeat round
// landing on the engine.
//
// The returned index is the engine's current applied index (fast
// path) or the index returned by LinearizableRead (slow path).
// Callers that resolve timestamps via store.LastCommitTS may discard
// the value.
func (c *Coordinate) LeaseRead(ctx context.Context) (uint64, error) {
	lp := c.lp
	if lp == nil {
		return c.LinearizableRead(ctx)
	}
	leaseDur := lp.LeaseDuration()
	if leaseDur <= 0 {
		// Misconfigured tick settings: lease is disabled.
		return c.LinearizableRead(ctx)
	}
	fence, ready := leaseReadFenceStart(c.engine)
	if !ready {
		c.lease.invalidate()
		c.observeLeaseRead(false)
		return c.LinearizableRead(ctx)
	}
	// Single monoclock.Now() sample so the primary, secondary, and
	// extension steps all reason about the same monotonic-raw instant.
	// Using CLOCK_MONOTONIC_RAW (via internal/monoclock) keeps the
	// lease-vs-safety-window comparison immune to NTP rate adjustment
	// and wall-clock steps; a misconfigured time daemon cannot slip
	// the lease past electionTimeout - leaseSafetyMargin.
	now := monoclock.Now()
	state := c.engine.State()
	expectedGen := c.lease.generation()
	if index, ok := c.leaseFastIndex(lp, state, now, leaseDur, fence); ok {
		c.observeLeaseRead(true)
		return index, nil
	}
	c.observeLeaseRead(false)
	idx, err := c.LinearizableRead(ctx)
	if err != nil {
		if isLeadershipLossError(err) {
			c.lease.invalidate()
		}
		return 0, err
	}
	c.lease.extend(now.Add(leaseDur), expectedGen)
	return idx, nil
}

func (c *Coordinate) leaseFastIndex(lp raftengine.LeaseProvider, state raftengine.State,
	now monoclock.Instant, leaseDur time.Duration, fence leaseReadFence,
) (uint64, bool) {
	// The caller lease covers the first read after startup, before a quorum
	// heartbeat has populated LastQuorumAck.
	if !engineLeaseAckValid(state, lp.LastQuorumAck(), now, leaseDur) &&
		(!c.lease.valid(now) || state != raftengine.StateLeader) {
		return 0, false
	}
	index := lp.AppliedIndex()
	if leaseReadFenceValid(c.engine, fence) {
		return index, true
	}
	c.lease.invalidate()
	return 0, false
}

// observeLeaseRead forwards a hit / miss signal to the configured
// LeaseReadObserver. Nil-safe so the LeaseRead hot path stays a
// single branch on a real nil interface (typed-nil is normalised at
// wiring time in WithLeaseReadObserver).
func (c *Coordinate) observeLeaseRead(hit bool) {
	if c.leaseObserver != nil {
		c.leaseObserver.ObserveLeaseRead(hit)
	}
}

// engineLeaseAckValid returns whether the engine-driven lease anchor
// published via LastQuorumAck is fresh enough to serve a leader-local
// read. Enforces the safety contract from raftengine.LeaseProvider:
//   - local state must be Leader
//   - now must be a real reading; a zero now signals that the
//     caller's monoclock.Now() read failed (e.g. clock_gettime denied
//     under seccomp) and the lease fast path must fail closed
//   - ack must be non-zero (a quorum was ever observed)
//   - ack must not be after now (defensive guard: the monotonic-raw
//     clock cannot go backwards, but a zero / bogus ack reading should
//     still fail closed)
//   - now − ack must be strictly less than leaseDur
//
// Both ack and now are monoclock.Instant readings from
// CLOCK_MONOTONIC_RAW, so the comparison is immune to NTP rate
// adjustment and wall-clock steps. See docs/lease_read_design.md §3.2
// for why the raw monotonic source matters once leaseSafetyMargin is
// tightened below ~5 ms.
func engineLeaseAckValid(state raftengine.State, ack, now monoclock.Instant, leaseDur time.Duration) bool {
	if state != raftengine.StateLeader || now.IsZero() || ack.IsZero() || ack.After(now) {
		return false
	}
	return now.Sub(ack) < leaseDur
}

func (c *Coordinate) LeaseReadForKey(ctx context.Context, key []byte) (uint64, error) {
	if !leaseReadObservedByCaller(ctx) {
		c.observeRead(ctx, key)
	}
	return c.LeaseRead(ctx)
}

// coordinateSingleGroupID is the synthetic group ID a single-group
// Coordinate reports for every key. It only needs to be a stable
// non-zero value so LeaseReadGroupKeys collapses all keys into one lease
// read; the value is never used to address a real Raft group here.
const coordinateSingleGroupID = 1

// EngineGroupIDForKey makes Coordinate satisfy GroupRoutableCoordinator.
// A Coordinate fronts exactly one Raft group, so every key maps to the
// same group and batched lease checks collapse to a single read.
func (c *Coordinate) EngineGroupIDForKey(_ []byte) uint64 {
	return coordinateSingleGroupID
}

func (c *Coordinate) allocateTimestamp(ctx context.Context, label string) (uint64, error) {
	return c.allocateTimestampAfter(ctx, label, 0)
}

func (c *Coordinate) allocateTimestampAfter(ctx context.Context, label string, min uint64) (uint64, error) {
	return admittedOperation(ctx, c.operationAdmission, coordinateSingleGroupID, AdmissionAllocator, func(owned context.Context) (uint64, error) {
		return c.allocateAdmittedTimestampAfter(owned, label, min)
	})
}

func (c *Coordinate) allocateAdmittedTimestampAfter(ctx context.Context, label string, min uint64) (uint64, error) {
	if min == ^uint64(0) {
		return 0, errors.Wrap(ErrTxnCommitTSRequired, label)
	}
	if allocator, ok := resolveTimestampAllocator(c.tsAllocator); ok {
		if min > 0 {
			return nextTimestampAfterFromAllocator(ctx, allocator, min, label)
		}
		return nextTimestampFromAllocator(ctx, allocator, label)
	}
	if c.clock == nil {
		return 0, errors.Wrap(ErrTSOClockNil, label)
	}
	if min > 0 {
		c.clock.Observe(min)
	}
	return nextFencedWithRecovery(ctx, c.clock, c, label)
}

// Next makes Coordinate usable as a TimestampAllocator for adapter helpers.
func (c *Coordinate) Next(ctx context.Context) (uint64, error) {
	return c.allocateTimestamp(ctx, "allocate coordinator timestamp")
}

func (c *Coordinate) NextAfter(ctx context.Context, min uint64) (uint64, error) {
	return c.allocateTimestampAfter(ctx, "allocate coordinator timestamp after observed ts", min)
}

func (c *Coordinate) nextStartTS(ctx context.Context) (uint64, error) {
	ts, err := c.allocateTimestamp(ctx, "allocate startTS")
	if err != nil {
		return 0, err
	}
	return ts, nil
}

// resolveDispatchCommitTS centralises the commit-ts allocation for
// dispatchTxn so the function stays under the nestif cyclomatic
// budget. When commitTS == 0 it allocates a fresh ts via NextFenced
// (with an Observe-and-retry path when the first allocation is not
// strictly above startTS); otherwise it Observes the caller-supplied
// ts to keep HLC monotonic.
func (c *Coordinate) resolveDispatchCommitTS(ctx context.Context, commitTS, startTS uint64) (uint64, error) {
	if commitTS != 0 {
		if c.clock != nil {
			c.clock.Observe(commitTS)
		}
		return commitTS, nil
	}
	next, err := c.allocateTimestampAfter(ctx, "allocate commitTS", startTS)
	if err != nil {
		return 0, err
	}
	if next > startTS {
		return next, nil
	}
	if c.clock != nil {
		c.clock.Observe(startTS)
	}
	retry, err := c.allocateTimestampAfter(ctx, "re-allocate commitTS after Observe", startTS)
	if err != nil {
		return 0, err
	}
	return retry, nil
}

func (c *Coordinate) dispatchTxn(ctx context.Context, reqs []*Elem[OP], readKeys [][]byte, startTS uint64, commitTS uint64, prevCommitTS uint64, observedRouteVersion uint64, label keyviz.Label, selectedPrimary ...[]byte) (*CoordinateResponse, error) {
	if len(readKeys) > maxReadKeys {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	primary := primaryKeyForElems(reqs)
	if len(selectedPrimary) != 0 && len(selectedPrimary[0]) != 0 {
		primary = selectedPrimary[0]
	}
	if len(primary) == 0 {
		return nil, errors.WithStack(ErrTxnPrimaryKeyRequired)
	}

	resolvedCommitTS, err := c.resolveDispatchCommitTS(ctx, commitTS, startTS)
	if err != nil {
		return nil, err
	}
	commitTS = resolvedCommitTS
	if commitTS <= startTS {
		return nil, errors.WithStack(ErrTxnCommitTSRequired)
	}
	if err := ValidateElemCommitTSPatches(reqs, commitTS); err != nil {
		return nil, err
	}
	c.observeElems(reqs, label)

	// ReadKeys are included in the Raft log entry so the FSM validates
	// read-write conflicts atomically under applyMu, eliminating the TOCTOU
	// window that exists between the adapter's pre-Raft validateReadSet call
	// and FSM application. The adapter's validateReadSet is kept as a fast
	// path to fail early without a Raft round-trip, but the FSM check is
	// the authoritative, serializable validation. prevCommitTS, when set,
	// carries the option-2 one-phase dedup probe key for a retry that reuses
	// a failed attempt's write set.
	r, err := c.transactionManager.Commit(ctx, []*pb.Request{
		onePhaseTxnRequestWithPrevCommit(startTS, commitTS, prevCommitTS, primary, reqs, readKeys, observedRouteVersion, nil, operationIDFromTxnOptions(selectedPrimary)),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return &CoordinateResponse{
		CommitIndex: r.CommitIndex,
		CommitTS:    commitTS,
	}, nil
}

func operationIDFromTxnOptions(options [][]byte) []byte {
	if len(options) > 1 {
		return options[1]
	}
	return nil
}

func (c *Coordinate) dispatchRaw(ctx context.Context, req []*Elem[OP], label keyviz.Label, operationID []byte) (*CoordinateResponse, error) {
	muts := make([]*pb.Mutation, 0, len(req))
	for _, elem := range req {
		mut := elemToMutation(elem)
		c.observeMutation(mut, label)
		muts = append(muts, mut)
	}

	ts, err := c.allocateTimestamp(ctx, "allocate raw dispatch ts")
	if err != nil {
		return nil, err
	}
	logs := []*pb.Request{{
		IsTxn:                       false,
		Phase:                       pb.Phase_NONE,
		Ts:                          ts,
		Mutations:                   muts,
		TimestampBindingOperationId: append([]byte(nil), operationID...),
	}}

	r, err := c.transactionManager.Commit(ctx, logs)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &CoordinateResponse{
		CommitIndex: r.CommitIndex,
		CommitTS:    ts,
	}, nil
}

// observeElems records write evidence for a dispatch under the adapter label
// WithKeyVizLabel stamped on it. The sampler keeps the label only when its
// KeyVizLabelsEnabled option is set and folds it into the legacy row
// otherwise.
func (c *Coordinate) observeElems(elems []*Elem[OP], label keyviz.Label) {
	if c == nil {
		return
	}
	for _, elem := range elems {
		c.observeMutation(elemToMutation(elem), label)
	}
}

// ObserveForwardedRequests records leader-side sampling evidence for writes
// that entered through a follower and were committed via Internal.Forward.
func (c *Coordinate) ObserveForwardedRequests(reqs []*pb.Request) {
	if c == nil {
		return
	}
	for _, req := range reqs {
		// Same abort-cleanup exclusion as the sharded observer: an ABORT still
		// lists the user keys so the FSM can clear their intents, but those
		// writes were rolled back and must not become hot-key evidence.
		if req == nil || !forwardedRequestRecordsUserWrites(req) {
			continue
		}
		for _, mut := range req.Mutations {
			if mut == nil || isTxnMetaKey(mut.Key) {
				continue
			}
			// The follower that took the request knew its adapter; the
			// forwarded wire request does not carry it.
			c.observeMutation(mut, keyviz.LabelLegacy)
		}
	}
}

func (c *Coordinate) observeMutation(mut *pb.Mutation, label keyviz.Label) {
	cfg := c.samplerSnapshot()
	if cfg == nil || mut == nil {
		return
	}
	routeID, sampleKey, ok := cfg.routeForKey(mut.Key)
	if !ok {
		return
	}
	cfg.sampler.Observe(routeID, sampleKey, keyviz.OpWrite, len(mut.Value), label)
}

// observeRead records read evidence under the adapter label WithKeyVizLabel
// put on ctx, or the legacy label when there is none.
func (c *Coordinate) observeRead(ctx context.Context, key []byte) {
	cfg := c.samplerSnapshot()
	if cfg == nil {
		return
	}
	routeID, sampleKey, ok := cfg.routeForKey(key)
	if !ok {
		return
	}
	cfg.sampler.Observe(routeID, sampleKey, keyviz.OpRead, 0, keyVizLabelFromContext(ctx))
}

func (c *Coordinate) samplerSnapshot() *samplerConfig {
	if c == nil {
		return nil
	}
	cfg := c.samplerConfig.Load()
	if cfg == nil || cfg.sampler == nil {
		return nil
	}
	return cfg
}

func (cfg *samplerConfig) routeForKey(key []byte) (uint64, []byte, bool) {
	sampleKey := RouteKey(key)
	if cfg.resolve != nil {
		routeID, ok := cfg.resolve(sampleKey)
		return routeID, sampleKey, ok && routeID != 0
	}
	return cfg.routeID, sampleKey, cfg.routeID != 0
}

// toRawRequest builds a forwarded raw Request for the redirect path
// (follower → leader Internal.Forward). The leader stamps Ts on
// arrival via adapter.Internal.stampRawTimestamps, so the follower
// MUST leave Ts == 0 here.
//
// Two reasons this is the right contract:
//  1. HLC invariant — persistence timestamps are issued exclusively
//     by the Raft leader (see CLAUDE.md "Timestamp Oracle"). Calling
//     NextFenced on the follower's clock both violates that invariant
//     and produces a ts the leader's HLC has not observed.
//  2. HLC-4 (iii) fence — a follower whose physicalCeiling is stale
//     (lease entry not yet applied / wall has caught up locally)
//     would return ErrCeilingExpired here even when the actual
//     leader has already renewed its ceiling, spuriously failing
//     follower-routed raw writes during follower lag or
//     re-election. Regression: TestToRawRequestLeavesTsForLeaderStamping.
//
// The returned Request is structurally identical to the pre-stamping
// shape the leader's stampRawTimestamps already handles for Ts == 0
// (see adapter/internal.go).
func (c *Coordinate) toRawRequest(req *Elem[OP]) *pb.Request {
	switch req.Op {
	case Put:
		return &pb.Request{
			IsTxn: false,
			Phase: pb.Phase_NONE,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   req.Key,
					Value: req.Value,
				},
			},
		}

	case Del:
		return &pb.Request{
			IsTxn: false,
			Phase: pb.Phase_NONE,
			Mutations: []*pb.Mutation{
				{
					Op:  pb.Op_DEL,
					Key: req.Key,
				},
			},
		}

	case DelPrefix:
		return &pb.Request{
			IsTxn: false,
			Phase: pb.Phase_NONE,
			Mutations: []*pb.Mutation{
				{
					Op:  pb.Op_DEL_PREFIX,
					Key: req.Key,
				},
			},
		}
	case CompareAndSwap:
		panic("compare-and-swap requires a transaction")
	}

	panic("unreachable")
}

var ErrInvalidRequest = errors.New("invalid request")

// MaxReadKeys bounds the physical read set in a transaction request, including
// staged-visibility aliases. S3 completion must support all 10,000 parts even
// during migration: reserve 240 logical keys for metadata/fences and write
// aliases, then allow two physical keys per logical read. Keep the post-alias
// checks as well as the input checks to bound accepted physical key counts
// without dropping conflict keys or reducing the supported part count. This
// count is not a byte budget or a bound on allocations before alias checks.
const (
	maxDataReadKeys = 10_000
	readKeyHeadroom = 240
	MaxReadKeys     = 2 * (maxDataReadKeys + readKeyHeadroom)
)

const maxReadKeys = MaxReadKeys

type leaderUnavailableSentinel string

func (e leaderUnavailableSentinel) Error() string { return string(e) }

var ErrLeaderNotFound = leaderUnavailableSentinel("leader not found")

func (c *Coordinate) redirect(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	if len(reqs.Elems) == 0 {
		return nil, ErrInvalidRequest
	}

	addr := leaderAddrFromEngine(c.engine)
	if addr == "" {
		return nil, errors.WithStack(ErrLeaderNotFound)
	}

	conn, err := c.connCache.ConnFor(addr)
	if err != nil {
		return nil, err
	}

	cli := pb.NewInternalClient(conn)

	requests, err := c.buildRedirectRequests(reqs)
	if err != nil {
		return nil, err
	}

	fwdCtx, cancel := context.WithTimeout(ctx, redirectForwardTimeout)
	defer cancel()
	// Dispatch rejects CAS on this legacy coordinator before routing.
	r, err := cli.Forward(fwdCtx, c.toForwardRequest(requests))
	if err != nil {
		return nil, classifyForwardRPCError(err, requests)
	}

	if !r.Success {
		return nil, errors.WithStack(ErrTransactionOutcomeUnknown)
	}

	return &CoordinateResponse{
		CommitIndex: r.CommitIndex,
		CommitTS:    r.CommitTs,
	}, nil
}

func (c *Coordinate) buildRedirectRequests(reqs *OperationGroup[OP]) ([]*pb.Request, error) {
	if !reqs.IsTxn {
		requests := make([]*pb.Request, 0, len(reqs.Elems))
		for _, req := range reqs.Elems {
			request := c.toRawRequest(req)
			request.TimestampBindingOperationId = append([]byte(nil), reqs.OperationID...)
			requests = append(requests, request)
		}
		return requests, nil
	}
	if len(reqs.ReadKeys) > maxReadKeys {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	primary := primaryKeyForElems(reqs.Elems)
	if len(reqs.PrimaryKey) != 0 {
		primary = reqs.PrimaryKey
	}
	if len(primary) == 0 {
		return nil, errors.WithStack(ErrTxnPrimaryKeyRequired)
	}
	// When StartTS is absent (leader will assign it), also clear CommitTS
	// so the leader assigns both timestamps consistently. A caller-provided
	// CommitTS without a StartTS would produce an invalid txn where
	// CommitTS <= StartTS (because StartTS=0 at the forwarding site).
	// PrevCommitTS is the immutable identity of the prior attempt — it is
	// allocated by the originating adapter, not by the leader — so it is
	// forwarded unconditionally so the leader's one-phase apply can run the
	// option-2 dedup probe.
	commitTS := reqs.CommitTS
	if reqs.StartTS == 0 {
		commitTS = 0
	}
	return []*pb.Request{
		onePhaseTxnRequestWithPrevCommit(reqs.StartTS, commitTS, reqs.PrevCommitTS, primary, reqs.Elems, reqs.ReadKeys, reqs.ObservedRouteVersion, nil, reqs.TxnAttemptID),
	}, nil
}

func (c *Coordinate) toForwardRequest(reqs []*pb.Request) *pb.ForwardRequest {
	if len(reqs) == 0 {
		return nil
	}

	out := &pb.ForwardRequest{
		IsTxn:                 reqs[0].IsTxn,
		Requests:              make([]*pb.Request, 0, len(reqs)),
		DecisionDetailVersion: ForwardDecisionSchemaVersion,
	}
	out.Requests = reqs

	return out
}

func elemToMutation(req *Elem[OP]) *pb.Mutation {
	switch req.Op {
	case CompareAndSwap:
		return &pb.Mutation{
			Op: pb.Op_COMPARE_AND_SWAP, Key: req.Key, Value: req.Value, ExpectedCommitTs: req.ExpectedCommitTS,
			ExpectedScopedVersion: req.ExpectedScopedVersion,
		}
	case Put:
		value := req.Value
		if req.CommitTSValueOffset != 0 {
			value = bytes.Clone(req.Value)
		}
		return &pb.Mutation{
			Op:                  pb.Op_PUT,
			Key:                 req.Key,
			Value:               value,
			CommitTsValueOffset: req.CommitTSValueOffset,
			RequireAbsent:       req.RequireAbsent,
		}
	case Del:
		return &pb.Mutation{
			Op:            pb.Op_DEL,
			Key:           req.Key,
			RequireAbsent: req.RequireAbsent,
		}
	case DelPrefix:
		return &pb.Mutation{
			Op:            pb.Op_DEL_PREFIX,
			Key:           req.Key, // prefix (may be empty for "all keys")
			RequireAbsent: req.RequireAbsent,
		}
	}
	panic("unreachable")
}

// onePhaseTxnRequestWithPrevCommit builds a single-shard one-phase request,
// optionally carrying prevCommitTS — the commit timestamp of a failed prior
// attempt of the same transaction. When prevCommitTS is non-zero the FSM
// (handleOnePhaseTxnRequest) probes whether that attempt already landed and
// no-ops the apply if so (option 2 dedup). When it is zero the encoded meta
// is byte-identical to the pre-feature V1 form, so non-retry callers are
// unaffected. See docs/design/2026_05_21_proposed_txn_secondary_idempotency.md.
//
// observedRouteVersion is the durable catalog version the txn's read set
// was captured at — flows into pb.Request.ObservedRouteVersion so the M3
// Composed-1 FSM apply-time gate can re-validate ownership against the
// route catalog snapshot at txn-begin (M1 plumbing, see
// docs/design/2026_05_29_implemented_composed1_cross_group_commit_guard.md).
// Zero is the legacy "unpinned" sentinel.
func onePhaseTxnRequestWithPrevCommit(startTS, commitTS, prevCommitTS uint64, primaryKey []byte, reqs []*Elem[OP], readKeys [][]byte, observedRouteVersion uint64, writeFenceBypassKeys [][]byte, operationID ...[]byte) *pb.Request {
	meta := TxnMeta{PrimaryKey: primaryKey, CommitTS: commitTS, PrevCommitTS: prevCommitTS}
	if len(operationID) != 0 {
		meta.AttemptID = operationID[0]
	}
	request := newOnePhaseTxnRequest(startTS, meta, len(reqs), readKeys, observedRouteVersion, writeFenceBypassKeys)
	for _, elem := range reqs {
		request.Mutations = append(request.Mutations, elemToMutation(elem))
	}
	if commitTS != 0 {
		// Dispatch and Internal.Forward validate offsets before committing.
		_ = StampMutationCommitTS(request.Mutations, commitTS)
	}
	return request
}

// newOnePhaseTxnRequest reserves room for the ordered mutations after the
// transaction metadata. The sharded coordinator already encoded them during routing.
func newOnePhaseTxnRequest(startTS uint64, meta TxnMeta, mutationCount int, readKeys [][]byte, observedRouteVersion uint64, writeFenceBypassKeys [][]byte) *pb.Request {
	muts := make([]*pb.Mutation, 1, mutationCount+1)
	muts[0] = &pb.Mutation{
		Op:    pb.Op_PUT,
		Key:   []byte(txnMetaPrefix),
		Value: encodeOnePhaseTxnMeta(meta),
	}
	return &pb.Request{
		IsTxn:                true,
		Phase:                pb.Phase_NONE,
		Ts:                   startTS,
		Mutations:            muts,
		ReadKeys:             readKeys,
		ObservedRouteVersion: observedRouteVersion,
		WriteFenceBypassKeys: writeFenceBypassKeys,
	}
}

// PrimaryKeyForElems returns the primary key the coordinator derives for a
// single-shard one-phase txn over elems — the lexicographically smallest write
// key. Adapters that implement option-2 one-phase dedup must probe this exact
// key (it becomes the FSM's meta.PrimaryKey) so the adapter-side
// self-inflicted-conflict guard agrees with dedupProbeOnePhase. See
// docs/design/2026_06_03_implemented_dynamodb_onephase_dedup.md (R4).
func PrimaryKeyForElems(reqs []*Elem[OP]) []byte {
	return primaryKeyForElems(reqs)
}

func primaryKeyForElems(reqs []*Elem[OP]) []byte {
	var primary []byte
	seen := make(map[string]struct{}, len(reqs))
	for _, e := range reqs {
		if e == nil || len(e.Key) == 0 {
			continue
		}
		k := string(e.Key)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		if primary == nil || bytes.Compare(e.Key, primary) < 0 {
			primary = e.Key
		}
	}
	return primary
}

func transactionPrimaryKey(reqs []*Elem[OP], selected []byte) []byte {
	if len(selected) != 0 {
		return selected
	}
	return primaryKeyForElems(reqs)
}
