package kv

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
)

const defaultTSOLeaderPollInterval = 25 * time.Millisecond

// MaxTSOBatchSize is the largest consecutive timestamp window accepted by a
// TSO allocator or the Distribution.GetTimestamp RPC.
const MaxTSOBatchSize = maxHLCBatchSize

var (
	ErrTSOAllocatorRequired  = errors.New("tso: allocator is required")
	ErrTSOCoordinatorNil     = errors.New("tso: coordinator is required")
	ErrTSOClockNil           = errors.New("tso: coordinator clock is nil")
	ErrInvalidTSOBatchSize   = errors.New("tso: invalid batch size")
	ErrTSOPhaseDInactive     = errors.New("tso: phase D is not active")
	ErrTSOTimestampInvalid   = errors.New("tso: timestamp is not a durable phase-D allocation")
	ErrTSOTimestampPrePhaseD = errors.New("tso: timestamp predates phase D")
	ErrTSOReadVoucherLimit   = errors.New("tso: applied read timestamp voucher limit reached")

	errHLCLeaseRecoveryUnavailable = errors.New("hlc lease recovery unavailable")
	errHLCLeaseRecoveryBlocked     = errors.New("hlc lease recovery blocked")
)

// TSOAllocator issues globally monotonic timestamps. NextBatch returns the
// first timestamp in a consecutive window [base, base+n-1].
type TSOAllocator interface {
	Next(ctx context.Context) (uint64, error)
	NextBatch(ctx context.Context, n int) (uint64, error)
	IsLeader() bool
	RunLeaseRenewal(ctx context.Context)
}

// TimestampAllocator is the minimal timestamp source the coordinators need.
// TSOAllocator and BatchAllocator both satisfy it; keeping this interface
// narrow lets production use a batched TSO while tests can inject a tiny fake.
type TimestampAllocator interface {
	Next(ctx context.Context) (uint64, error)
}

// TimestampAllocatorProvider lets coordinator decorators preserve access to
// the configured allocator without making the decorator itself an allocator.
type TimestampAllocatorProvider interface {
	TimestampAllocator() TimestampAllocator
}

// ConfiguredTimestampAllocatorProvider lets coordinator decorators expose the
// configured allocator without resolving runtime-mode wrappers. Long-lived
// services use this to keep a DynamicTimestampAllocator reference while the
// active mode is still legacy.
type ConfiguredTimestampAllocatorProvider interface {
	ConfiguredTimestampAllocator() TimestampAllocator
}

type TimestampAfterAllocator interface {
	NextAfter(ctx context.Context, min uint64) (uint64, error)
}

// DurableTimestampValidator verifies that a timestamp belongs to the durable
// post-Phase-D allocation range owned by the dedicated TSO group.
type DurableTimestampValidator interface {
	ValidateDurableTimestamp(context.Context, uint64) error
}

// TSOPhaseDState exposes the one-way Phase-D state to coordinators and adapter
// migration helpers without coupling them to TSOStateMachine.
type TSOPhaseDState interface {
	PhaseDActive() bool
	PhaseDRequired() bool
}

// TSOPhaseDFloorSource exposes the Phase-D floor, whose physical half is the
// instant Phase D activated. A Phase-D allocator unable to report the floor
// cannot safely admit a new pre-Phase-D intent.
type TSOPhaseDFloorSource interface {
	PhaseDFloor() uint64
}

// TSOFreshAdmissionTimestampIssuer bypasses reserved client-side batch slots.
// The admission window must be measured against a new durable TSO allocation.
type TSOFreshAdmissionTimestampIssuer interface {
	FreshAdmissionTimestamp(context.Context) (uint64, error)
}

// AppliedReadTimestampVoucher records an adapter-provided applied watermark.
// It is a process-local capability used only to distinguish audited adapter
// snapshots from arbitrary caller-supplied StartTS values during Phase D.
type AppliedReadTimestampVoucher interface {
	VouchAppliedReadTimestamp(uint64, AppliedReadTimestampVoucherRef) error
}

// AppliedReadTimestampVoucherRevoker removes an unused voucher registration.
// Decorators that forward VouchAppliedReadTimestamp should forward revocation
// too so pre-dispatch gates cannot leak inner-coordinator voucher entries.
type AppliedReadTimestampVoucherRevoker interface {
	RevokeAppliedReadTimestamp(uint64, AppliedReadTimestampVoucherRef)
}

// AppliedReadTimestampVoucherSupport lets coordinator decorators expose whether
// the inner coordinator can actually consume prepared vouchers.
type AppliedReadTimestampVoucherSupport interface {
	SupportsAppliedReadTimestampVoucher() bool
}

// AppliedReadTimestampVoucherRef is an opaque process-local dispatch
// capability. Only this package can mint a non-zero ref.
type AppliedReadTimestampVoucherRef struct {
	id uint64
}

// ReadTimestamp is the adapter-side result of beginning a transaction snapshot.
// When it represents an applied pre-Phase-D watermark, it also carries a
// process-local capability. The ReadTimestamp is intentionally reusable by
// adapter helpers that perform several writes against the same audited read
// boundary: each DispatchWithReadTimestamp call mints a distinct one-use
// coordinator voucher, and unused prepared vouchers are revoked after that
// dispatch attempt. The capability cannot be constructed outside this package
// because both the timestamp and voucher state are private.
type ReadTimestamp struct {
	timestamp uint64
	voucher   *appliedReadDispatchVoucher
}

func (t ReadTimestamp) Timestamp() uint64 {
	return t.timestamp
}

func (t ReadTimestamp) voucherRef() (AppliedReadTimestampVoucherRef, bool) {
	if t.voucher == nil || t.voucher.ref.id == 0 {
		return AppliedReadTimestampVoucherRef{}, false
	}
	return t.voucher.ref, true
}

var nextAppliedReadDispatchVoucherID atomic.Uint64

type appliedReadDispatchVoucher struct {
	ref AppliedReadTimestampVoucherRef
}

type appliedReadDispatchVoucherContextKey struct{}

// WithDispatchVoucher binds this read timestamp's process-local capability to
// ctx. A timestamp without a voucher is still bound so it shadows any parent
// capability instead of accidentally inheriting authority for an older read.
func (t ReadTimestamp) WithDispatchVoucher(ctx context.Context) context.Context {
	return context.WithValue(nonNilTSOContext(ctx), appliedReadDispatchVoucherContextKey{}, t)
}

func appliedReadTimestampVoucherRefFromContext(ctx context.Context, timestamp uint64) (AppliedReadTimestampVoucherRef, bool) {
	if ctx == nil {
		return AppliedReadTimestampVoucherRef{}, false
	}
	readTimestamp, ok := ctx.Value(appliedReadDispatchVoucherContextKey{}).(ReadTimestamp)
	if !ok || readTimestamp.timestamp != timestamp {
		return AppliedReadTimestampVoucherRef{}, false
	}
	return readTimestamp.voucherRef()
}

// DispatchWithReadTimestamp dispatches an OCC operation under the reusable
// applied-read capability bound by ReadTimestamp.WithDispatchVoucher. Each call
// reserves one distinct token tied to that bound capability immediately before
// dispatching, so a same-valued StartTS from another request cannot consume it
// and overlapping dispatches cannot revoke each other's authorization.
func DispatchWithReadTimestamp(
	ctx context.Context,
	coord Coordinator,
	reqs *OperationGroup[OP],
) (*CoordinateResponse, error) {
	if ctx == nil {
		resp, err := coord.Dispatch(ctx, reqs)
		return resp, errors.WithStack(err)
	}
	readTimestamp, ok := ctx.Value(appliedReadDispatchVoucherContextKey{}).(ReadTimestamp)
	if !ok || readTimestamp.voucher == nil {
		resp, err := coord.Dispatch(ctx, reqs)
		return resp, errors.WithStack(err)
	}
	if reqs == nil || reqs.StartTS != readTimestamp.timestamp {
		return nil, errors.WithStack(ErrTSOTimestampInvalid)
	}
	preparedReadTimestamp, revoke, err := readTimestamp.voucher.prepare(coord, readTimestamp.timestamp)
	if err != nil {
		return nil, err
	}
	defer revoke()
	dispatchCtx := preparedReadTimestamp.WithDispatchVoucher(ctx)
	resp, err := coord.Dispatch(dispatchCtx, reqs)
	return resp, errors.WithStack(err)
}

type leaderIssuedCommitTSContextKey struct{}

// DispatchWithLeaderIssuedCommitTS asks the owning data-group leader to assign
// the commit timestamp when the caller supplies none. It retains the applied
// read-timestamp voucher required for Phase-D dispatch.
func DispatchWithLeaderIssuedCommitTS(ctx context.Context, coord Coordinator, reqs *OperationGroup[OP]) (*CoordinateResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return DispatchWithReadTimestamp(context.WithValue(ctx, leaderIssuedCommitTSContextKey{}, true), coord, reqs)
}

func newAppliedReadDispatchVoucher() *appliedReadDispatchVoucher {
	id := nextAppliedReadDispatchVoucherID.Add(1)
	if id == 0 {
		id = nextAppliedReadDispatchVoucherID.Add(1)
	}
	return &appliedReadDispatchVoucher{ref: AppliedReadTimestampVoucherRef{id: id}}
}

func (v *appliedReadDispatchVoucher) prepare(coord Coordinator, timestamp uint64) (ReadTimestamp, func(), error) {
	voucher, ok := coord.(AppliedReadTimestampVoucher)
	if !ok {
		return ReadTimestamp{}, nil, errors.WithStack(ErrTSOProtocolUnsupported)
	}
	preparedVoucher := newAppliedReadDispatchVoucher()
	if err := voucher.VouchAppliedReadTimestamp(timestamp, preparedVoucher.ref); err != nil {
		return ReadTimestamp{}, nil, errors.WithStack(err)
	}
	revoke := func() {}
	if revoker, ok := coord.(AppliedReadTimestampVoucherRevoker); ok {
		ref := preparedVoucher.ref
		revoke = func() {
			revoker.RevokeAppliedReadTimestamp(timestamp, ref)
		}
	}
	return ReadTimestamp{timestamp: timestamp, voucher: preparedVoucher}, revoke, nil
}

type tsoBatchAfterAllocator interface {
	NextBatchAfter(ctx context.Context, n int, min uint64) (uint64, error)
}

func bindBatchAfter(tso TSOAllocator) tsoBatchAfterAllocator {
	after, _ := tso.(tsoBatchAfterAllocator)
	return after
}

type hlcLeaseRecoverer interface {
	RecoverHLCLease(context.Context) error
}

type timestampIssuer interface {
	IsTimestampLeader() bool
}

type timestampWindowInvalidator interface {
	Invalidate()
}

func invalidateTimestampWindow(alloc TimestampAllocator) {
	if inv, ok := alloc.(timestampWindowInvalidator); ok {
		inv.Invalidate()
	}
}

// NextTimestampThrough allocates a persistence-grade timestamp through coord's
// optional TSO allocator when available, falling back to the legacy HLC clock
// for older Coordinator implementations and tests.
func NextTimestampThrough(ctx context.Context, coord Coordinator, label string) (uint64, error) {
	if alloc, ok := coordinatorTimestampAllocator(coord); ok {
		return nextTimestampFromAllocator(ctx, alloc, label)
	}
	if coord == nil || coord.Clock() == nil {
		return 1, nil
	}
	recoverer, _ := coord.(hlcLeaseRecoverer)
	return nextFencedWithRecovery(ctx, coord.Clock(), recoverer, label)
}

// NextTimestampAfterThrough allocates a timestamp strictly greater than
// startTS. It observes startTS into legacy HLC clocks before allocation so the
// fallback path preserves the previous OCC ordering contract.
func NextTimestampAfterThrough(ctx context.Context, coord Coordinator, startTS uint64, label string) (uint64, error) {
	if startTS == ^uint64(0) {
		return 0, errors.WithStack(ErrTxnCommitTSRequired)
	}
	if alloc, ok := coordinatorTimestampAllocator(coord); ok {
		return nextTimestampAfterFromAllocator(ctx, alloc, startTS, label)
	}
	clock := coordinatorClock(coord)
	if clock == nil {
		return nextTimestampAfterFallback(startTS)
	}
	clock.Observe(startTS)
	return nextTimestampAfterObserved(ctx, coord, clock, startTS, label)
}

// TimestampAllocatorThrough returns the currently active allocator behind a
// coordinator or coordinator decorator. A runtime allocator in legacy mode is
// intentionally hidden so normal write paths use the coordinator HLC fallback.
func TimestampAllocatorThrough(coord Coordinator) (TimestampAllocator, bool) {
	if provider, ok := coord.(TimestampAllocatorProvider); ok {
		return resolveTimestampAllocator(provider.TimestampAllocator())
	}
	switch c := coord.(type) {
	case *Coordinate:
		if c != nil {
			return resolveTimestampAllocator(c.tsAllocator)
		}
		return nil, false
	case *ShardedCoordinator:
		if c != nil {
			return resolveTimestampAllocator(c.tsAllocator)
		}
		return nil, false
	default:
		alloc, ok := coord.(TimestampAllocator)
		if !ok {
			return nil, false
		}
		return resolveTimestampAllocator(alloc)
	}
}

// ConfiguredTimestampAllocatorThrough returns the configured allocator without
// resolving runtime-mode decorators. It is used by long-lived internal servers
// that must keep a DynamicTimestampAllocator reference across later mode-file
// reloads while still falling back to HLC when that allocator reports legacy.
// ValidateDurablePersistenceTimestamp checks a caller-supplied persistence
// timestamp against the Phase-D durable contract.
//
// It exists for receiver paths that accept a timestamp somebody else stamped --
// Internal.Forward preserves a nonzero raw Request.Ts and an already-set
// transaction-meta CommitTS rather than allocating one -- and that therefore
// never reach ShardedCoordinator.prepareTxnCommitTimestamp, where the
// coordinator validates the timestamps it is handed. Without this a forwarding
// peer or a direct caller could persist AllocationFloor()+1 before group 0
// allocates it, and the TSO would later issue the same value.
//
// A zero timestamp means "unset"; the caller allocates one and that path is
// already validated. When Phase D is not in force this is a no-op.
func ValidateDurablePersistenceTimestamp(ctx context.Context, alloc TimestampAllocator, timestamp uint64, label string) error {
	if alloc == nil || timestamp == 0 {
		return nil
	}
	validator, _, required, err := phaseDTimestampValidator(alloc)
	if err != nil {
		return errors.Wrap(err, label)
	}
	if !required {
		return nil
	}
	if err := validator.ValidateDurableTimestamp(nonNilTSOContext(ctx), timestamp); err != nil {
		return errors.Wrap(err, label)
	}
	return nil
}

// ValidateForwardedTxnCommitTimestamp validates the commit timestamp of a
// forwarded transaction whose caller already stamped it.
// verifyLegacyResolution, when provided, checks durable primary evidence only
// for the pre-Phase-D resolution carve-out; it is not called for valid new timestamps.
//
// It is ValidateDurablePersistenceTimestamp with one carve-out: a commit
// timestamp that predates Phase D is accepted when the transaction's own start
// timestamp predates Phase D too.
//
// That case is a legacy transaction still being resolved. A cross-shard
// transaction that began before the Phase-D marker can have unresolved intents
// when the marker applies, and resolving them replays the commit timestamp the
// primary already recorded (LockResolver.resolveExpiredLock ->
// applyTxnResolution). On a follower that replay travels through
// Internal.Forward, so rejecting it would leave the transaction partially
// resolved with its secondary keys locked, and the rollout does not require
// draining transactions before activating Phase D.
//
// The carve-out cannot be used to claim a timestamp group 0 has not issued yet,
// which is what the check exists to prevent: both values sit at or below the
// Phase-D floor, and group 0 only ever issues above it. A timestamp beyond the
// allocation floor fails with a plain ErrTSOTimestampInvalid and is still
// rejected here.
func ValidateForwardedTxnCommitTimestamp(
	ctx context.Context,
	alloc TimestampAllocator,
	startTS uint64,
	commitTS uint64,
	resolution bool,
	label string,
	verifyLegacyResolution func(context.Context, bool) error,
) error {
	err := ValidateDurablePersistenceTimestamp(ctx, alloc, commitTS, label)
	if pendingLegacyResolutionNeedsValidation(err, resolution, startTS) {
		return validatePendingLegacyResolution(ctx, alloc, startTS, commitTS, label, verifyLegacyResolution)
	}
	if err == nil || !errors.Is(err, ErrTSOTimestampPrePhaseD) {
		return err
	}
	// The carve-out is for replaying a commit timestamp the primary already
	// recorded, which only a COMMIT or ABORT resolution does. A one-phase
	// transaction (Phase_NONE) carries a commit timestamp it chose itself and
	// has no recorded intent behind it, so it gets no exemption.
	if !resolution || startTS == 0 {
		return err
	}
	startErr := ValidateDurablePersistenceTimestamp(ctx, alloc, startTS, label)
	if startErr != nil && errors.Is(startErr, ErrTSOTimestampPrePhaseD) {
		if verifyLegacyResolution != nil {
			return errors.WithStack(verifyLegacyResolution(ctx, false))
		}
		return nil
	}
	return err
}

func pendingLegacyResolutionNeedsValidation(err error, resolution bool, startTS uint64) bool {
	return resolution && startTS != 0 && errors.Is(err, ErrTSOPhaseDInactive)
}

func validatePendingLegacyResolution(ctx context.Context, alloc TimestampAllocator, startTS, commitTS uint64, label string, verify func(context.Context, bool) error) error {
	validator, ok := alloc.(DurableLegacyResolutionValidator)
	if !ok || verify == nil {
		return errors.Wrap(ErrTSOProtocolUnsupported, label+": pending resolution proof unavailable")
	}
	if err := validator.ValidateLegacyResolutionTimestamps(ctx, startTS, commitTS); err != nil {
		return errors.Wrap(err, label+": pending resolution timestamp bound")
	}
	return errors.WithStack(verify(ctx, true))
}

// ValidateForwardedTxnStartTimestamp validates a start timestamp a forwarded
// transaction arrived with.
//
// Internal.Forward keeps a nonzero Request.Ts rather than allocating one, and a
// PREPARE carries no transaction meta, so the commit-timestamp check never sees
// it -- yet handlePrepareRequest persists the intent at that value. A caller
// could otherwise submit AllocationFloor()+1, persist state at a timestamp
// group 0 has not issued, and let the TSO issue the same value later.
//
// A start timestamp that predates Phase D is allowed: a transaction that began
// before the marker is still entitled to prepare and resolve its intents, and
// group 0 only ever issues above the floor, so nothing it issues can collide.
func ValidateForwardedTxnStartTimestamp(
	ctx context.Context,
	alloc TimestampAllocator,
	startTS uint64,
	label string,
) error {
	err := ValidateDurablePersistenceTimestamp(ctx, alloc, startTS, label)
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrTSOTimestampPrePhaseD) {
		return err
	}
	// A pre-Phase-D start is admitted only while a transaction could still
	// legitimately be preparing at it. This is the §4.2 bound: the attacker's
	// leverage is creating a FRESH pre-D intent after the marker, and a
	// transaction genuinely in flight across it can only stay preparable for
	// its lock TTL. Past that window the commit carve-out can only ever apply
	// to intents that really predate the marker, which is what it was written
	// for.
	withinWindow, windowErr := prePhaseDStartWithinWindow(ctx, alloc)
	if windowErr != nil {
		return errors.Wrap(windowErr, label)
	}
	if !withinWindow {
		return errors.Wrap(ErrPrePhaseDWindowClosed, label)
	}
	return nil
}

// prePhaseDStartWithinWindow reports whether pre-Phase-D intent creation is
// still open, given what the allocator can say about the floor.
//
// A Phase-D allocator that cannot report the floor fails closed for new
// PREPAREs. Resolution traffic is exempt from this creation bound.
func prePhaseDStartWithinWindow(ctx context.Context, alloc TimestampAllocator) (bool, error) {
	source, ok := alloc.(TSOPhaseDFloorSource)
	if !ok {
		return false, nil
	}
	floor := source.PhaseDFloor()
	if floor == 0 {
		return false, nil
	}
	issuer, ok := alloc.(TSOFreshAdmissionTimestampIssuer)
	if !ok {
		return false, errors.WithStack(ErrTSOProtocolUnsupported)
	}
	// Bypass cached batch slots: a lightly used node can retain one from
	// inside the window long after the durable TSO has passed its end.
	nowTS, err := issuer.FreshAdmissionTimestamp(ctx)
	if err != nil {
		return false, errors.Wrap(err, "issue TSO timestamp for pre-phase-D admission")
	}
	if nowTS == 0 {
		return false, ErrTSOTimestampInvalid
	}
	return PrePhaseDStartAdmissible(floor, PhaseDActivationMillis(nowTS), prePhaseDAdmissionWindow), nil
}

func ConfiguredTimestampAllocatorThrough(coord Coordinator) (TimestampAllocator, bool) {
	if provider, ok := coord.(ConfiguredTimestampAllocatorProvider); ok {
		alloc := provider.ConfiguredTimestampAllocator()
		return alloc, alloc != nil
	}
	if provider, ok := coord.(TimestampAllocatorProvider); ok {
		alloc := provider.TimestampAllocator()
		return alloc, alloc != nil
	}
	switch c := coord.(type) {
	case *Coordinate:
		if c == nil || c.tsAllocator == nil {
			return nil, false
		}
		return c.tsAllocator, true
	case *ShardedCoordinator:
		if c == nil || c.tsAllocator == nil {
			return nil, false
		}
		return c.tsAllocator, true
	default:
		alloc, ok := coord.(TimestampAllocator)
		return alloc, ok
	}
}

type currentTimestampAllocatorProvider interface {
	currentTimestampAllocator() TimestampAllocator
}

func resolveTimestampAllocator(alloc TimestampAllocator) (TimestampAllocator, bool) {
	for range 4 {
		provider, ok := alloc.(currentTimestampAllocatorProvider)
		if !ok {
			return alloc, alloc != nil
		}
		alloc = provider.currentTimestampAllocator()
	}
	return alloc, alloc != nil
}

func coordinatorTimestampAllocator(coord Coordinator) (TimestampAllocator, bool) {
	return TimestampAllocatorThrough(coord)
}

// BeginReadTimestampThrough preserves the caller's applied-snapshot watermark.
// Once Phase D is requested, this boundary activates it before validation. An
// applied pre-D watermark receives a bounded one-use coordinator voucher;
// arbitrary caller timestamps remain subject to group-0 numeric validation.
// The returned timestamp must be used for every read and OperationGroup.StartTS.
func BeginReadTimestampThrough(
	ctx context.Context,
	coord Coordinator,
	legacyTimestamp uint64,
	label string,
) (ReadTimestamp, error) {
	return beginReadTimestampThrough(ctx, coord, legacyTimestamp, label, nil)
}

func beginReadTimestampThrough(ctx context.Context, coord Coordinator, legacyTimestamp uint64, label string, admission OperationAdmission) (ReadTimestamp, error) {
	alloc, ok := coordinatorTimestampAllocator(coord)
	if !ok {
		return ReadTimestamp{timestamp: legacyTimestamp}, nil
	}
	validator, phaseD, phaseDRequired, err := phaseDTimestampValidator(alloc)
	if err != nil {
		return ReadTimestamp{}, errors.Wrap(err, label)
	}
	if !phaseDRequired {
		return ReadTimestamp{timestamp: legacyTimestamp}, nil
	}
	if legacyTimestamp == 0 || legacyTimestamp == ^uint64(0) {
		return ReadTimestamp{}, errors.Wrap(ErrTSOTimestampInvalid, label)
	}
	return admittedOperation(nonNilTSOContext(ctx), admission, 0, AdmissionAllocator, func(owned context.Context) (ReadTimestamp, error) {
		if err := activatePhaseDForRead(owned, alloc, phaseD, label); err != nil {
			return ReadTimestamp{}, err
		}
		vouched, err := validateAppliedReadTimestamp(owned, coord, validator, legacyTimestamp, label)
		if err != nil {
			return ReadTimestamp{}, err
		}
		readTimestamp := ReadTimestamp{timestamp: legacyTimestamp}
		if vouched {
			readTimestamp.voucher = newAppliedReadDispatchVoucher()
		}
		return readTimestamp, nil
	})
}

func activatePhaseDForRead(
	ctx context.Context,
	alloc TimestampAllocator,
	phaseD TSOPhaseDState,
	label string,
) error {
	if phaseD.PhaseDActive() {
		return nil
	}
	// Reserve and discard one post-D timestamp to commit the marker. The
	// caller's applied watermark remains the read snapshot; using this fresh
	// allocation for reads could run ahead of data-group apply.
	_, err := nextTimestampFromAllocator(nonNilTSOContext(ctx), alloc, label+": activate phase D")
	return err
}

func validateAppliedReadTimestamp(
	ctx context.Context,
	coord Coordinator,
	validator DurableTimestampValidator,
	timestamp uint64,
	label string,
) (bool, error) {
	err := validator.ValidateDurableTimestamp(nonNilTSOContext(ctx), timestamp)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, ErrTSOTimestampPrePhaseD) {
		return false, errors.Wrap(err, label)
	}
	if !supportsAppliedReadTimestampVoucher(coord) {
		return false, errors.Wrap(ErrTSOProtocolUnsupported, label+": applied read voucher unavailable")
	}
	return true, nil
}

func supportsAppliedReadTimestampVoucher(coord Coordinator) bool {
	if support, ok := coord.(AppliedReadTimestampVoucherSupport); ok {
		return support.SupportsAppliedReadTimestampVoucher()
	}
	_, ok := coord.(AppliedReadTimestampVoucher)
	return ok
}

func phaseDTimestampValidator(alloc TimestampAllocator) (DurableTimestampValidator, TSOPhaseDState, bool, error) {
	phaseD, ok := alloc.(TSOPhaseDState)
	if !ok || (!phaseD.PhaseDRequired() && !phaseD.PhaseDActive()) {
		return nil, nil, false, nil
	}
	validator, ok := alloc.(DurableTimestampValidator)
	if !ok {
		return nil, phaseD, false, ErrTSOProtocolUnsupported
	}
	return validator, phaseD, true, nil
}

func nextTimestampFromAllocator(ctx context.Context, alloc TimestampAllocator, label string) (uint64, error) {
	ts, err := alloc.Next(ctx)
	if err != nil {
		return 0, errors.Wrap(err, label)
	}
	return ts, nil
}

// TimestampAfterSource binds lower-bound allocation to one source.
// Its zero value reports ErrTSOAllocatorRequired.
type TimestampAfterSource struct {
	source TimestampAllocator
	after  TimestampAfterAllocator
}

// BindTimestampAfter selects the source's lower-bound method if available.
func BindTimestampAfter(alloc TimestampAllocator) TimestampAfterSource {
	after, _ := alloc.(TimestampAfterAllocator)
	return TimestampAfterSource{source: alloc, after: after}
}

// NextAfter delegates to NextAfter or requires Next to clear min in one call.
func (s TimestampAfterSource) NextAfter(ctx context.Context, min uint64) (uint64, error) {
	if s.after != nil {
		ts, err := s.after.NextAfter(ctx, min)
		return ts, errors.WithStack(err)
	}
	if s.source == nil {
		return 0, ErrTSOAllocatorRequired
	}
	ts, err := s.source.Next(ctx)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if ts <= min {
		return 0, ErrTxnCommitTSRequired
	}
	return ts, nil
}

func nextTimestampAfterFromAllocator(ctx context.Context, alloc TimestampAllocator, min uint64, label string) (uint64, error) {
	ts, err := BindTimestampAfter(alloc).NextAfter(ctx, min)
	if err != nil {
		return 0, errors.Wrap(err, label)
	}
	return ts, nil
}

func coordinatorClock(coord Coordinator) *HLC {
	if coord == nil {
		return nil
	}
	return coord.Clock()
}

func nextTimestampAfterObserved(ctx context.Context, coord Coordinator, clock *HLC, startTS uint64, label string) (uint64, error) {
	ts, err := NextTimestampThrough(ctx, coord, label)
	if err != nil {
		return 0, err
	}
	if ts > startTS {
		return ts, nil
	}
	clock.Observe(startTS)
	retry, err := NextTimestampThrough(ctx, coord, "re-"+label)
	if err != nil {
		return 0, err
	}
	if retry <= startTS {
		return 0, errors.WithStack(ErrTxnCommitTSRequired)
	}
	return retry, nil
}

func nextTimestampAfterFallback(startTS uint64) (uint64, error) {
	nextTS := startTS + 1
	if nextTS == 0 {
		return 0, errors.WithStack(ErrTxnCommitTSRequired)
	}
	return nextTS, nil
}

func nextFencedWithRecovery(ctx context.Context, clock *HLC, recoverer hlcLeaseRecoverer, label string) (uint64, error) {
	ts, err := clock.NextFenced()
	if err == nil {
		return ts, nil
	}
	if !errors.Is(err, ErrCeilingExpired) || recoverer == nil {
		return 0, errors.Wrap(err, label)
	}
	if recoverErr := recoverer.RecoverHLCLease(ctx); recoverErr != nil {
		return 0, wrapHLCLeaseRecoveryFailure(err, recoverErr, label)
	}
	ts, err = clock.NextFenced()
	if err != nil {
		return 0, errors.Wrap(err, label)
	}
	return ts, nil
}

func nextBatchFencedWithRecovery(ctx context.Context, clock *HLC, n int, recoverer hlcLeaseRecoverer, label string) (uint64, error) {
	base, err := clock.NextBatchFenced(n)
	if err == nil {
		return base, nil
	}
	if !errors.Is(err, ErrCeilingExpired) || recoverer == nil {
		return 0, errors.Wrap(err, label)
	}
	if recoverErr := recoverer.RecoverHLCLease(ctx); recoverErr != nil {
		return 0, wrapHLCLeaseRecoveryFailure(err, recoverErr, label)
	}
	base, err = clock.NextBatchFenced(n)
	if err != nil {
		return 0, errors.Wrap(err, label)
	}
	return base, nil
}

func wrapHLCLeaseRecoveryFailure(err, recoverErr error, label string) error {
	return errors.Join(
		errors.Wrapf(err, "%s: on-demand HLC lease renewal failed", label),
		errors.Wrap(recoverErr, "hlc lease recovery"),
	)
}

func hlcRecoveryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, dispatchLeaderRetryBudget)
}

// hlcCeilingExhausted covers both wall-clock expiry and a logical counter
// that cannot advance beyond the currently committed physical ceiling.
func hlcCeilingExhausted(clock *HLC) bool {
	if clock == nil {
		return false
	}
	ceiling := clock.PhysicalCeiling()
	if ceiling <= 0 {
		return false
	}
	if time.Now().UnixMilli() >= ceiling {
		return true
	}
	last := clock.Current()
	physical := last >> hlcLogicalBits
	return physical > uint64(ceiling) ||
		(physical == uint64(ceiling) && last&hlcLogicalMask == hlcLogicalMask)
}

// hlcRecoveryCeiling advances beyond both the wall clock and the clock's
// committed or observed physical time. A renewal based only on wall time can
// be lower than an already committed ceiling after clock skew or logical
// counter exhaustion, leaving timestamp issuance blocked.
func hlcRecoveryCeiling(clock *HLC) int64 {
	base := max(time.Now().UnixMilli(), clock.PhysicalCeiling(), clampUint64ToInt64(clock.Current()>>hlcLogicalBits))
	return base + hlcPhysicalWindowMs
}

type tsoCoordinator interface {
	IsLeader() bool
	Clock() *HLC
}

type tsoLeaseRenewer interface {
	RunHLCLeaseRenewal(context.Context)
}

type LocalTSOAllocator struct {
	coord        tsoCoordinator
	pollInterval time.Duration
}

type LocalTSOAllocatorOption func(*LocalTSOAllocator)

func WithTSOLeaderPollInterval(interval time.Duration) LocalTSOAllocatorOption {
	return func(a *LocalTSOAllocator) {
		if interval > 0 {
			a.pollInterval = interval
		}
	}
}

func NewLocalTSOAllocator(coord tsoCoordinator, opts ...LocalTSOAllocatorOption) (*LocalTSOAllocator, error) {
	if coord == nil {
		return nil, ErrTSOCoordinatorNil
	}
	a := &LocalTSOAllocator{
		coord:        coord,
		pollInterval: defaultTSOLeaderPollInterval,
	}
	for _, opt := range opts {
		opt(a)
	}
	return a, nil
}

func (a *LocalTSOAllocator) Next(ctx context.Context) (uint64, error) {
	return a.NextBatch(ctx, 1)
}

func (a *LocalTSOAllocator) NextBatch(ctx context.Context, n int) (uint64, error) {
	return a.nextBatchAfter(ctx, n, 0)
}

func (a *LocalTSOAllocator) NextAfter(ctx context.Context, min uint64) (uint64, error) {
	return a.NextBatchAfter(ctx, 1, min)
}

func (a *LocalTSOAllocator) NextBatchAfter(ctx context.Context, n int, min uint64) (uint64, error) {
	if min == ^uint64(0) {
		return 0, errors.WithStack(ErrTxnCommitTSRequired)
	}
	return a.nextBatchAfter(ctx, n, min)
}

func (a *LocalTSOAllocator) nextBatchAfter(ctx context.Context, n int, min uint64) (uint64, error) {
	if err := validateTSOMinimumWindow(min, n); err != nil {
		return 0, err
	}
	if err := a.waitLeader(ctx); err != nil {
		return 0, err
	}
	clock := a.coord.Clock()
	if clock == nil {
		return 0, ErrTSOClockNil
	}
	if min > 0 {
		clock.Observe(min)
	}
	recoverer, _ := a.coord.(hlcLeaseRecoverer)
	return nextBatchFencedWithRecovery(ctx, clock, n, recoverer, "tso next batch")
}

func (a *LocalTSOAllocator) IsLeader() bool {
	if a == nil || a.coord == nil {
		return false
	}
	if issuer, ok := a.coord.(timestampIssuer); ok {
		return issuer.IsTimestampLeader()
	}
	return a.coord.IsLeader()
}

func (a *LocalTSOAllocator) RunLeaseRenewal(ctx context.Context) {
	if renewer, ok := a.coord.(tsoLeaseRenewer); ok {
		renewer.RunHLCLeaseRenewal(ctx)
		return
	}
	<-ctx.Done()
}

func (a *LocalTSOAllocator) waitLeader(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a.IsLeader() {
		return nil
	}
	timer := time.NewTimer(a.pollInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "tso wait leader")
		case <-timer.C:
			if a.IsLeader() {
				return nil
			}
			timer.Reset(a.pollInterval)
		}
	}
}

type windowSnapshot struct {
	base   uint64
	size   uint64
	epoch  uint64
	offset atomic.Uint64
}

// BatchAllocator serves local timestamps from immutable windows fetched from a
// TSOAllocator. The hot path is lock-free: callers claim a slot with atomic Add
// on the currently published window.
type BatchAllocator struct {
	validation timestampValidationPorts
	after      tsoBatchAfterAllocator
	tso        TSOAllocator
	batchSize  int
	win        atomic.Pointer[windowSnapshot]
	epoch      atomic.Uint64
	phaseDSeen atomic.Bool

	mu         sync.Mutex
	refillDone chan struct{}
}

func NewBatchAllocator(tso TSOAllocator, batchSize int) (*BatchAllocator, error) {
	if tso == nil {
		return nil, ErrTSOAllocatorRequired
	}
	if batchSize <= 0 || batchSize > maxHLCBatchSize {
		return nil, errors.WithStack(ErrInvalidTSOBatchSize)
	}
	return &BatchAllocator{
		tso:        tso,
		batchSize:  batchSize,
		validation: bindTimestampValidation(tso),
		after:      bindBatchAfter(tso),
	}, nil
}

func (b *BatchAllocator) Invalidate() {
	if b == nil {
		return
	}
	b.epoch.Add(1)
	b.win.Store(nil)
}

func (b *BatchAllocator) Next(ctx context.Context) (uint64, error) {
	return b.nextAfter(ctx, 0)
}

func (b *BatchAllocator) FreshAdmissionTimestamp(ctx context.Context) (uint64, error) {
	if b == nil || b.tso == nil {
		return 0, errors.WithStack(ErrTSOAllocatorRequired)
	}
	timestamp, err := b.tso.NextBatch(ctx, 1)
	if err == nil {
		err = b.rejectPendingPhaseD()
	}
	if err != nil {
		return 0, errors.Wrap(err, "issue fresh TSO admission timestamp")
	}
	return timestamp, nil
}

func (b *BatchAllocator) NextAfter(ctx context.Context, min uint64) (uint64, error) {
	if min == ^uint64(0) {
		return 0, errors.WithStack(ErrTxnCommitTSRequired)
	}
	return b.nextAfter(ctx, min)
}

func (b *BatchAllocator) ValidateDurableTimestamp(ctx context.Context, timestamp uint64) error {
	validator := b.validation.validator
	if validator == nil {
		return errors.WithStack(ErrTSOProtocolUnsupported)
	}
	return errors.WithStack(validator.ValidateDurableTimestamp(ctx, timestamp))
}

func (b *BatchAllocator) PhaseDActive() bool {
	state := b.validation.phase
	return state != nil && state.PhaseDActive()
}

func (b *BatchAllocator) PhaseDRequired() bool {
	state := b.validation.phase
	return state != nil && state.PhaseDRequired()
}

func (b *BatchAllocator) PhaseDFloor() uint64 {
	if b == nil {
		return 0
	}
	source := b.validation.floor
	if source == nil {
		return 0
	}
	return source.PhaseDFloor()
}

func (b *BatchAllocator) nextAfter(ctx context.Context, min uint64) (uint64, error) {
	for {
		if err := ctxErr(ctx); err != nil {
			return 0, err
		}
		ts, ok, err := b.claimCurrentWindow(min)
		if err != nil {
			return 0, err
		}
		if ok {
			return ts, nil
		}
		if err := b.refill(ctx, min); err != nil {
			return 0, err
		}
	}
}

func (b *BatchAllocator) ensurePhaseDTransition() (required, invalidated bool) {
	if !b.PhaseDRequired() {
		return false, false
	}
	if b.phaseDSeen.Load() {
		return true, false
	}
	// Publish phaseDSeen only after the old epoch is invalidated. Concurrent
	// callers may invalidate redundantly, but none can observe the transition as
	// complete while a pre-Phase-D window is still current.
	b.Invalidate()
	b.phaseDSeen.CompareAndSwap(false, true)
	return true, true
}

func (b *BatchAllocator) tryWindowAfter(min uint64) (uint64, bool) {
	w := b.win.Load()
	if w == nil {
		return 0, false
	}
	if w.epoch != b.epoch.Load() {
		return 0, false
	}
	for {
		off := w.offset.Add(1) - 1
		if off >= w.size || w.base > ^uint64(0)-off {
			return 0, false
		}
		ts := w.base + off
		if ts <= min {
			continue
		}
		if w.epoch != b.epoch.Load() || b.win.Load() != w {
			return 0, false
		}
		return ts, true
	}
}

func (b *BatchAllocator) refill(ctx context.Context, min uint64) error {
	b.mu.Lock()
	currentEpoch := b.epoch.Load()
	if w := b.win.Load(); w != nil && w.epoch == currentEpoch && w.offset.Load() < w.size {
		b.mu.Unlock()
		return nil
	}
	if b.refillDone != nil {
		ch := b.refillDone
		b.mu.Unlock()
		select {
		case <-ch:
			return nil
		case <-ctxDone(ctx):
			return ctxErr(ctx)
		}
	}
	ch := make(chan struct{})
	b.refillDone = ch
	b.mu.Unlock()

	var (
		base    uint64
		epoch   = b.epoch.Load()
		success bool
	)
	err := func() (retErr error) {
		defer func() {
			b.mu.Lock()
			if success && epoch == b.epoch.Load() {
				b.win.Store(&windowSnapshot{base: base, size: positiveIntToUint64(b.batchSize), epoch: epoch})
			}
			b.refillDone = nil
			b.mu.Unlock()
			close(ch)
		}()
		base, retErr = b.nextRefillBatch(ctx, min)
		success = retErr == nil
		return errors.Wrap(retErr, "tso next batch")
	}()
	return errors.Wrap(err, "tso refill batch")
}

func (b *BatchAllocator) nextRefillBatch(ctx context.Context, min uint64) (uint64, error) {
	base, err := b.requestRefillBatch(ctx, min)
	if err != nil {
		return 0, err
	}
	if err := b.rejectPendingPhaseD(); err != nil {
		return 0, err
	}
	return base, nil
}

func (b *BatchAllocator) requestRefillBatch(ctx context.Context, min uint64) (uint64, error) {
	if after := b.after; after != nil && min > 0 {
		base, err := after.NextBatchAfter(ctx, b.batchSize, min)
		return base, errors.Wrap(err, "tso next batch after observed ts")
	}
	base, err := b.tso.NextBatch(ctx, b.batchSize)
	return base, errors.Wrap(err, "tso next batch")
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return errors.Wrap(ctx.Err(), "context error")
}

func ctxDone(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

func positiveIntToUint64(v int) uint64 {
	return uint64(v) //nolint:gosec // callers validate v as positive batch/window size.
}
