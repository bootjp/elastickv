package kv

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	defaultFSMCompactorInterval        = time.Minute
	defaultFSMCompactorRetentionWindow = 30 * time.Minute
	defaultFSMCompactorTimeout         = 5 * time.Second
	defaultFSMCompactorLeaderTimeout   = 500 * time.Millisecond
	defaultFSMCompactorMaxL0Files      = 256
	defaultFSMCompactorMaxL0Sublevels  = 12
	defaultFSMCompactorMaxLSMDebtBytes = 512 << 20
)

type RaftStatusProvider interface {
	Status() raftengine.Status
}

type FSMCompactRuntime struct {
	GroupID      uint64
	StatusReader RaftStatusProvider
	Store        store.MVCCStore
}

type FSMCompactorOption func(*FSMCompactor)

type FSMCompactor struct {
	operationAdmission OperationAdmission
	runtimes           []FSMCompactRuntime
	tracker            *ActiveTimestampTracker
	readPressure       func() compactionPressure
	interval           time.Duration
	retentionWindow    time.Duration
	timeout            time.Duration
	leaderTimeout      time.Duration
	leaderCooldown     time.Duration
	timeoutBackoff     time.Duration
	maxL0Files         int64
	maxL0Sublevels     int32
	maxLSMDebtBytes    uint64
	logger             *slog.Logger
	mu                 sync.Mutex
	backoffUntil       map[uint64]time.Time
	leaderUntil        map[uint64]time.Time
}

type pebbleMetricsSource interface {
	Metrics() *pebble.Metrics
}

func WithFSMCompactorActiveTimestampTracker(tracker *ActiveTimestampTracker) FSMCompactorOption {
	return func(c *FSMCompactor) {
		c.tracker = tracker
	}
}

func WithFSMCompactorInterval(interval time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if interval > 0 {
			c.interval = interval
		}
	}
}

func WithFSMCompactorRetentionWindow(window time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if window > 0 {
			c.retentionWindow = window
		}
	}
}

func WithFSMCompactorTimeout(timeout time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if timeout > 0 {
			c.timeout = timeout
		}
	}
}

func WithFSMCompactorLeaderTimeout(timeout time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if timeout > 0 {
			c.leaderTimeout = timeout
		}
	}
}

func WithFSMCompactorLeaderCooldown(cooldown time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if cooldown >= 0 {
			c.leaderCooldown = cooldown
		}
	}
}

func WithFSMCompactorTimeoutBackoff(backoff time.Duration) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if backoff >= 0 {
			c.timeoutBackoff = backoff
		}
	}
}

func WithFSMCompactorLSMBackpressureLimits(maxL0Files int64, maxDebtBytes uint64) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if maxL0Files > 0 {
			c.maxL0Files = maxL0Files
		}
		if maxDebtBytes > 0 {
			c.maxLSMDebtBytes = maxDebtBytes
		}
	}
}

func WithFSMCompactorLSMBackpressureSublevelLimit(maxL0Sublevels int32) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if maxL0Sublevels > 0 {
			c.maxL0Sublevels = maxL0Sublevels
		}
	}
}

func WithFSMCompactorLogger(logger *slog.Logger) FSMCompactorOption {
	return func(c *FSMCompactor) {
		if logger != nil {
			c.logger = logger
		}
	}
}

func NewFSMCompactor(runtimes []FSMCompactRuntime, opts ...FSMCompactorOption) *FSMCompactor {
	c := &FSMCompactor{
		runtimes:        append([]FSMCompactRuntime(nil), runtimes...),
		interval:        defaultFSMCompactorInterval,
		retentionWindow: defaultFSMCompactorRetentionWindow,
		timeout:         defaultFSMCompactorTimeout,
		leaderTimeout:   defaultFSMCompactorLeaderTimeout,
		maxL0Files:      defaultFSMCompactorMaxL0Files,
		maxL0Sublevels:  defaultFSMCompactorMaxL0Sublevels,
		maxLSMDebtBytes: defaultFSMCompactorMaxLSMDebtBytes,
		logger:          slog.Default(),
		backoffUntil:    make(map[uint64]time.Time),
		leaderUntil:     make(map[uint64]time.Time),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *FSMCompactor) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("fsm compactor context is required")
	}
	if err := c.validate(); err != nil {
		return err
	}
	if err := c.SyncOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
		c.logger.ErrorContext(ctx, "fsm compactor initial sync failed", "error", err)
	}

	timer := time.NewTimer(c.interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := c.SyncOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				c.logger.ErrorContext(ctx, "fsm compactor sync failed", "error", err)
			}
			timer.Reset(c.interval)
		}
	}
}

func (c *FSMCompactor) SyncOnce(ctx context.Context) error {
	if ctx == nil {
		return errors.New("fsm compactor context is required")
	}
	if err := c.validate(); err != nil {
		return err
	}
	var combined error
	for _, runtime := range c.runtimes {
		if err := c.compactRuntime(ctx, runtime); err != nil {
			combined = errors.CombineErrors(combined, err)
		}
	}
	return errors.WithStack(combined)
}

func (c *FSMCompactor) validate() error {
	if c.interval <= 0 {
		return errors.New("fsm compactor interval must be positive")
	}
	if c.retentionWindow <= 0 {
		return errors.New("fsm compactor retention window must be positive")
	}
	if c.logger == nil {
		return errors.New("fsm compactor logger is required")
	}
	return nil
}

func (c *FSMCompactor) compactRuntime(ctx context.Context, runtime FSMCompactRuntime) error {
	_, err := admittedOperation(ctx, c.operationAdmission, runtime.GroupID, AdmissionMaintenance, func(owned context.Context) (struct{}, error) {
		return struct{}{}, c.compactAdmittedRuntime(owned, runtime)
	})
	return err
}

func (c *FSMCompactor) compactAdmittedRuntime(ctx context.Context, runtime FSMCompactRuntime) error {
	retention, status, ok := c.compactionRuntimeReady(runtime)
	if !ok {
		return nil
	}
	now := time.Now()
	if c.shouldDeferRuntimeCompaction(ctx, runtime, status, now) {
		return nil
	}

	lastCommitTS := runtime.Store.LastCommitTS()
	safeMinTS, ok := c.targetMinTS(runtime.GroupID, lastCommitTS, retention.MinRetainedTS(), now)
	if !ok {
		return nil
	}
	safeMinTS, err := migrationRetentionMinTS(ctx, runtime.Store, safeMinTS)
	if err != nil {
		return errors.Wrapf(err, "read migration retention pins for group %d", runtime.GroupID)
	}
	if safeMinTS <= retention.MinRetainedTS() {
		return nil
	}

	budget, ok := c.compactionBudget(ctx, runtime.GroupID, status)
	if !ok {
		return nil
	}
	return c.runCompactionVisit(ctx, runtime, status, safeMinTS, budget)
}

func (c *FSMCompactor) runCompactionVisit(ctx context.Context, runtime FSMCompactRuntime, status raftengine.Status, safeMinTS uint64, budget time.Duration) error {
	compactCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if err := requireLegacyCompactionState(compactCtx, runtime.Store); err != nil {
		return errors.Wrapf(err, "compact group %d retention protocol", runtime.GroupID)
	}

	complete, err := compactInSlices(compactCtx, runtime.Store, safeMinTS, func() bool {
		current := runtime.StatusReader.Status()
		return current.State == status.State && current.Term == status.Term && !shouldSkipFSMCompaction(current)
	})
	if err != nil {
		return c.handleCompactError(ctx, runtime.GroupID, status, compactCtx, err)
	}
	if isReplicatedLeader(status) {
		c.cooldownLeaderCompaction(runtime.GroupID, c.leaderCooldown)
	}
	if !complete {
		c.logger.DebugContext(ctx, "fsm compaction paused between scan slices", "group_id", runtime.GroupID)
		return nil
	}
	c.logger.InfoContext(compactCtx, "fsm compacted",
		"group_id", runtime.GroupID,
		"min_retained_ts", safeMinTS,
		"last_commit_ts", runtime.Store.LastCommitTS(),
	)
	return nil
}

type slicedCompactor interface {
	CompactSlice(ctx context.Context, minTS uint64) (complete bool, err error)
}

// Pebble releases its maintenance lock after each durable checkpoint. All
// slices share the same deadline so the worker cannot start a fresh time budget.
func compactInSlices(ctx context.Context, st store.MVCCStore, minTS uint64, eligible func() bool) (bool, error) {
	sliced, ok := st.(slicedCompactor)
	if !ok {
		if !eligible() {
			return false, nil
		}
		err := st.Compact(ctx, minTS)
		if errors.Is(err, store.ErrMVCCHistoryHeld) {
			return false, nil
		}
		return err == nil, errors.WithStack(err)
	}
	for ctx.Err() == nil && eligible() {
		complete, err := sliced.CompactSlice(ctx, minTS)
		if complete || err != nil {
			return complete, errors.WithStack(err)
		}
	}
	return false, nil
}

// New-protocol state must never fall back to the wall-clock-expiring legacy
// tracker. Until the ReadIndex/prepare/drain/floor path is wired, its persisted
// epoch keeps reclamation closed, even with an empty active set or after restore.
func requireLegacyCompactionState(ctx context.Context, st store.MVCCStore) error {
	if _, supported := st.(store.ReplicatedControlStore); !supported {
		return nil
	}
	journal, err := openReplicatedPinJournal(ctx, st)
	if err != nil {
		return errors.Wrap(err, "load replicated retention state")
	}
	if journal.snapshot().Pins.Epoch != 0 {
		return errors.Wrap(ErrTTLInlineCapabilityRequired, "replicated retention requires a fresh quorum barrier and prepared read floor")
	}
	return nil
}

func migrationRetentionMinTS(ctx context.Context, st store.MVCCStore, safeMinTS uint64) (uint64, error) {
	reader, ok := st.(store.MigrationTargetReadinessReader)
	if !ok {
		return safeMinTS, nil
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	for _, state := range states {
		if state.Armed && state.RetentionPinTS > 0 && state.RetentionPinTS < safeMinTS {
			safeMinTS = state.RetentionPinTS
		}
	}
	return safeMinTS, nil
}

func (c *FSMCompactor) compactionRuntimeReady(runtime FSMCompactRuntime) (store.RetentionController, raftengine.Status, bool) {
	if runtime.StatusReader == nil || runtime.Store == nil {
		return nil, raftengine.Status{}, false
	}
	retention, ok := runtime.Store.(store.RetentionController)
	if !ok {
		return nil, raftengine.Status{}, false
	}
	status := runtime.StatusReader.Status()
	if shouldSkipFSMCompaction(status) {
		return nil, raftengine.Status{}, false
	}
	return retention, status, true
}

func (c *FSMCompactor) shouldDeferRuntimeCompaction(ctx context.Context, runtime FSMCompactRuntime, status raftengine.Status, now time.Time) bool {
	if c.skipCompactionBackoff(ctx, runtime.GroupID, now) {
		return true
	}
	if isReplicatedLeader(status) && !c.replicatedLeaderCompactionDue(ctx, runtime.GroupID, now) {
		return true
	}
	overloaded, snap := c.lsmBackpressure(runtime.Store)
	if !overloaded {
		return false
	}
	c.logger.WarnContext(ctx, "skipping fsm compaction under pebble backpressure",
		"group_id", runtime.GroupID,
		"l0_files", snap.Levels[0].TablesCount,
		"l0_sublevels", snap.Levels[0].Sublevels,
		"compaction_debt_bytes", snap.Compact.EstimatedDebt,
		"compactions_in_progress", snap.Compact.NumInProgress,
		"compaction_in_progress_bytes", snap.Compact.InProgressBytes,
	)
	return true
}

func (c *FSMCompactor) skipCompactionBackoff(ctx context.Context, groupID uint64, now time.Time) bool {
	if !c.compactionBackoffActive(groupID, now) {
		return false
	}
	c.logger.DebugContext(ctx, "skipping fsm compaction during timeout backoff",
		"group_id", groupID,
	)
	return true
}

func (c *FSMCompactor) replicatedLeaderCompactionDue(ctx context.Context, groupID uint64, now time.Time) bool {
	due, until := c.leaderCompactionDue(groupID, now)
	if due {
		return true
	}
	c.logger.DebugContext(ctx, "skipping fsm compaction on replicated leader cooldown",
		"group_id", groupID,
		"leader_cooldown_until", until,
		"leader_cooldown", c.leaderCooldown,
	)
	return false
}

func (c *FSMCompactor) handleCompactError(ctx context.Context, groupID uint64, status raftengine.Status, compactCtx context.Context, err error) error {
	if !fsmCompactionBudgetExhausted(err, compactCtx, ctx) {
		return errors.Wrapf(err, "compact group %d", groupID)
	}
	if c.timeoutBackoff > 0 {
		c.backoffCompaction(groupID, c.timeoutBackoff)
		c.logger.WarnContext(ctx, "backing off fsm compaction after timeout",
			"group_id", groupID, "backoff", c.timeoutBackoff, "leader", status.State == raftengine.StateLeader)
	} else if compactionDeadlineOnly(err) {
		c.logger.DebugContext(ctx, "fsm compaction budget exhausted",
			"group_id", groupID, "leader", status.State == raftengine.StateLeader)
		return nil
	}
	return errors.Wrapf(err, "compact group %d", groupID)
}

func (c *FSMCompactor) targetMinTS(groupID, lastCommitTS, minRetainedTS uint64, now time.Time) (uint64, bool) {
	if lastCommitTS == 0 {
		return 0, false
	}
	safeMinTS := c.safeMinTS(groupID, now)
	if safeMinTS == 0 {
		return 0, false
	}
	if safeMinTS > lastCommitTS {
		safeMinTS = lastCommitTS
	}
	if safeMinTS <= minRetainedTS {
		return 0, false
	}
	return safeMinTS, true
}

func (c *FSMCompactor) lsmBackpressure(st store.MVCCStore) (bool, *pebble.Metrics) {
	source, ok := st.(pebbleMetricsSource)
	if !ok {
		return false, nil
	}
	snap := source.Metrics()
	if snap == nil {
		return false, nil
	}
	return lsmWriteBackpressured(snap, lsmBackpressureLimits{
		maxL0Files:      c.maxL0Files,
		maxL0Sublevels:  c.maxL0Sublevels,
		maxLSMDebtBytes: c.maxLSMDebtBytes,
	}), snap
}

func shouldSkipFSMCompaction(status raftengine.Status) bool {
	if status.State == raftengine.StateCandidate {
		return true
	}
	if status.LeadTransferee != 0 || status.PendingConfChange {
		return true
	}
	if status.FSMPending > 0 {
		return true
	}
	return status.AppliedIndex < status.CommitIndex
}

func isReplicatedLeader(status raftengine.Status) bool {
	return status.State == raftengine.StateLeader && status.NumPeers > 0
}

func (c *FSMCompactor) compactionBackoffActive(groupID uint64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	until, ok := c.backoffUntil[groupID]
	if !ok {
		return false
	}
	if now.Before(until) {
		return true
	}
	delete(c.backoffUntil, groupID)
	return false
}

func (c *FSMCompactor) backoffCompaction(groupID uint64, d time.Duration) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureStateLocked()
	c.backoffUntil[groupID] = time.Now().Add(d)
}

func (c *FSMCompactor) leaderCompactionDue(groupID uint64, now time.Time) (bool, time.Time) {
	if c.leaderCooldown <= 0 {
		return true, time.Time{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureStateLocked()

	until, ok := c.leaderUntil[groupID]
	if !ok {
		until = now.Add(c.leaderCooldown)
		c.leaderUntil[groupID] = until
		return false, until
	}
	if now.Before(until) {
		return false, until
	}
	delete(c.leaderUntil, groupID)
	return true, time.Time{}
}

func (c *FSMCompactor) cooldownLeaderCompaction(groupID uint64, d time.Duration) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureStateLocked()
	c.leaderUntil[groupID] = time.Now().Add(d)
}

func (c *FSMCompactor) ensureStateLocked() {
	if c.backoffUntil == nil {
		c.backoffUntil = make(map[uint64]time.Time)
	}
	if c.leaderUntil == nil {
		c.leaderUntil = make(map[uint64]time.Time)
	}
}

// A deadline may be wrapped in a single-child join by the store. A join
// containing a checkpoint or I/O error still needs to reach the operator.
func compactionDeadlineOnly(err error) bool {
	for {
		err = errors.UnwrapAll(err)
		joined, ok := err.(interface{ Unwrap() []error })
		if !ok {
			return errors.Is(err, context.DeadlineExceeded)
		}
		children := joined.Unwrap()
		if len(children) != 1 {
			return false
		}
		err = children[0]
	}
}

func fsmCompactionBudgetExhausted(err error, workCtx, parentCtx context.Context) bool {
	if err == nil || workCtx == nil {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}
	return workCtx.Err() != nil
}

func (c *FSMCompactor) safeMinTS(groupID uint64, now time.Time) uint64 {
	cutoff := hlcTimestampFromTime(now.Add(-c.retentionWindow))
	if cutoff == 0 {
		return 0
	}
	oldest := uint64(0)
	if c.tracker != nil {
		oldest = c.tracker.OldestForGroup(groupID)
	}
	if oldest != 0 && oldest <= cutoff {
		return oldest - 1
	}
	return cutoff
}

func hlcTimestampFromTime(t time.Time) uint64 {
	ms := t.UnixMilli()
	if ms <= 0 {
		return 0
	}
	return uint64(ms) << hlcLogicalBits
}
