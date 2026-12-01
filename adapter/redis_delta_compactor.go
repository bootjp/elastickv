package adapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"sync"
	"time"

	"github.com/bootjp/elastickv/keyviz"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const (
	defaultDeltaCompactorMaxDeltaCount  = 64
	defaultDeltaCompactorScanInterval   = 30 * time.Second
	defaultDeltaCompactorTimeout        = 5 * time.Second
	defaultDeltaCompactorTimeoutBackoff = time.Minute
	metaDeltaCommitTSBytes              = 8

	// deltaCompactorTickScanLimit is the maximum number of delta keys scanned
	// per collection type per compaction tick. It bounds per-tick I/O while
	// still catching hot keys.
	deltaCompactorTickScanLimit = 4096

	// cursorNextByte is appended to the last-scanned key to produce an
	// exclusive lower bound that skips past it on the next tick.
	cursorNextByte = byte(0x00)

	// urgentCompactionChanSize is the buffer size for the urgent compaction
	// channel. Excess signals are dropped (the regular tick will catch them).
	urgentCompactionChanSize = 64
)

// urgentCompactionRequest is a request to immediately compact a single key.
type urgentCompactionRequest struct {
	typeName string
	userKey  []byte
}

// DeltaCompactor folds accumulated delta keys into their corresponding base
// metadata keys for all wide-column collection types (List, Hash, Set, ZSet).
//
// It runs as a background goroutine on the Raft leader. Non-leaders skip each
// tick silently. Compaction is performed as an OCC transaction so concurrent
// writers never conflict with the compactor.
type DeltaCompactor struct {
	requestAdmission RequestAdmission
	st               store.MVCCStore
	coord            kv.Coordinator
	logger           *slog.Logger
	maxCount         int
	interval         time.Duration
	timeout          time.Duration
	timeoutBackoff   time.Duration
	// cursors tracks the exclusive lower bound for the next scan of each
	// collection type (keyed by collectionDeltaHandler.typeName). This allows
	// each tick to resume where the previous one stopped, ensuring that keys
	// later in the lexicographic range are eventually reached even when the
	// prefix contains more than deltaCompactorTickScanLimit delta keys.
	// A nil or missing cursor means "start from the beginning of the prefix".
	// cursorMu protects cursors against concurrent access (e.g. SyncOnce
	// called from a test while Run is active).
	cursorMu sync.Mutex
	cursors  map[string][]byte
	// ttlInlinePlans tracks each TTL-inline scan plan's pass, keyed like
	// cursors by the plan's cursor name. Guarded by cursorMu so a pass moves
	// together with its plan's cursor.
	ttlInlinePlans       map[string]*ttlInlineMigrationPlanState
	legacyMetadataPasses map[string]legacyMetadataPublishedPass
	// ttlInlineObserver, when set, receives every completed TTL-inline pass.
	ttlInlineObserver monitoring.RedisTTLInlineMigrationObserver

	// urgentCh receives requests to immediately compact a single key whose
	// delta count has exceeded MaxDeltaScanLimit, making reads fail. The Run
	// loop drains this channel between regular ticks so hot keys are unblocked
	// quickly without waiting for the next scheduled pass.
	urgentCh chan urgentCompactionRequest

	stateMu      sync.Mutex
	backoffUntil time.Time
	// backgroundCursor rotates delta handlers and migration plans together.
	// ttlInlinePlanCursor supports standalone migration passes.
	backgroundCursor    int
	ttlInlinePlanCursor int

	ttlInlineGroupsUnknownOnce sync.Once

	// ttlInlineMu lets one tick at a time run the TTL-inline migration, so a
	// plan's pages are scanned, tallied and reported in order. A tick that
	// finds it held skips the migration.
	ttlInlineMu sync.Mutex
}

// DeltaCompactorOption configures a DeltaCompactor.
type DeltaCompactorOption func(*DeltaCompactor)

// WithDeltaCompactorMaxDeltaCount sets the soft threshold at which a key's
// deltas are folded into its base metadata. Default: 64.
func WithDeltaCompactorMaxDeltaCount(n int) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		if n > 0 {
			c.maxCount = n
		}
	}
}

// WithDeltaCompactorScanInterval sets the period between compaction passes.
// Default: 30s.
func WithDeltaCompactorScanInterval(d time.Duration) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		if d > 0 {
			c.interval = d
		}
	}
}

// WithDeltaCompactorTimeout sets the per-tick timeout. Default: 5s.
func WithDeltaCompactorTimeout(d time.Duration) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithDeltaCompactorTimeoutBackoff sets how long background passes are skipped
// after a tick exhausts its timeout. Default: 1m.
func WithDeltaCompactorTimeoutBackoff(d time.Duration) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		if d >= 0 {
			c.timeoutBackoff = d
		}
	}
}

// WithDeltaCompactorLogger sets the logger.
func WithDeltaCompactorLogger(l *slog.Logger) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		if l != nil {
			c.logger = l
		}
	}
}

// WithDeltaCompactorTTLInlineMigrationObserver reports every pass the
// TTL-inline migration completes over an anchor type and data group.
func WithDeltaCompactorTTLInlineMigrationObserver(o monitoring.RedisTTLInlineMigrationObserver) DeltaCompactorOption {
	return func(c *DeltaCompactor) {
		c.ttlInlineObserver = o
	}
}

// NewDeltaCompactor creates a DeltaCompactor that operates on st using coord.
func NewDeltaCompactor(st store.MVCCStore, coord kv.Coordinator, opts ...DeltaCompactorOption) *DeltaCompactor {
	c := &DeltaCompactor{
		st:                   st,
		coord:                kv.WithKeyVizLabel(coord, keyviz.LabelRedis),
		logger:               slog.Default(),
		maxCount:             defaultDeltaCompactorMaxDeltaCount,
		interval:             defaultDeltaCompactorScanInterval,
		timeout:              defaultDeltaCompactorTimeout,
		timeoutBackoff:       defaultDeltaCompactorTimeoutBackoff,
		cursors:              make(map[string][]byte),
		ttlInlinePlans:       make(map[string]*ttlInlineMigrationPlanState),
		legacyMetadataPasses: make(map[string]legacyMetadataPublishedPass),
		urgentCh:             make(chan urgentCompactionRequest, urgentCompactionChanSize),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Run starts the background compaction loop and blocks until ctx is cancelled.
func (c *DeltaCompactor) Run(ctx context.Context) error {
	if err := c.SyncOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
		c.logger.WarnContext(ctx, "delta compactor initial pass failed", "error", err)
	}
	timer := time.NewTimer(c.interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case req := <-c.urgentCh:
			if c.requestAdmission == nil {
				c.compactUrgentKey(ctx, req)
			}
		case <-timer.C:
			if err := c.SyncOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				c.logger.WarnContext(ctx, "delta compactor pass failed", "error", err)
			}
			timer.Reset(c.interval)
		}
	}
}

// TriggerUrgentCompaction queues an immediate single-key compaction for a key
// whose delta count has exceeded MaxDeltaScanLimit. The request is dropped
// silently when the channel is full (the regular tick will catch it).
func (c *DeltaCompactor) TriggerUrgentCompaction(typeName string, userKey []byte) {
	if c == nil || c.requestAdmission != nil {
		return
	}
	req := urgentCompactionRequest{typeName: typeName, userKey: bytes.Clone(userKey)}
	select {
	case c.urgentCh <- req:
	default: // channel full; the regular tick will catch it
	}
}

// handlerByTypeName returns the collectionDeltaHandler for the given typeName,
// or nil if not found.
func (c *DeltaCompactor) handlerByTypeName(typeName string) *collectionDeltaHandler {
	for _, h := range c.allHandlers() {
		if h.typeName == typeName {
			h := h
			return &h
		}
	}
	return nil
}

// compactUrgentKey performs an immediate targeted compaction for a single user key
// whose delta count exceeded MaxDeltaScanLimit. It repeatedly scans and dispatches
// compaction batches until the delta count drops to or below MaxDeltaScanLimit,
// restoring readability for the key. Each iteration uses a fresh readTS so that
// it observes the committed result of the previous batch.
// A recover guard prevents a panic inside a handler from crashing the Run loop.
func (c *DeltaCompactor) compactUrgentKey(ctx context.Context, req urgentCompactionRequest) {
	defer func() {
		if rec := recover(); rec != nil {
			if c.logger.Enabled(ctx, slog.LevelError) {
				c.logger.Error("DeltaCompactor: panic in urgent compaction",
					slog.String("type", req.typeName),
					slog.String("key", string(req.userKey)),
					slog.Any("panic", rec))
			}
		}
	}()
	// Use per-key leadership so that in sharded deployments this node compacts
	// keys for the shards it leads, not just those of the default Raft group.
	if !c.coord.IsLeaderForKey(redisUserRouteKey(req.userKey)) {
		return
	}
	h := c.handlerByTypeName(req.typeName)
	if h == nil {
		return
	}
	tickCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	prefix := h.deltaKeyPrefixFn(req.userKey)
	totalCompacted, done := 0, false
	for !done {
		var n int
		n, done = c.compactUrgentKeyBatch(tickCtx, req, h, prefix)
		totalCompacted += n
		if n == 0 {
			break
		}
	}
	if totalCompacted > 0 && c.logger.Enabled(tickCtx, slog.LevelInfo) {
		c.logger.InfoContext(tickCtx, "delta compactor urgent: compacted key",
			"type", req.typeName, "key", string(req.userKey), "total_delta_count", totalCompacted)
	}
}

// compactUrgentKeyBatch scans one window of delta keys for req.userKey, builds
// compaction elems, and dispatches the OCC transaction.
// Returns (n, done): n is the number of delta keys processed in this batch;
// done is true when the remaining delta count is at or below MaxDeltaScanLimit
// (the key is now readable).
func (c *DeltaCompactor) compactUrgentKeyBatch(ctx context.Context, req urgentCompactionRequest, h *collectionDeltaHandler, prefix []byte) (int, bool) {
	// Use a fresh readTS each iteration so we observe the committed state from
	// the previous compaction pass and do not re-scan already-deleted delta keys.
	readTimestamp, err := beginFencedReadSnapshot(ctx, c.coord, c.st,
		"redis delta compactor urgent: begin read timestamp")
	if err != nil {
		c.warnUrgentCompaction(ctx, "delta compactor urgent: timestamp allocation failed", req, err)
		return 0, true
	}
	ctx = readTimestamp.WithDispatchVoucher(ctx)
	readTS := readTimestamp.Timestamp()

	kvs, truncated, err := scanAcceptedDeltaKVsAt(ctx, c.st, prefix, store.MaxDeltaScanLimit, readTS, h.acceptDeltaKV)
	if err != nil {
		c.warnUrgentCompaction(ctx, "delta compactor urgent: scan failed", req, err)
		return 0, true
	}
	if len(kvs) == 0 {
		return 0, true
	}

	elems, err := h.buildElems(ctx, req.userKey, kvs, readTS)
	if err != nil {
		c.warnUrgentCompaction(ctx, "delta compactor urgent: buildElems failed", req, err)
		return 0, true
	}
	if err := c.dispatchCompaction(ctx, readTS, elems); err != nil {
		c.warnUrgentCompaction(ctx, "delta compactor urgent: dispatch failed", req, err)
		return 0, true
	}
	return len(kvs), !truncated
}

func (c *DeltaCompactor) warnUrgentCompaction(ctx context.Context, message string, req urgentCompactionRequest, err error) {
	if c.logger.Enabled(ctx, slog.LevelWarn) {
		c.logger.WarnContext(ctx, message, "type", req.typeName, "key", string(req.userKey), "error", err)
	}
}

// SyncOnce runs one compaction pass. The IsLeader() guard avoids the
// full-prefix delta scan on followers, which would proxy cross-node on
// ShardStore backends. For sharded deployments where this node is the
// leader for a non-default shard group, the regular delta-compaction tick is
// skipped; those keys are still handled by the urgent compaction path
// (compactUrgentKey) which uses IsLeaderForKey for per-key routing.
//
// The TTL-inline migrator is intentionally outside the default-group leader
// guard. It is a migration path, not just a hot-key repair path, and each
// candidate is still filtered by IsLeaderForKey before dispatch. Without this
// pass, keys whose shard is led by this node but whose default group is led
// elsewhere would never get their inline TTL anchor before legacy fallback is
// disabled.
//
// Collection-type handlers run sequentially under one per-tick timeout. A
// production leader can otherwise receive four full-prefix scans at the same
// time; under Redis migration load that can starve Raft heartbeats and cause
// callers to see connection resets. Urgent single-key compaction and TTL
// migration remain independently key-routed.
func (c *DeltaCompactor) SyncOnce(ctx context.Context) (err error) {
	if c.requestAdmission == nil || ctx.Value(redisOwnedRequestKey{}) != nil {
		return c.syncOnceOwned(ctx)
	}
	owner, err := c.requestAdmission(ctx)
	if owner != nil {
		defer owner.CancelAndJoin()
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if owner == nil {
		return errRedisAdmission
	}
	defer func() { err = errors.Join(err, owner.Finish(err)) }()
	if owner.Context() == nil {
		return errRedisAdmission
	}
	if err = owner.Validate(); err != nil {
		return errors.WithStack(err)
	}
	return c.syncOnceOwned(context.WithValue(owner.Context(), redisOwnedRequestKey{}, true))
}

func (c *DeltaCompactor) syncOnceOwned(ctx context.Context) error {
	if c.coord == nil {
		return nil
	}
	if active, until := c.backgroundBackoffActive(time.Now()); active {
		c.logger.DebugContext(ctx, "delta compactor: skipping pass during timeout backoff",
			"backoff_until", until)
		return nil
	}
	tickCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	// snapshotAt precedes the read timestamp, so a TTL-inline pass that reads
	// at readTS never reports a start later than its snapshot.
	snapshotAt := time.Now()
	readTimestamp, err := beginFencedReadSnapshot(tickCtx, c.coord, c.st,
		"redis delta compactor: begin read timestamp")
	if err != nil {
		return errors.WithStack(err)
	}
	tickCtx = readTimestamp.WithDispatchVoucher(tickCtx)
	readTS := readTimestamp.Timestamp()

	combined := c.compactBackgroundRotation(tickCtx, readTS, snapshotAt)
	if deltaCompactorBudgetExhausted(combined, tickCtx, ctx) {
		c.backoffBackgroundCompaction(c.timeoutBackoff)
		c.logger.WarnContext(ctx, "delta compactor: backing off after timeout",
			"backoff", c.timeoutBackoff,
			"error", combined)
	}
	return errors.WithStack(combined)
}

// rotationStart returns where a rotation over total items starts this tick.
// cursor is one of the compactor's rotation cursors, guarded by stateMu.
func (c *DeltaCompactor) rotationStart(cursor *int, total int) int {
	if total <= 0 {
		return 0
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if *cursor < 0 || *cursor >= total {
		*cursor = 0
	}
	return *cursor
}

// advanceRotation moves cursor past current, the item a tick just ran.
func (c *DeltaCompactor) advanceRotation(cursor *int, current, total int) {
	if total <= 0 {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	*cursor = (current + 1) % total
}

func (c *DeltaCompactor) compactHandlerSafely(ctx context.Context, h collectionDeltaHandler, readTS uint64) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			c.logger.Error("DeltaCompactor: panic in handler",
				slog.String("type", h.typeName),
				slog.Any("panic", rec))
			err = errors.Errorf("panic in %s compactor: %v", h.typeName, rec)
		}
	}()
	return c.compactHandler(ctx, h, readTS)
}

func (c *DeltaCompactor) backgroundBackoffActive(now time.Time) (bool, time.Time) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.backoffUntil.IsZero() {
		return false, time.Time{}
	}
	if now.Before(c.backoffUntil) {
		return true, c.backoffUntil
	}
	c.backoffUntil = time.Time{}
	return false, time.Time{}
}

func (c *DeltaCompactor) backoffBackgroundCompaction(d time.Duration) {
	if d <= 0 {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	c.backoffUntil = time.Now().Add(d)
}

func deltaCompactorBudgetExhausted(err error, workCtx, parentCtx context.Context) bool {
	if err == nil || workCtx == nil {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}
	return workCtx.Err() != nil
}

// collectionDeltaHandler holds the type-specific functions for one collection type.
type collectionDeltaHandler struct {
	typeName       string
	prefix         []byte
	extractUserKey func(key []byte) []byte
	acceptDeltaKV  func(*store.KVPair) bool
	// deltaKeyPrefixFn returns the prefix that covers all delta keys for a single
	// user key. Used by compactUrgentKey to perform a targeted single-key scan.
	deltaKeyPrefixFn func(userKey []byte) []byte
	buildElems       func(ctx context.Context, userKey []byte, deltaKVs []*store.KVPair, readTS uint64) ([]*kv.Elem[kv.OP], error)
}

// allHandlers returns the compaction handlers for all wide-column collection types.
func (c *DeltaCompactor) allHandlers() []collectionDeltaHandler {
	return []collectionDeltaHandler{
		c.listHandler(),
		c.legacyListHandler(),
		c.hashHandler(),
		c.setHandler(),
		c.zsetHandler(),
	}
}

// scanDeltaRaw scans the delta prefix for h starting from the stored cursor
// position and returns the scanned KVPairs plus a truncated flag.
// truncated is true when the scan returned exactly deltaCompactorTickScanLimit
// results, indicating there may be more keys beyond the current window.
// The caller is responsible for advancing the cursor via advanceCursor.
func (c *DeltaCompactor) scanDeltaRaw(ctx context.Context, h collectionDeltaHandler, readTS uint64) ([]*store.KVPair, bool, error) {
	// Build the effective start key: one byte past the cursor so we do not
	// re-scan the key we stopped at last tick.
	c.cursorMu.Lock()
	start := h.prefix
	if cur := c.cursors[h.typeName]; len(cur) > 0 {
		start = append(bytes.Clone(cur), cursorNextByte)
	}
	c.cursorMu.Unlock()

	end := store.PrefixScanEnd(h.prefix)
	kvs, err := requestScanAt(ctx, c.st, start, end, deltaCompactorTickScanLimit, readTS)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	return kvs, len(kvs) == deltaCompactorTickScanLimit, nil
}

// advanceCursor updates the persistent cursor for h after a compaction tick.
// lastScannedKey is the last key returned by the scan this tick (nil if the
// scan returned no results). truncated is true when the scan returned exactly
// deltaCompactorTickScanLimit results, indicating there may be more keys.
//
// Cursor policy: always advance to the last scanned key when the scan was
// truncated so the compactor makes steady forward progress through the
// keyspace. Near-threshold keys that were not compacted this tick will be
// revisited on the next full cycle. When the scan was not truncated, reset
// the cursor so the next tick starts from the beginning.
func (c *DeltaCompactor) advanceCursor(typeName string, lastScannedKey []byte, truncated bool) {
	c.cursorMu.Lock()
	defer c.cursorMu.Unlock()
	c.advanceCursorLocked(typeName, lastScannedKey, truncated)
}

// advanceCursorLocked is advanceCursor for callers holding cursorMu. It
// reports whether the cursor was reset, i.e. the scan reached the end of the
// prefix and the next one starts from the beginning.
func (c *DeltaCompactor) advanceCursorLocked(typeName string, lastScannedKey []byte, truncated bool) (reset bool) {
	if truncated && len(lastScannedKey) > 0 {
		c.cursors[typeName] = bytes.Clone(lastScannedKey)
		return false
	}
	delete(c.cursors, typeName)
	return true
}

// compactHandler scans the delta prefix for h, groups entries by userKey,
// and compacts any key that has accumulated enough deltas.
// All compactable keys are batched into a single OCC transaction to reduce
// Raft round-trips.
func (c *DeltaCompactor) compactHandler(ctx context.Context, h collectionDeltaHandler, readTS uint64) error {
	kvs, truncated, err := c.scanDeltaRaw(ctx, h, readTS)
	if err != nil {
		return err
	}

	rawKVs := kvs
	kvs = filterDeltaKVs(rawKVs, h.acceptDeltaKV)
	byKey, ukOrder := c.groupByUserKey(kvs, h.extractUserKey)
	lastScannedKey := c.splitGuardCursor(byKey, ukOrder, kvs, truncated)
	lastScannedKey = deltaCompactorCursorAfterFiltering(rawKVs, kvs, lastScannedKey, truncated, h.extractUserKey)

	allElems := c.buildBatchElems(ctx, h, byKey, ukOrder, readTS)

	if err := c.dispatchCompaction(ctx, readTS, allElems); err != nil {
		c.logger.WarnContext(ctx, "delta compactor: batch dispatch failed",
			"type", h.typeName, "error", err)
		return err
	}

	c.advanceCursor(h.typeName, lastScannedKey, truncated)
	return nil
}

func deltaCompactorCursorAfterFiltering(
	rawKVs, acceptedKVs []*store.KVPair,
	lastScannedKey []byte,
	truncated bool,
	extractUserKey func([]byte) []byte,
) []byte {
	if !truncated || len(rawKVs) == 0 {
		return lastScannedKey
	}
	if len(acceptedKVs) == 0 {
		return rawKVs[len(rawKVs)-1].Key
	}
	lastAcceptedKey := acceptedKVs[len(acceptedKVs)-1].Key
	switch {
	case len(lastScannedKey) == 0:
		if prev := rawKeyBeforeAcceptedTail(rawKVs, acceptedKVs, lastAcceptedKey, extractUserKey); len(prev) > 0 {
			return prev
		}
		if rawPageHasRejectedTailAfter(rawKVs, lastAcceptedKey) {
			return rawKVs[len(rawKVs)-1].Key
		}
	case !bytes.Equal(lastScannedKey, lastAcceptedKey) && rawPageHasRejectedTailAfter(rawKVs, lastAcceptedKey):
		return rawKVs[len(rawKVs)-1].Key
	}
	return lastScannedKey
}

func rawPageHasRejectedTailAfter(rawKVs []*store.KVPair, acceptedKey []byte) bool {
	if len(rawKVs) == 0 || len(acceptedKey) == 0 {
		return false
	}
	for i := len(rawKVs) - 1; i >= 0; i-- {
		if rawKVs[i] != nil && bytes.Equal(rawKVs[i].Key, acceptedKey) {
			return i < len(rawKVs)-1
		}
	}
	return false
}

func rawKeyBeforeAcceptedTail(
	rawKVs, acceptedKVs []*store.KVPair,
	acceptedKey []byte,
	extractUserKey func([]byte) []byte,
) []byte {
	if len(rawKVs) < 2 || len(acceptedKey) == 0 {
		return nil
	}
	last := len(rawKVs) - 1
	if rawKVs[last] == nil || !bytes.Equal(rawKVs[last].Key, acceptedKey) {
		return nil
	}
	acceptedUserKey := []byte(nil)
	if extractUserKey != nil {
		acceptedUserKey = extractUserKey(acceptedKey)
	}
	acceptedKeys := deltaCompactorAcceptedKeySet(acceptedKVs)
	for i := last - 1; i >= 0; i-- {
		if rawKVs[i] == nil {
			continue
		}
		if deltaCompactorSameAcceptedTailUser(rawKVs[i].Key, acceptedKeys, acceptedUserKey, extractUserKey) {
			continue
		}
		return rawKVs[i].Key
	}
	return nil
}

func deltaCompactorAcceptedKeySet(acceptedKVs []*store.KVPair) map[string]struct{} {
	acceptedKeys := make(map[string]struct{}, len(acceptedKVs))
	for _, kvp := range acceptedKVs {
		if kvp != nil {
			acceptedKeys[string(kvp.Key)] = struct{}{}
		}
	}
	return acceptedKeys
}

func deltaCompactorSameAcceptedTailUser(
	rawKey []byte,
	acceptedKeys map[string]struct{},
	acceptedUserKey []byte,
	extractUserKey func([]byte) []byte,
) bool {
	if len(acceptedUserKey) == 0 || extractUserKey == nil {
		return false
	}
	if _, accepted := acceptedKeys[string(rawKey)]; !accepted {
		return false
	}
	return bytes.Equal(extractUserKey(rawKey), acceptedUserKey)
}

// groupByUserKey groups KVPairs by their user key, returning both the map and
// the unique user keys in lexicographic (scan) order.
func filterDeltaKVs(kvs []*store.KVPair, accept func(*store.KVPair) bool) []*store.KVPair {
	if accept == nil || len(kvs) == 0 {
		return kvs
	}
	out := kvs[:0]
	for _, pair := range kvs {
		if accept(pair) {
			out = append(out, pair)
		}
	}
	return out
}

func (c *DeltaCompactor) groupByUserKey(kvs []*store.KVPair, extractUserKey func([]byte) []byte) (map[string][]*store.KVPair, []string) {
	byKey := make(map[string][]*store.KVPair)
	var ukOrder []string
	for _, pair := range kvs {
		uk := extractUserKey(pair.Key)
		if uk == nil {
			continue
		}
		k := string(uk)
		if _, seen := byKey[k]; !seen {
			ukOrder = append(ukOrder, k)
		}
		byKey[k] = append(byKey[k], pair)
	}
	return byKey, ukOrder
}

// splitGuardCursor implements the scan window split guard and returns the
// effective last-scanned key for cursor advancement.
//
// When the scan is truncated the last user key in the window may have deltas
// that straddle the window boundary. If its visible count is below the
// compaction threshold those deltas would be skipped this tick, and advancing
// the cursor past them prevents them from merging with the deltas in the next
// window — leaving them stranded until the next full cycle.
//
// When that condition is detected, the last user key is removed from byKey and
// the cursor is backtracked to the last delta key of the penultimate user key
// (or nil to reset to the prefix start) so the next tick re-scans the full
// combined delta set.
func (c *DeltaCompactor) splitGuardCursor(byKey map[string][]*store.KVPair, ukOrder []string, kvs []*store.KVPair, truncated bool) []byte {
	var lastScannedKey []byte
	if len(kvs) > 0 {
		lastScannedKey = kvs[len(kvs)-1].Key
	}
	if !truncated || len(ukOrder) == 0 {
		return lastScannedKey
	}
	lastUK := ukOrder[len(ukOrder)-1]
	if len(byKey[lastUK]) >= c.maxCount {
		return lastScannedKey
	}
	// Backtrack: exclude last user key and reset cursor to penultimate key.
	delete(byKey, lastUK)
	ukOrder = ukOrder[:len(ukOrder)-1]
	if len(ukOrder) == 0 {
		return nil // reset to prefix start
	}
	prev := ukOrder[len(ukOrder)-1]
	prevPairs := byKey[prev]
	return prevPairs[len(prevPairs)-1].Key
}

// buildBatchElems builds OCC elems for all user keys in byKey that meet the
// delta threshold. ukOrder gives the lexicographic scan order so that
// compaction is deterministic and has good I/O locality regardless of Go's
// random map iteration. Keys removed from byKey by splitGuardCursor are
// skipped via the presence check.
func (c *DeltaCompactor) buildBatchElems(ctx context.Context, h collectionDeltaHandler, byKey map[string][]*store.KVPair, ukOrder []string, readTS uint64) []*kv.Elem[kv.OP] {
	var allElems []*kv.Elem[kv.OP]
	for _, ukStr := range ukOrder {
		deltaKVs, ok := byKey[ukStr]
		if !ok {
			continue // removed by splitGuardCursor
		}
		if len(deltaKVs) < c.maxCount {
			continue
		}
		userKey := []byte(ukStr)
		// In sharded deployments IsLeaderForKey returns false for keys whose
		// shard this node does not lead. Skip those to avoid dispatching a
		// transaction that the responsible leader will reject.
		if !c.coord.IsLeaderForKey(redisUserRouteKey(userKey)) {
			continue
		}
		elems, buildErr := h.buildElems(ctx, userKey, deltaKVs, readTS)
		if buildErr != nil {
			c.logger.WarnContext(ctx, "delta compactor: failed to build elems",
				"type", h.typeName, "key", ukStr, "error", buildErr)
			continue
		}
		allElems = append(allElems, elems...)
		c.logger.InfoContext(ctx, "delta compactor: queued for compaction",
			"type", h.typeName, "key", ukStr, "delta_count", len(deltaKVs))
	}
	return allElems
}

// dispatchCompaction commits elems as an OCC transaction. The commit
// timestamp is drawn through the coordinator's timestamp allocator even though
// compaction is idempotent in outcome: an unfenced ts inside a stale leader's
// window can still produce post-compaction OCC ordering surprises against
// subsequent client writes, so fail-closed is the right default here too
// (claude-bot review on PR #871 Phase 2b).
func (c *DeltaCompactor) dispatchCompaction(ctx context.Context, readTS uint64, elems []*kv.Elem[kv.OP]) error {
	if len(elems) == 0 {
		return nil
	}
	commitTS, err := kv.NextTimestampAfterThrough(ctx, c.coord, normalizeStartTS(readTS), "dispatchCompaction: allocate commitTS")
	if err != nil {
		return errors.WithStack(err)
	}
	_, err = kv.DispatchWithReadTimestamp(ctx, c.coord, &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  normalizeStartTS(readTS),
		CommitTS: commitTS,
		Elems:    elems,
	})
	return errors.WithStack(err)
}

// loadListBaseMeta reads the base list metadata key. Returns a zero ListMeta
// if the key does not exist (all state may be in uncompacted delta keys).
func (c *DeltaCompactor) loadListBaseMeta(ctx context.Context, userKey []byte, readTS uint64) (store.ListMeta, []byte, error) {
	raw, err := requestGetAt(ctx, c.st, store.ListMetaKey(userKey), readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return store.ListMeta{}, nil, nil
		}
		return store.ListMeta{}, nil, errors.WithStack(err)
	}
	meta, err := store.UnmarshalListMeta(raw)
	return meta, raw, errors.WithStack(err)
}

func compactedMetaExpireAt(
	ctx context.Context,
	st store.MVCCStore,
	userKey []byte,
	readTS uint64,
	raw []byte,
	inlineSize int,
	expireAt uint64,
	deltaKVs []*store.KVPair,
	deltaScanPrefix []byte,
) (uint64, error) {
	if len(raw) == inlineSize {
		return expireAt, nil
	}
	ttlMs, ttlCommitTS, found, err := legacyTTLMillisWithCommitTSAt(ctx, st, userKey, readTS)
	if err != nil || !found {
		return 0, err
	}
	if len(raw) == 0 && legacyTTLPrecedesAllMetaDeltas(ttlCommitTS, deltaKVs, deltaScanPrefix) {
		return 0, nil
	}
	return ttlMs, nil
}

func legacyTTLMillisWithCommitTSAt(ctx context.Context, st store.MVCCStore, userKey []byte, readTS uint64) (uint64, uint64, bool, error) {
	ttlKey := redisTTLKey(userKey)
	raw, err := requestGetAt(ctx, st, ttlKey, readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return 0, 0, false, nil
		}
		return 0, 0, false, errors.WithStack(err)
	}
	ttl, err := decodeRedisTTL(raw)
	if err != nil {
		return 0, 0, false, err
	}
	commitTS, ok, err := st.LatestCommitTS(ctx, ttlKey)
	if err != nil {
		return 0, 0, false, errors.WithStack(err)
	}
	return redisExpireAtMillis(ttl), commitTS, ok, nil
}

func legacyTTLPrecedesAllMetaDeltas(ttlCommitTS uint64, deltaKVs []*store.KVPair, deltaScanPrefix []byte) bool {
	minDeltaTS, ok := minMetaDeltaCommitTS(deltaKVs, deltaScanPrefix)
	return ok && ttlCommitTS < minDeltaTS
}

func minMetaDeltaCommitTS(deltaKVs []*store.KVPair, deltaScanPrefix []byte) (uint64, bool) {
	var minTS uint64
	found := false
	for _, pair := range deltaKVs {
		if pair == nil || !bytes.HasPrefix(pair.Key, deltaScanPrefix) {
			continue
		}
		rest := pair.Key[len(deltaScanPrefix):]
		if len(rest) < metaDeltaCommitTSBytes {
			continue
		}
		ts := binary.BigEndian.Uint64(rest[:metaDeltaCommitTSBytes])
		if !found || ts < minTS {
			minTS = ts
			found = true
		}
	}
	return minTS, found
}

// sumListMetaDeltas aggregates HeadDelta and LenDelta across all delta KVPairs.
func sumListMetaDeltas(deltaKVs []*store.KVPair) (headDelta, lenDelta int64, err error) {
	for _, d := range deltaKVs {
		md, unmarshalErr := store.UnmarshalListMetaDelta(d.Value)
		if unmarshalErr != nil {
			return 0, 0, errors.WithStack(unmarshalErr)
		}
		headDelta += md.HeadDelta
		lenDelta += md.LenDelta
	}
	return headDelta, lenDelta, nil
}

// --- List handler ---

func (c *DeltaCompactor) listHandler() collectionDeltaHandler {
	return collectionDeltaHandler{
		typeName:         "list",
		prefix:           []byte(store.ListMetaDeltaPrefix),
		extractUserKey:   store.ExtractListUserKeyFromDelta,
		acceptDeltaKV:    isListMetaDeltaKV,
		deltaKeyPrefixFn: store.ListMetaDeltaScanPrefix,
		buildElems:       c.buildListCompactElems,
	}
}

func (c *DeltaCompactor) legacyListHandler() collectionDeltaHandler {
	return collectionDeltaHandler{
		typeName:         "list-legacy",
		prefix:           []byte(store.LegacyListMetaDeltaPrefix),
		extractUserKey:   store.ExtractLegacyListUserKeyFromDelta,
		acceptDeltaKV:    isListMetaDeltaKV,
		deltaKeyPrefixFn: store.LegacyListMetaDeltaScanPrefix,
		buildElems:       c.buildLegacyListCompactElems,
	}
}

func isListMetaDeltaKV(pair *store.KVPair) bool {
	return pair != nil && store.IsListMetaDeltaValue(pair.Value)
}

func (c *DeltaCompactor) buildListCompactElems(ctx context.Context, userKey []byte, deltaKVs []*store.KVPair, readTS uint64) ([]*kv.Elem[kv.OP], error) {
	return c.buildListCompactElemsWithDeltaPrefix(ctx, userKey, deltaKVs, readTS, store.ListMetaDeltaScanPrefix(userKey))
}

func (c *DeltaCompactor) buildLegacyListCompactElems(ctx context.Context, userKey []byte, deltaKVs []*store.KVPair, readTS uint64) ([]*kv.Elem[kv.OP], error) {
	return c.buildListCompactElemsWithDeltaPrefix(ctx, userKey, deltaKVs, readTS, store.LegacyListMetaDeltaScanPrefix(userKey))
}

func (c *DeltaCompactor) buildListCompactElemsWithDeltaPrefix(ctx context.Context, userKey []byte, deltaKVs []*store.KVPair, readTS uint64, deltaScanPrefix []byte) ([]*kv.Elem[kv.OP], error) {
	// Read base metadata (may not exist if all state is in deltas).
	baseMeta, rawBaseMeta, err := c.loadListBaseMeta(ctx, userKey, readTS)
	if err != nil {
		return nil, err
	}
	expireAt, err := compactedMetaExpireAt(
		ctx, c.st, userKey, readTS, rawBaseMeta, redisWideMetaInlineSizeBytes, baseMeta.ExpireAt,
		deltaKVs, deltaScanPrefix,
	)
	if err != nil {
		return nil, err
	}

	headDelta, lenDelta, err := sumListMetaDeltas(deltaKVs)
	if err != nil {
		return nil, err
	}

	newMeta := store.ListMeta{
		Head:     baseMeta.Head + headDelta,
		Len:      baseMeta.Len + lenDelta,
		ExpireAt: expireAt,
	}
	if newMeta.Len < 0 {
		if c.logger.Enabled(ctx, slog.LevelWarn) {
			c.logger.WarnContext(ctx, "delta compactor: clamping negative list length to 0",
				"key", string(userKey), "computed_len", newMeta.Len)
		}
		newMeta.Len = 0
	}
	newMeta.Tail = newMeta.Head + newMeta.Len

	metaElem, err := listMetaElemForLen(store.ListMetaKey(userKey), newMeta)
	if err != nil {
		return nil, err
	}

	// Pre-fetch stale claim keys before allocating elems so the initial
	// capacity covers both delta deletes and claim GC entries, avoiding
	// slice reallocations when the claim list is large.
	claimElems, claimErr := c.collectStaleClaimElems(ctx, userKey, newMeta, readTS)
	if claimErr != nil {
		if c.logger.Enabled(ctx, slog.LevelWarn) {
			c.logger.WarnContext(ctx, "delta compactor: claim key GC scan failed; skipping",
				"key", string(userKey), "error", claimErr)
		}
		claimElems = nil
	}

	// GC stale claim keys produced by LPOP/RPOP. Claim keys outside the
	// current [Head, Tail) window will never again be needed for OCC
	// conflict detection and can be deleted safely.
	elems := make([]*kv.Elem[kv.OP], 0, 1+len(deltaKVs)+len(claimElems))
	elems = append(elems, metaElem)
	for _, d := range deltaKVs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: bytes.Clone(d.Key), GroupID: d.RouteGroupID})
	}
	return append(elems, claimElems...), nil
}

// collectStaleClaimElems returns Del elems for claim keys that lie outside the
// current [newMeta.Head, newMeta.Tail) window. These are claim keys for
// positions that have already been popped (< Head) or never existed (>= Tail).
// At most deltaCompactorTickScanLimit keys are collected per call to bound I/O.
func (c *DeltaCompactor) collectStaleClaimElems(ctx context.Context, userKey []byte, newMeta store.ListMeta, readTS uint64) ([]*kv.Elem[kv.OP], error) {
	claimPrefix := store.ListClaimScanPrefix(userKey)
	claimPrefixEnd := store.PrefixScanEnd(claimPrefix)
	var elems []*kv.Elem[kv.OP]

	// Stale LPOP claims: claim keys for seq < newMeta.Head.
	lpopEnd := store.ListClaimKey(userKey, newMeta.Head)
	lpopKVs, err := requestScanAt(ctx, c.st, claimPrefix, lpopEnd, deltaCompactorTickScanLimit, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	for _, pair := range lpopKVs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: bytes.Clone(pair.Key)})
	}

	// Stale RPOP claims: claim keys for seq >= newMeta.Tail.
	rpopStart := store.ListClaimKey(userKey, newMeta.Tail)
	rpopKVs, err := requestScanAt(ctx, c.st, rpopStart, claimPrefixEnd, deltaCompactorTickScanLimit, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	for _, pair := range rpopKVs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: bytes.Clone(pair.Key)})
	}

	return elems, nil
}

// listMetaElemForLen returns a Put or Del elem for the list metadata key.
// When Len==0 a Del is returned to match Redis semantics (empty list = non-existent).
func listMetaElemForLen(metaKey []byte, meta store.ListMeta) (*kv.Elem[kv.OP], error) {
	if meta.Len == 0 {
		return &kv.Elem[kv.OP]{Op: kv.Del, Key: metaKey}, nil
	}
	metaBytes, err := store.MarshalListMeta(meta)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &kv.Elem[kv.OP]{Op: kv.Put, Key: metaKey, Value: metaBytes}, nil
}

// simpleLenHandlerParams holds all type-specific configuration for a
// Hash/Set/ZSet compaction handler. All three types carry only a LenDelta,
// so a single factory (makeSimpleLenHandler) produces all three handlers.
type simpleLenHandlerParams struct {
	typeName         string
	deltaPrefix      string
	extractUserKey   func(key []byte) []byte
	deltaKeyPrefixFn func(userKey []byte) []byte
	metaKeyFn        func(userKey []byte) []byte
	unmarshalBase    func([]byte) (int64, uint64, error)
	unmarshalDelta   func([]byte) (int64, error)
	marshalBase      func(int64, uint64) []byte
}

func (c *DeltaCompactor) makeSimpleLenHandler(p simpleLenHandlerParams) collectionDeltaHandler {
	return collectionDeltaHandler{
		typeName:         p.typeName,
		prefix:           []byte(p.deltaPrefix),
		extractUserKey:   p.extractUserKey,
		deltaKeyPrefixFn: p.deltaKeyPrefixFn,
		buildElems: func(ctx context.Context, userKey []byte, deltaKVs []*store.KVPair, readTS uint64) ([]*kv.Elem[kv.OP], error) {
			return c.buildSimpleCompactElems(ctx, userKey, deltaKVs, readTS,
				p.metaKeyFn(userKey),
				p.deltaKeyPrefixFn(userKey),
				p.unmarshalBase,
				p.unmarshalDelta,
				p.marshalBase,
			)
		},
	}
}

func (c *DeltaCompactor) hashHandler() collectionDeltaHandler {
	return c.makeSimpleLenHandler(simpleLenHandlerParams{
		typeName:         "hash",
		deltaPrefix:      store.HashMetaDeltaPrefix,
		extractUserKey:   store.ExtractHashUserKeyFromDelta,
		deltaKeyPrefixFn: store.HashMetaDeltaScanPrefix,
		metaKeyFn:        store.HashMetaKey,
		unmarshalBase: func(b []byte) (int64, uint64, error) {
			m, err := store.UnmarshalHashMeta(b)
			return m.Len, m.ExpireAt, errors.WithStack(err)
		},
		unmarshalDelta: func(b []byte) (int64, error) {
			d, err := store.UnmarshalHashMetaDelta(b)
			return d.LenDelta, errors.WithStack(err)
		},
		marshalBase: func(n int64, expireAt uint64) []byte {
			return store.MarshalHashMeta(store.HashMeta{Len: n, ExpireAt: expireAt})
		},
	})
}

func (c *DeltaCompactor) setHandler() collectionDeltaHandler {
	return c.makeSimpleLenHandler(simpleLenHandlerParams{
		typeName:         string(redisTypeSet),
		deltaPrefix:      store.SetMetaDeltaPrefix,
		extractUserKey:   store.ExtractSetUserKeyFromDelta,
		deltaKeyPrefixFn: store.SetMetaDeltaScanPrefix,
		metaKeyFn:        store.SetMetaKey,
		unmarshalBase: func(b []byte) (int64, uint64, error) {
			m, err := store.UnmarshalSetMeta(b)
			return m.Len, m.ExpireAt, errors.WithStack(err)
		},
		unmarshalDelta: func(b []byte) (int64, error) {
			d, err := store.UnmarshalSetMetaDelta(b)
			return d.LenDelta, errors.WithStack(err)
		},
		marshalBase: func(n int64, expireAt uint64) []byte {
			return store.MarshalSetMeta(store.SetMeta{Len: n, ExpireAt: expireAt})
		},
	})
}

func (c *DeltaCompactor) zsetHandler() collectionDeltaHandler {
	return c.makeSimpleLenHandler(simpleLenHandlerParams{
		typeName:         "zset",
		deltaPrefix:      store.ZSetMetaDeltaPrefix,
		extractUserKey:   store.ExtractZSetUserKeyFromDelta,
		deltaKeyPrefixFn: store.ZSetMetaDeltaScanPrefix,
		metaKeyFn:        store.ZSetMetaKey,
		unmarshalBase: func(b []byte) (int64, uint64, error) {
			m, err := store.UnmarshalZSetMeta(b)
			return m.Len, m.ExpireAt, errors.WithStack(err)
		},
		unmarshalDelta: func(b []byte) (int64, error) {
			d, err := store.UnmarshalZSetMetaDelta(b)
			return d.LenDelta, errors.WithStack(err)
		},
		marshalBase: func(n int64, expireAt uint64) []byte {
			return store.MarshalZSetMeta(store.ZSetMeta{Len: n, ExpireAt: expireAt})
		},
	})
}

// foldSimpleLenDeltas folds deltaKVs and additionalDelta into a new base meta
// element plus DEL operations for each consumed delta key. It is the shared core
// used by both the background DeltaCompactor and the inline Lua compaction path.
func foldSimpleLenDeltas(
	deltaKVs []*store.KVPair,
	additionalDelta int64,
	baseLen int64,
	expireAt uint64,
	metaKey []byte,
	unmarshalDelta func([]byte) (int64, error),
	marshalBase func(int64, uint64) []byte,
) ([]*kv.Elem[kv.OP], error) {
	var deltaSum int64
	for _, d := range deltaKVs {
		v, err := unmarshalDelta(d.Value)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		deltaSum += v
	}
	newLen := baseLen + deltaSum + additionalDelta
	if newLen < 0 {
		newLen = 0
	}
	metaElem := simpleMetaElemForLen(metaKey, newLen, expireAt, marshalBase)
	elems := make([]*kv.Elem[kv.OP], 0, 1+len(deltaKVs))
	elems = append(elems, metaElem)
	for _, d := range deltaKVs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: bytes.Clone(d.Key), GroupID: d.RouteGroupID})
	}
	return elems, nil
}

// buildSimpleCompactElems folds deltaKVs into a single base-meta update.
// It is used by Hash, Set, and ZSet compaction, which all carry only a LenDelta.
func (c *DeltaCompactor) buildSimpleCompactElems(
	ctx context.Context,
	userKey []byte,
	deltaKVs []*store.KVPair,
	readTS uint64,
	metaKey []byte,
	deltaScanPrefix []byte,
	unmarshalBase func([]byte) (int64, uint64, error),
	unmarshalDelta func([]byte) (int64, error),
	marshalBase func(int64, uint64) []byte,
) ([]*kv.Elem[kv.OP], error) {
	raw, err := requestGetAt(ctx, c.st, metaKey, readTS)
	var baseLen int64
	var expireAt uint64
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return nil, errors.WithStack(err)
	}
	if err == nil {
		baseLen, expireAt, err = unmarshalBase(raw)
		if err != nil {
			return nil, errors.WithStack(err)
		}
	}
	expireAt, err = compactedMetaExpireAt(
		ctx, c.st, userKey, readTS, raw, redisSimpleMetaInlineSizeBytes, expireAt,
		deltaKVs, deltaScanPrefix,
	)
	if err != nil {
		return nil, err
	}
	return foldSimpleLenDeltas(deltaKVs, 0, baseLen, expireAt, metaKey, unmarshalDelta, marshalBase)
}

const (
	// Inline compaction fires at the read-side hard limit so a hot key is
	// folded before the next delta write pushes it into ErrDeltaScanTruncated.
	inlineMetaCompactionThreshold = store.MaxDeltaScanLimit
	// zsetInlineMetaCompactionThreshold is kept for existing tests and call sites.
	zsetInlineMetaCompactionThreshold = inlineMetaCompactionThreshold
	listInlineMetaCompactionThreshold = inlineMetaCompactionThreshold
)

func (r *RedisServer) listInlineMetaCompactionElems(
	ctx context.Context, key []byte, readTS uint64, additionalDelta store.ListMetaDelta, additionalDeltaEntries int,
) ([]*kv.Elem[kv.OP], bool, error) {
	prefix := store.ListMetaDeltaScanPrefix(key)
	end := store.PrefixScanEnd(prefix)
	deltaKVs, err := requestScanAt(ctx, r.store, prefix, end, listInlineMetaCompactionThreshold+1, readTS)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	if len(deltaKVs)+additionalDeltaEntries <= store.MaxDeltaScanLimit {
		return nil, false, nil
	}

	baseMeta, raw, err := r.loadListBaseMetaForInlineCompaction(ctx, key, readTS)
	if err != nil {
		return nil, false, err
	}
	expireAt, err := compactedMetaExpireAt(ctx, r.store, key, readTS, raw, redisWideMetaInlineSizeBytes, baseMeta.ExpireAt, deltaKVs, prefix)
	if err != nil {
		return nil, false, err
	}

	elems, err := buildListInlineMetaCompactionElems(key, baseMeta, expireAt, additionalDelta, deltaKVs)
	if err != nil {
		return nil, false, err
	}
	return elems, true, nil
}

func (r *RedisServer) loadListBaseMetaForInlineCompaction(ctx context.Context, key []byte, readTS uint64) (store.ListMeta, []byte, error) {
	raw, err := requestGetAt(ctx, r.store, store.ListMetaKey(key), readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return store.ListMeta{}, nil, nil
		}
		return store.ListMeta{}, nil, errors.WithStack(err)
	}
	baseMeta, err := store.UnmarshalListMeta(raw)
	if err != nil {
		return store.ListMeta{}, nil, errors.WithStack(err)
	}
	return baseMeta, raw, nil
}

func buildListInlineMetaCompactionElems(
	key []byte, baseMeta store.ListMeta, expireAt uint64, additionalDelta store.ListMetaDelta, deltaKVs []*store.KVPair,
) ([]*kv.Elem[kv.OP], error) {
	headDelta, lenDelta, err := sumListMetaDeltas(deltaKVs)
	if err != nil {
		return nil, err
	}
	newMeta := store.ListMeta{
		Head:     baseMeta.Head + headDelta + additionalDelta.HeadDelta,
		Len:      baseMeta.Len + lenDelta + additionalDelta.LenDelta,
		ExpireAt: expireAt,
	}
	if newMeta.Len < 0 {
		newMeta.Len = 0
	}
	newMeta.Tail = newMeta.Head + newMeta.Len

	metaElem, err := listMetaElemForLen(store.ListMetaKey(key), newMeta)
	if err != nil {
		return nil, err
	}
	elems := make([]*kv.Elem[kv.OP], 0, 1+len(deltaKVs))
	elems = append(elems, metaElem)
	for _, d := range deltaKVs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: bytes.Clone(d.Key)})
	}
	return elems, nil
}

// zsetInlineMetaCompactionElems checks whether ZSetMetaDeltaKeys for key have
// accumulated past the inline threshold. When they have, it returns elems that
// fold them (together with additionalDelta) into a single base ZSetMetaKey and
// deletes the old delta keys. Returns (nil, false, nil) when the threshold is not
// met; the caller should write a new ZSetMetaDeltaKey instead.
func (r *RedisServer) zsetInlineMetaCompactionElems(
	ctx context.Context, key []byte, readTS uint64, additionalDelta int64,
) ([]*kv.Elem[kv.OP], bool, error) {
	prefix := store.ZSetMetaDeltaScanPrefix(key)
	end := store.PrefixScanEnd(prefix)
	// Scan threshold+1 to distinguish "exactly threshold" from "below threshold".
	deltaKVs, err := requestScanAt(ctx, r.store, prefix, end, zsetInlineMetaCompactionThreshold+1, readTS)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	if len(deltaKVs) < zsetInlineMetaCompactionThreshold {
		return nil, false, nil
	}
	raw, err := requestGetAt(ctx, r.store, store.ZSetMetaKey(key), readTS)
	var baseLen int64
	var expireAt uint64
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return nil, false, errors.WithStack(err)
	}
	if err == nil {
		m, unmarshalErr := store.UnmarshalZSetMeta(raw)
		if unmarshalErr != nil {
			return nil, false, errors.WithStack(unmarshalErr)
		}
		baseLen = m.Len
		expireAt = m.ExpireAt
	}
	expireAt, err = compactedMetaExpireAt(ctx, r.store, key, readTS, raw, redisSimpleMetaInlineSizeBytes, expireAt, deltaKVs, prefix)
	if err != nil {
		return nil, false, err
	}
	elems, err := foldSimpleLenDeltas(
		deltaKVs, additionalDelta, baseLen, expireAt,
		store.ZSetMetaKey(key),
		func(b []byte) (int64, error) {
			d, unmarshalErr := store.UnmarshalZSetMetaDelta(b)
			return d.LenDelta, errors.WithStack(unmarshalErr)
		},
		func(n int64, ttl uint64) []byte { return store.MarshalZSetMeta(store.ZSetMeta{Len: n, ExpireAt: ttl}) },
	)
	return elems, true, err
}

// simpleMetaElemForLen returns a Put or Del elem for a Hash/Set/ZSet metadata key.
// When newLen==0 a Del is returned to match Redis semantics (empty collection = non-existent).
func simpleMetaElemForLen(metaKey []byte, newLen int64, expireAt uint64, marshalBase func(int64, uint64) []byte) *kv.Elem[kv.OP] {
	if newLen == 0 {
		return &kv.Elem[kv.OP]{Op: kv.Del, Key: metaKey}
	}
	return &kv.Elem[kv.OP]{Op: kv.Put, Key: metaKey, Value: marshalBase(newLen, expireAt)}
}
