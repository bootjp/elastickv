package adapter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type throttleObserveReport struct {
	queue           string
	action          string
	tokensRemaining float64
	throttled       bool
}

type throttleForgetReport struct {
	queue  string
	action string
}

type throttleSyncReport struct {
	queue   string
	enabled []string
}

type recordingSQSThrottleObserver struct {
	reports    []throttleObserveReport
	rejections []throttleForgetReport
	forgotten  []throttleForgetReport
	syncs      []throttleSyncReport
	seq        uint64
	actionSeq  map[throttleForgetReport]uint64
}

func (r *recordingSQSThrottleObserver) ObserveThrottleDecision(queue string, action string, tokensRemaining float64, throttled bool) {
	r.seq++
	if r.actionSeq == nil {
		r.actionSeq = map[throttleForgetReport]uint64{}
	}
	r.actionSeq[throttleForgetReport{queue: queue, action: action}] = r.seq
	r.reports = append(r.reports, throttleObserveReport{
		queue:           queue,
		action:          action,
		tokensRemaining: tokensRemaining,
		throttled:       throttled,
	})
}

func (r *recordingSQSThrottleObserver) ObserveThrottleRejection(queue string, action string) {
	r.rejections = append(r.rejections, throttleForgetReport{queue: queue, action: action})
}

func (r *recordingSQSThrottleObserver) ForgetThrottleAction(queue string, action string) {
	if r.actionSeq != nil {
		delete(r.actionSeq, throttleForgetReport{queue: queue, action: action})
	}
	r.forgotten = append(r.forgotten, throttleForgetReport{queue: queue, action: action})
}

func (r *recordingSQSThrottleObserver) ForgetThrottleActionBefore(queue string, action string, cutoff uint64) {
	key := throttleForgetReport{queue: queue, action: action}
	if r.actionSeq != nil {
		if seq := r.actionSeq[key]; seq > cutoff {
			return
		}
		delete(r.actionSeq, key)
	}
	r.forgotten = append(r.forgotten, key)
}

func (r *recordingSQSThrottleObserver) ThrottleGaugeSnapshotCutoff() uint64 {
	return r.seq
}

func (r *recordingSQSThrottleObserver) SyncThrottleActions(queue string, enabledActions []string) {
	enabled := append([]string(nil), enabledActions...)
	r.syncs = append(r.syncs, throttleSyncReport{queue: queue, enabled: enabled})
	for _, action := range disabledThrottleMetricActionsFromEnabled(enabled) {
		r.ForgetThrottleAction(queue, action)
	}
}

func disabledThrottleMetricActionsFromEnabled(enabledActions []string) []string {
	enabled := make(map[string]struct{}, len(enabledActions))
	for _, action := range enabledActions {
		enabled[action] = struct{}{}
	}
	disabled := make([]string, 0, len(sqsThrottleMetricActions))
	for _, action := range sqsThrottleMetricActions {
		if _, ok := enabled[action]; !ok {
			disabled = append(disabled, action)
		}
	}
	return disabled
}

// TestBucketStore_DefaultOff_ShortCircuit pins the contract that a
// nil throttle config never allocates a bucket and never rejects.
// This is the hot path for unconfigured queues — every nil-check that
// short-circuits keeps the per-request cost at one map-load on the
// SQSServer struct and one nil-comparison in charge().
func TestBucketStore_DefaultOff_ShortCircuit(t *testing.T) {
	t.Parallel()
	store := newBucketStoreDefault()
	for range 100 {
		out := store.charge(nil, "orders", bucketActionSend, 1, 1)
		require.True(t, out.allowed)
		require.False(t, out.bucketPresent, "nil cfg must not allocate a bucket")
	}
}

func TestSQSStandardSendRetryThrottle(t *testing.T) {
	t.Parallel()
	const capacity = 10
	config := &sqsQueueThrottle{SendCapacity: capacity, SendRefillPerSecond: 1}
	for _, tc := range []struct {
		name        string
		initial     *sqsQueueThrottle
		retry       *sqsQueueThrottle
		incarnation uint64
		wantReject  bool
	}{
		{"purge preserves charge", config, config, 1, false},
		{"recreated queue", config, config, 2, true},
		{"throttling enabled", nil, config, 1, true},
		{"refill rate changed", config, &sqsQueueThrottle{SendCapacity: capacity, SendRefillPerSecond: 2}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			putMeta := func(ts, generation, incarnation uint64, cfg *sqsQueueThrottle) {
				meta := &sqsQueueMeta{Name: "q", Generation: generation, Incarnation: incarnation, MaximumMessageSize: 262144, Throttle: cfg}
				body, err := encodeSQSQueueMeta(meta)
				require.NoError(t, err)
				require.NoError(t, st.PutAt(t.Context(), sqsQueueMetaKey("q"), body, ts, 0))
			}
			putMeta(1, 1, 1, tc.initial)
			coord := &sqsStandardSendCoordinator{firstError: certifiedSQSSendConflict(t)}
			server := NewSQSServer(nil, st, coord)
			now := time.Now()
			server.throttle = newBucketStore(func() time.Time { return now }, throttleIdleEvictAfter)
			// Leave exactly one token for the initial send.
			require.True(t, server.throttle.charge(tc.initial, "q", bucketActionSend, 1, capacity-1).allowed)
			coord.beforeFail = func() {
				putMeta(100, 2, tc.incarnation, tc.retry)
				if tc.wantReject {
					require.True(t, server.throttle.charge(tc.retry, "q", bucketActionSend, tc.incarnation, capacity).allowed)
				}
			}
			_, err := server.sendMessageCore(t.Context(), "q", sqsSendMessageInput{MessageBody: "one"})
			if tc.wantReject {
				var throttled *sqsThrottlingError
				require.ErrorAs(t, err, &throttled)
				require.Len(t, coord.requests, 1)
				return
			}
			require.NoError(t, err)
			require.Len(t, coord.requests, 2)
		})
	}
}

func TestSQSServer_ChargeQueueWithThrottleObservesMetrics(t *testing.T) {
	t.Parallel()
	observer := &recordingSQSThrottleObserver{}
	srv := NewSQSServer(nil, nil, nil, WithSQSThrottleObserver(observer))
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	srv.throttle = newBucketStore(func() time.Time { return now }, throttleIdleEvictAfter)
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}

	for range 10 {
		rec := httptest.NewRecorder()
		require.True(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, cfg, 1, 0))
	}
	rec := httptest.NewRecorder()
	require.False(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, cfg, 1, 0))
	require.Equal(t, http.StatusBadRequest, rec.Code)

	require.Len(t, observer.reports, 11)
	last := observer.reports[len(observer.reports)-1]
	require.Equal(t, "orders.fifo", last.queue)
	require.Equal(t, "send", last.action)
	require.True(t, last.throttled)
	require.InDelta(t, 0.0, last.tokensRemaining, 0.001)
}

func TestSQSServer_ChargeQueueWithThrottleDoesNotSyncMetricActions(t *testing.T) {
	t.Parallel()
	observer := &recordingSQSThrottleObserver{}
	srv := NewSQSServer(nil, nil, nil, WithSQSThrottleObserver(observer))
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}

	rec := httptest.NewRecorder()
	require.True(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, cfg, 1, 0))
	require.Empty(t, observer.syncs, "request-path throttle decisions must not sync enabled actions from a potentially stale meta snapshot")
	require.Empty(t, observer.forgotten, "request-path throttle decisions must not forget gauges from a potentially stale meta snapshot")

	observer.forgotten = nil
	observer.syncs = nil
	rec = httptest.NewRecorder()
	require.True(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, nil, 1, 0))
	require.Empty(t, observer.syncs)
	require.Empty(t, observer.forgotten)
}

func TestSQSServer_BeginThrottleResetSuppressesStaleMetricBeforeCleanup(t *testing.T) {
	t.Parallel()
	observer := &recordingSQSThrottleObserver{}
	srv := NewSQSServer(nil, nil, nil, WithSQSThrottleObserver(observer))
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	srv.throttle = newBucketStore(func() time.Time { return now }, throttleIdleEvictAfter)
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}

	staleEpoch := srv.throttle.queueEpoch("orders.fifo")
	resetCutoff := srv.beginThrottleReset("orders.fifo")
	rec := httptest.NewRecorder()
	require.True(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, cfg, 1, staleEpoch))
	require.Empty(t, observer.reports, "pre-reset epoch request must not publish a token gauge after the reset gate starts")

	srv.throttle.invalidateQueueBuckets("orders.fifo")
	freshEpoch := srv.throttle.queueEpoch("orders.fifo")
	rec = httptest.NewRecorder()
	require.True(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 1, cfg, 1, freshEpoch))
	require.Len(t, observer.reports, 1, "fresh post-reset request may publish a token gauge")

	srv.observeThrottleConfigChange("orders.fifo", cfg, []string{SQSThrottleActionSend}, resetCutoff)
	require.NotContains(t, observer.forgotten, throttleForgetReport{queue: "orders.fifo", action: SQSThrottleActionSend},
		"reset cleanup must preserve token gauges observed after the reset gate")
}

func TestSQSServer_ObserveThrottleDeletePreservesFreshGaugeAfterCutoff(t *testing.T) {
	t.Parallel()
	observer := &recordingSQSThrottleObserver{}
	srv := NewSQSServer(nil, nil, nil, WithSQSThrottleObserver(observer))

	observer.ObserveThrottleDecision("orders.fifo", SQSThrottleActionSend, 1, false)
	deleteCutoff := observer.ThrottleGaugeSnapshotCutoff()
	observer.ObserveThrottleDecision("orders.fifo", SQSThrottleActionSend, 9, false)

	srv.observeThrottleDelete("orders.fifo", deleteCutoff)

	require.NotContains(t, observer.forgotten, throttleForgetReport{queue: "orders.fifo", action: SQSThrottleActionSend},
		"stale delete cleanup must not erase a same-name new incarnation gauge observed after the cutoff")
	require.Contains(t, observer.forgotten, throttleForgetReport{queue: "orders.fifo", action: SQSThrottleActionReceive})
	require.Contains(t, observer.forgotten, throttleForgetReport{queue: "orders.fifo", action: SQSThrottleActionDefault})
}

func TestSQSServer_ChargeQueueWithThrottleCountsStaleRejectionAfterInvalidate(t *testing.T) {
	t.Parallel()
	observer := &recordingSQSThrottleObserver{}
	srv := NewSQSServer(nil, nil, nil, WithSQSThrottleObserver(observer))
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	srv.throttle = newBucketStore(func() time.Time { return now }, throttleIdleEvictAfter)
	cfg := &sqsQueueThrottle{SendCapacity: 1, SendRefillPerSecond: 1}

	staleEpoch := srv.throttle.queueEpoch("orders.fifo")
	srv.beginThrottleReset("orders.fifo")
	srv.throttle.invalidateQueueBuckets("orders.fifo")

	rec := httptest.NewRecorder()
	require.False(t, srv.chargeQueueWithThrottle(rec, "orders.fifo", bucketActionSend, 2, cfg, 1, staleEpoch))
	require.Empty(t, observer.reports, "stale pre-invalidation snapshot must not recreate a reset token gauge")
	require.Equal(t, []throttleForgetReport{{queue: "orders.fifo", action: SQSThrottleActionSend}}, observer.rejections)
}

// TestBucketStore_Empty_ShortCircuit covers the post-validator
// canonicalisation path: an all-zero sqsQueueThrottle is equivalent
// to nil. Without this branch, a queue whose operator wrote
// "ThrottleSendCapacity=0" would still pay the bucket allocation.
func TestBucketStore_Empty_ShortCircuit(t *testing.T) {
	t.Parallel()
	store := newBucketStoreDefault()
	out := store.charge(&sqsQueueThrottle{}, "orders", bucketActionSend, 1, 1)
	require.True(t, out.allowed)
	require.False(t, out.bucketPresent)
}

// TestBucketStore_FreshAllowsUpToCapacity checks the fresh-bucket
// initial-state contract: a brand-new bucket starts at full capacity
// and accepts exactly that many tokens before rejecting the next one.
// This matches both the AWS rate-limiter behaviour and the §3.1
// failover semantic ("fresh bucket on failover starts at capacity").
func TestBucketStore_FreshAllowsUpToCapacity(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	for i := range 10 {
		out := store.charge(cfg, "orders", bucketActionSend, 1, 1)
		require.True(t, out.allowed, "send %d must be allowed", i+1)
	}
	out := store.charge(cfg, "orders", bucketActionSend, 1, 1)
	require.False(t, out.allowed, "11th send must be rejected")
	require.Equal(t, time.Second, out.retryAfter, "Retry-After floor is 1s")
}

// TestBucketStore_RefillBetweenChargesUsesElapsed pins the refill
// math: tokens accrue at refillRate per elapsed second, capped at
// capacity. Time is injected so the test does not race the wall
// clock.
func TestBucketStore_RefillBetweenChargesUsesElapsed(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 5}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	// Drain.
	for range 10 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	// Advance 1.5s → 7.5 tokens accrued (capped under capacity 10).
	now = now.Add(1500 * time.Millisecond)
	for range 7 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
			"after 1.5s refill at 5 RPS, 7 sends must succeed")
	}
	// 8th must reject — only 7.5 tokens accrued, charged 7, leaves 0.5.
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
}

// TestBucketStore_RefillCapsAtCapacity pins the upper bound on
// long-idle refill: a queue idle for an hour does NOT come back with
// 3600 tokens — the bucket caps at the configured capacity.
func TestBucketStore_RefillCapsAtCapacity(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, 2*time.Hour)
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	now = now.Add(time.Hour) // 3600 seconds, would be 3600 tokens uncapped
	for range 10 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
		"refill capped at capacity: 11th send post-idle must reject")
}

// TestBucketStore_BatchRejectsWholeBatchWhenShort pins the §3.3
// "batch verbs charge before dispatching individual entries" rule.
// A bucket with 3 tokens facing a 10-entry batch rejects the whole
// call and consumes nothing — partial-credit behaviour would make the
// "I have 3, you wanted 10" semantics ambiguous and AWS itself
// rejects the whole call.
func TestBucketStore_BatchRejectsWholeBatchWhenShort(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	// Drain to 3.
	for range 7 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	}
	// Try a 10-entry batch — should reject without consuming the 3.
	out := store.charge(cfg, "orders", bucketActionSend, 1, 10)
	require.False(t, out.allowed)
	require.Equal(t, 7*time.Second, out.retryAfter,
		"Retry-After computed from (10-3)/1 = 7s")
	// The 3 leftover tokens are still spendable.
	for range 3 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
			"the rejected batch must not have drained the leftover credit")
	}
}

// TestBucketStore_RetryAfterUsesRequestedCount pins the §3.4 fix
// where the formula's numerator is the requested count, not 1. A
// SendMessageBatch of 10 against refillRate=1 with 0 tokens needs 10s
// to refill, not 1s — telling the client to wait 1s creates a busy-
// loop of premature retries that all reject again.
func TestBucketStore_RetryAfterUsesRequestedCount(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	for range 10 {
		store.charge(cfg, "orders", bucketActionSend, 1, 1)
	}
	// Now batch of 10 against an empty bucket: needs 10s to refill.
	out := store.charge(cfg, "orders", bucketActionSend, 1, 10)
	require.False(t, out.allowed)
	require.Equal(t, 10*time.Second, out.retryAfter)
}

// TestBucketStore_RetryAfterFloorWithSlowRefill pins the §3.4 rule
// for sub-1-RPS rates: SendRefillPerSecond=0.1 with 0 tokens needs
// 10s for the next single token, not 1s.
func TestBucketStore_RetryAfterFloorWithSlowRefill(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 0.1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	for range 10 {
		store.charge(cfg, "orders", bucketActionSend, 1, 1)
	}
	out := store.charge(cfg, "orders", bucketActionSend, 1, 1)
	require.False(t, out.allowed)
	require.Equal(t, 10*time.Second, out.retryAfter)
}

// TestBucketStore_ActionsHaveSeparateBuckets pins the (queue, action)
// granularity: a Send-bucket exhaustion does not leak into the Recv
// bucket's accounting and vice versa.
func TestBucketStore_ActionsHaveSeparateBuckets(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{
		SendCapacity: 10, SendRefillPerSecond: 1,
		RecvCapacity: 10, RecvRefillPerSecond: 1,
	}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	// Drain Send.
	for range 10 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	// Recv must still have full capacity.
	for range 10 {
		require.True(t, store.charge(cfg, "orders", bucketActionReceive, 1, 1).allowed)
	}
}

// TestBucketStore_QueuesHaveSeparateBuckets pins per-queue isolation:
// a noisy queue does not consume another queue's budget.
func TestBucketStore_QueuesHaveSeparateBuckets(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	for range 10 {
		store.charge(cfg, "orders", bucketActionSend, 1, 1)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	// Other queue, same cfg → fresh bucket.
	for range 10 {
		require.True(t, store.charge(cfg, "events", bucketActionSend, 1, 1).allowed)
	}
}

// TestBucketStore_DefaultBucketCovers covers the §3.2 "Default*"
// fallback: a verb that doesn't match Send or Recv falls through to
// Default, allowing operators to set one cap that covers everything.
func TestBucketStore_DefaultBucketCovers(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{
		DefaultCapacity: 5, DefaultRefillPerSecond: 1,
	}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	for range 5 {
		require.True(t, store.charge(cfg, "orders", bucketActionAny, 1, 1).allowed)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionAny, 1, 1).allowed)
	// And Send falls through to Default too when only Default is set.
	for range 5 {
		require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
			"Send falls through to Default which is empty")
	}
}

// TestBucketStore_ReconcilesBucketOnConfigChange pins the
// reconciliation contract: a cached bucket whose capacity/refillRate
// no longer match the queue's current Throttle config gets rebuilt
// on the next charge() call. Without this, a node that loses leadership
// during a SetQueueAttributes commit and regains it later would keep
// enforcing the prior leader-term's limits — the SetQueueAttributes
// invalidation only runs on the leader that processed the commit,
// so a different leader's stale buckets survive.
func TestBucketStore_ReconcilesBucketOnConfigChange(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	cfgOld := &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}
	// Drain the old bucket entirely.
	for range 10 {
		require.True(t, store.charge(cfgOld, "orders", bucketActionSend, 1, 1).allowed)
	}
	require.False(t, store.charge(cfgOld, "orders", bucketActionSend, 1, 1).allowed,
		"sanity: old config bucket exhausted")
	// Now charge with a NEW config — capacity 100, refill 50. The
	// bucket reconciliation must spot the cap/refill mismatch and
	// rebuild a fresh bucket at the new full capacity.
	cfgNew := &sqsQueueThrottle{SendCapacity: 100, SendRefillPerSecond: 50}
	for range 100 {
		require.True(t, store.charge(cfgNew, "orders", bucketActionSend, 1, 1).allowed,
			"new config charge must succeed against a fresh bucket; stale-bucket bug would reject")
	}
	// 101st must reject under the new cap.
	require.False(t, store.charge(cfgNew, "orders", bucketActionSend, 1, 1).allowed)
}

// TestBucketStore_ConcurrentReconciliationRespectsNewCapacity pins
// the CompareAndDelete fix: two concurrent
// goroutines hitting a stale bucket must not race each other into
// double-replacing the map entry. Without CompareAndDelete the
// second goroutine's unconditional Delete would evict the first
// goroutine's fresh bucket, leaving the second's fresh bucket
// behind — but the first's bucket is already being charged, so
// total charges across the mismatch window can exceed the new
// capacity.
//
// Race the test by having N goroutines each invoke charge() with
// the new config (post-mismatch) on the same (queue, action). The
// first one through builds the fresh bucket; every later one must
// observe the same fresh bucket and share its capacity. After all
// goroutines finish, total successful charges must equal exactly
// the new capacity — anything more means a Delete-after-replace
// orphaned a fresh bucket.
func TestBucketStore_ConcurrentReconciliationRespectsNewCapacity(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)

	// Seed the store with a stale bucket from cfgOld.
	cfgOld := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	for range 5 {
		require.True(t, store.charge(cfgOld, "orders", bucketActionSend, 1, 1).allowed)
	}

	// Now race many goroutines through the new config. Each charge
	// triggers reconciliation against cfgNew. The race window is
	// between Load detecting the stale bucket and CompareAndDelete +
	// LoadOrStore committing the replacement; without
	// CompareAndDelete, two racers can each Delete + LoadOrStore and
	// the loser's fresh bucket may end up orphaned while still being
	// charged through a leaked pointer.
	cfgNew := &sqsQueueThrottle{SendCapacity: 50, SendRefillPerSecond: 1}
	const goroutines = 200
	var (
		wg        sync.WaitGroup
		successes int64
		mu        sync.Mutex
	)
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if store.charge(cfgNew, "orders", bucketActionSend, 1, 1).allowed {
				mu.Lock()
				successes++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 50, successes,
		"exactly cfgNew.SendCapacity successes; a Delete-after-replace race would let some past the cap")
}

// TestBucketStore_SweepRaceDoesNotInflateBudget pins the sweep
// race fix. The earlier code path was:
//
//	sweep computes idle under mu, releases mu, then Deletes.
//	A concurrent charge() that loaded the same bucket pre-Delete
//	would refill+take after sweep released mu, then later requests
//	would miss the map and create a fresh full-capacity bucket —
//	a one-time burst of up to 2× capacity per evict cycle.
//
// Two complementary guards close it: holding mu across the Delete
// closes half the window, and setting evicted=true under mu closes
// the rest — goroutines that loaded the bucket *before* sweep
// removed it from the map see the flag on their mu acquisition and
// retry against the live entry instead of charging the orphan.
//
// The test is a -race stress test: race sweep against many chargers
// hammering the same bucket. The integrity assertion is on the total
// successful-charge count: with a fully-refilled idle bucket of
// capacity=N entering the race, the maximum tokens any sequence of
// charges should observe is N. The old buggy code could yield up to
// 2N when the race triggered the orphan path.
func TestBucketStore_SweepRaceDoesNotInflateBudget(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	clk := now
	store := newBucketStore(func() time.Time { return clk }, time.Hour)
	const capacity = 10
	cfg := &sqsQueueThrottle{SendCapacity: capacity, SendRefillPerSecond: 1}
	// Build the bucket via a single charge so it lands in the store,
	// then backdate it past the evict cutoff. The clock is then frozen
	// so refill cannot top up tokens during the race — every charge
	// either spends an existing token or fails, making the total-
	// success count a tight bound on the burst budget.
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	key := bucketKey{queue: "orders", action: bucketActionSend, incarnation: 1}
	v, ok := store.buckets.Load(key)
	require.True(t, ok)
	bucket, _ := v.(*tokenBucket)
	bucket.mu.Lock()
	bucket.lastRefill = now.Add(-2 * time.Hour)
	bucket.tokens = capacity
	bucket.mu.Unlock()
	clk = now.Add(2 * time.Hour)

	var wg sync.WaitGroup
	var successes atomic.Int64
	const chargers = 64
	const sweeps = 4
	wg.Add(chargers + sweeps)
	for range sweeps {
		go func() {
			defer wg.Done()
			store.sweep()
		}()
	}
	for range chargers {
		go func() {
			defer wg.Done()
			if store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed {
				successes.Add(1)
			}
		}()
	}
	wg.Wait()

	// Old code: a charger that loaded the pre-Delete bucket could take
	// a token, then later chargers would create a fresh full-capacity
	// bucket — total successes could climb to 2*capacity. With the
	// evicted-flag retry, every charger converges on a single live
	// bucket and total successes are bounded by capacity.
	require.LessOrEqualf(t, successes.Load(), int64(capacity),
		"sweep race must not let total successful charges exceed capacity (got %d, capacity %d)",
		successes.Load(), capacity)
}

// TestBucketStore_OrphanedBucketRetriesToLiveEntry exercises the
// evicted-flag retry path in chargeBucket directly. The race the
// stress test above tries to trigger probabilistically is forced
// here deterministically by interleaving the charge / sweep steps
// by hand.
func TestBucketStore_OrphanedBucketRetriesToLiveEntry(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	clk := now
	store := newBucketStore(func() time.Time { return clk }, time.Hour)
	cfg := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	key := bucketKey{queue: "orders", action: bucketActionSend, incarnation: 1}
	v, ok := store.buckets.Load(key)
	require.True(t, ok)
	original, _ := v.(*tokenBucket)
	// Backdate the bucket and advance the clock so sweep evicts it.
	original.mu.Lock()
	original.lastRefill = now.Add(-2 * time.Hour)
	original.mu.Unlock()
	clk = now.Add(2 * time.Hour)

	store.sweep()

	// Sweep must have evicted the bucket from the map and marked it.
	_, stillThere := store.buckets.Load(key)
	require.False(t, stillThere, "sweep must remove the idle bucket from the map")
	original.mu.Lock()
	require.True(t, original.evicted, "sweep must mark the dropped bucket evicted")
	original.mu.Unlock()

	// A charge against the live store reaches a fresh bucket via the
	// loadOrInit path; any goroutine still holding the orphan would
	// retry through chargeBucket's evicted check and converge here.
	out := store.charge(cfg, "orders", bucketActionSend, 1, 1)
	require.True(t, out.allowed)
	v2, ok := store.buckets.Load(key)
	require.True(t, ok)
	live, _ := v2.(*tokenBucket)
	require.NotSame(t, original, live, "post-eviction charge must allocate a fresh bucket")
}

// TestBucketStore_LoadOrInitReconciliationMarksOrphanEvictedUnderMu
// pins the lock-then-delete-then-flag ordering. The earlier
// loadOrInit reconciliation path used:
//
//	bucket.mu.Lock(); matches := ...; bucket.mu.Unlock()
//	if !matches { CompareAndDelete; bucket.mu.Lock(); evicted=true; Unlock }
//
// which left an unlocked window between CompareAndDelete success
// and the re-lock. A concurrent charger that already held the
// stale bucket pointer could acquire bucket.mu in that window,
// observe evicted=false, and spend tokens against the orphaned
// bucket. The fix holds bucket.mu across the matches check, the
// CompareAndDelete, and the evicted=true assignment — matching
// the lock-then-delete-then-flag ordering sweep / invalidateQueueBuckets
// already use. This deterministic test replicates the post-
// reconciliation orphan check by forcing a config mismatch and
// verifying the orphan bucket is evicted=true after the
// reconciler's call returns.
func TestBucketStore_LoadOrInitReconciliationMarksOrphanEvictedUnderMu(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	// Seed with a bucket built from cfgOld.
	cfgOld := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	require.True(t, store.charge(cfgOld, "orders", bucketActionSend, 1, 1).allowed)
	key := bucketKey{queue: "orders", action: bucketActionSend, incarnation: 1}
	v, ok := store.buckets.Load(key)
	require.True(t, ok)
	original, _ := v.(*tokenBucket)

	// Trigger reconciliation with a different config — loadOrInit
	// must spot the cap/refill mismatch, evict the original bucket,
	// and mark it evicted=true under the same mu acquisition.
	cfgNew := &sqsQueueThrottle{SendCapacity: 50, SendRefillPerSecond: 50}
	require.True(t, store.charge(cfgNew, "orders", bucketActionSend, 1, 1).allowed)

	// The map should now hold a fresh bucket (different pointer).
	v2, ok := store.buckets.Load(key)
	require.True(t, ok)
	live, _ := v2.(*tokenBucket)
	require.NotSame(t, original, live,
		"reconciliation must replace the stale bucket with a fresh one")

	// The original (orphan) bucket must be evicted=true. With the
	// pre-fix unlock-between-CompareAndDelete-and-flag ordering, a
	// concurrent charger could observe evicted=false in the gap and
	// spend a token before the flag flipped.
	original.mu.Lock()
	require.True(t, original.evicted,
		"reconciliation must set evicted=true on the orphan bucket "+
			"under the same mu it held for the matches check, so a "+
			"concurrent charger blocked on mu sees the flag on entry "+
			"and retries against the live bucket")
	original.mu.Unlock()
}

// TestBucketStore_InvalidateMarksOrphanEvicted pins the
// invalidateQueueBuckets contract: dropped buckets must flip evicted=true under mu
// so a sendMessage that loaded meta pre-invalidation and is racing
// against DeleteQueue / SetQueueAttributes / CreateQueue retries
// rather than charging the orphan.
func TestBucketStore_InvalidateMarksOrphanEvicted(t *testing.T) {
	t.Parallel()
	store := newBucketStoreDefault()
	cfg := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	key := bucketKey{queue: "orders", action: bucketActionSend, incarnation: 1}
	v, ok := store.buckets.Load(key)
	require.True(t, ok)
	original, _ := v.(*tokenBucket)

	store.beginQueueReset("orders", nil)
	store.invalidateQueueBuckets("orders")

	_, stillThere := store.buckets.Load(key)
	require.False(t, stillThere, "queue reset must remove the bucket from the map")
	original.mu.Lock()
	require.True(t, original.evicted, "queue reset must mark the dropped bucket evicted")
	original.mu.Unlock()
}

// TestBucketStore_InvalidateUnderConcurrencyIsRaceFree pins the
// invalidateQueueBuckets lock ordering. The earlier invalidateQueueBuckets used
// LoadAndDelete-then-lock, which let a concurrent charger that loaded
// the pointer pre-LoadAndDelete acquire bucket.mu first and observe
// evicted=false on a bucket that had already been removed from the
// map. The fix mirrors sweep's lock-then-CompareAndDelete-then-flag
// ordering, so any charger blocked on mu sees evicted=true the moment
// it unblocks and retries against the live entry.
//
// Bounding the *successful charge count* across an invalidate race is
// not meaningful: invalidate is supposed to reset the bucket, so the
// post-invalidate fresh bucket can absorb up to capacity additional
// tokens by design — that 2× window is structural, not a bug. What
// the fix guarantees instead is that the race is data-race-clean
// (-race detector finds nothing) and that any bucket the store
// removed is observably evicted=true under mu when the next charger
// acquires it. The deterministic
// TestBucketStore_InvalidateMarksOrphanEvicted pins that property
// directly; this stress test exists to surface any new -race finding
// the new lock ordering might introduce.
func TestBucketStore_InvalidateUnderConcurrencyIsRaceFree(t *testing.T) {
	t.Parallel()
	const capacity = 10
	cfg := &sqsQueueThrottle{SendCapacity: capacity, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)

	var wg sync.WaitGroup
	const chargers = 64
	const invalidates = 4
	wg.Add(chargers + invalidates)
	for range invalidates {
		go func() {
			defer wg.Done()
			store.beginQueueReset("orders", nil)
			store.invalidateQueueBuckets("orders")
		}()
	}
	for range chargers {
		go func() {
			defer wg.Done()
			store.charge(cfg, "orders", bucketActionSend, 1, 1)
		}()
	}
	wg.Wait()
}

// TestComputeRetryAfter_CapsAtMaximum pins the overflow guard:
// a tiny refillRate (e.g. 1e-9) plus a large requested
// count would otherwise compute a multi-day Retry-After and
// time.Duration arithmetic could overflow. Capped at
// throttleRetryAfterCap so the client always sees a sane value.
func TestComputeRetryAfter_CapsAtMaximum(t *testing.T) {
	t.Parallel()
	got := computeRetryAfter(1, 0, 1e-9)
	require.Equal(t, throttleRetryAfterCap, got,
		"computeRetryAfter must cap at throttleRetryAfterCap regardless of input")
}

// TestBucketStore_IncarnationKeyedDoesNotReuseAcrossIncarnations
// pins the incarnation-keyed contract: bucketKey includes incarnation
// so a DeleteQueue+CreateQueue cycle (or a leadership move to a node holding
// a stale per-process cache) lands the new incarnation under a different
// map entry and starts from a fresh full bucket. Without incarnation in
// the key, the recreated queue would inherit the drained token state
// from the previous incarnation.
//
// charge signature is (cfg, queue, action, incarnation, count).
func TestBucketStore_IncarnationKeyedDoesNotReuseAcrossIncarnations(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	cfg := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	// Drain incarnation 1 entirely (5 successful charges of 1 token).
	for range 5 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
		"sanity: incarnation=1 bucket drained")
	// Incarnation 2 (recreate) must start from a fresh full bucket
	// regardless of what incarnation=1 left in cache. Stale-key code
	// would keep rejecting on the same drained bucket.
	for range 5 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 2, 1).allowed,
			"incarnation=2 charge must succeed against a fresh bucket; "+
				"shared-key bug would reuse incarnation=1's drained state")
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 2, 1).allowed,
		"incarnation=2 bucket must enforce its own capacity once drained")
	// incarnation=1's bucket should still be drained — the two
	// incarnations must not cross-pollinate.
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed,
		"incarnation=1 must remain drained; incarnation=2 charges must not refill incarnation=1")
}

// TestBucketStore_InvalidateQueueClearsAllIncarnations pins that
// invalidateQueueBuckets ranges by queue prefix and removes every cached
// incarnation, not just one. Required because the leader's view of
// "current incarnation" can drift from a follower's during a
// failover-mid-CreateQueue, and an invalidate that only hit one
// incarnation would leave the other side stale.
func TestBucketStore_InvalidateQueueClearsAllIncarnations(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	cfg := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	// Populate orders@incarnation=1, orders@incarnation=2, events@incarnation=1.
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	require.True(t, store.charge(cfg, "orders", bucketActionSend, 2, 1).allowed)
	require.True(t, store.charge(cfg, "events", bucketActionSend, 1, 1).allowed)
	require.Equal(t, 3, countBuckets(store))

	store.beginQueueReset("orders", nil)
	store.invalidateQueueBuckets("orders")

	// Both orders incarnations gone, events untouched.
	require.Equal(t, 1, countBuckets(store),
		"queue reset must drop every incarnation belonging to the queue")
	_, hasOrdersInc1 := store.buckets.Load(bucketKey{queue: "orders", action: bucketActionSend, incarnation: 1})
	_, hasOrdersInc2 := store.buckets.Load(bucketKey{queue: "orders", action: bucketActionSend, incarnation: 2})
	_, hasEvents := store.buckets.Load(bucketKey{queue: "events", action: bucketActionSend, incarnation: 1})
	require.False(t, hasOrdersInc1)
	require.False(t, hasOrdersInc2)
	require.True(t, hasEvents, "unrelated queue must not be evicted")
}

func TestBucketStore_SweepEvictsIdleQueueEpochs(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Minute)

	store.beginQueueReset("orders", nil)
	store.invalidateQueueBuckets("orders")
	require.Equal(t, uint64(1), store.queueEpoch("orders"))
	require.Equal(t, 1, countQueueEpochs(store))

	now = now.Add(2 * time.Minute)
	store.sweep()

	require.Equal(t, uint64(0), store.queueEpoch("orders"))
	require.Equal(t, 0, countQueueEpochs(store), "idle epoch cells must not grow without bound under queue churn")
}

// TestBucketStore_PurgeQueueDoesNotResetBucket pins the
// PurgeQueue-bypass guard: PurgeQueue bumps sqsQueueMeta.Generation
// but preserves Incarnation, and the throttle bucket keys by Incarnation.
// Earlier code keyed by Generation, which let a caller bypass the
// rate limit by repeatedly purging — every purge re-keyed the bucket
// and the next charge minted a fresh full-capacity replacement. The
// 60s AWS-spec PurgeQueue rate-limit bounded the bypass but it was
// real. This test simulates the purge by keeping the same
// incarnation across two charges with different generation values
// (which the throttle layer doesn't see, but would be the upstream
// signal — the API contract is "incarnation only changes on
// CreateQueue").
func TestBucketStore_PurgeQueueDoesNotResetBucket(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	cfg := &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1}
	const incarnation uint64 = 1
	for range 5 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, incarnation, 1).allowed)
	}
	// Bucket fully drained.
	require.False(t, store.charge(cfg, "orders", bucketActionSend, incarnation, 1).allowed)
	// "Purge" — in the real wire path, sqsQueueMeta.Generation bumps
	// here but sqsQueueMeta.Incarnation does not. The throttle layer
	// only sees incarnation, so the very next charge must still find
	// the same drained bucket — not a fresh one.
	require.False(t, store.charge(cfg, "orders", bucketActionSend, incarnation, 1).allowed,
		"PurgeQueue (which preserves Incarnation) must not reset the throttle bucket; "+
			"a Generation-keyed bucket would be re-keyed and let a caller "+
			"bypass the rate limit by repeatedly purging")
}

func countBuckets(b *bucketStore) int {
	n := 0
	b.buckets.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

func countQueueEpochs(b *bucketStore) int {
	n := 0
	b.queueEpochs.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

func TestBucketStore_InvalidateQueueDropsAllActions(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{
		SendCapacity: 10, SendRefillPerSecond: 1,
		RecvCapacity: 10, RecvRefillPerSecond: 1,
	}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	// Drain both buckets.
	for range 10 {
		store.charge(cfg, "orders", bucketActionSend, 1, 1)
		store.charge(cfg, "orders", bucketActionReceive, 1, 1)
	}
	require.False(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
	require.False(t, store.charge(cfg, "orders", bucketActionReceive, 1, 1).allowed)
	// Invalidate.
	store.beginQueueReset("orders", nil)
	store.invalidateQueueBuckets("orders")
	// Both buckets must now be at full capacity again.
	for range 10 {
		require.True(t, store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed)
		require.True(t, store.charge(cfg, "orders", bucketActionReceive, 1, 1).allowed)
	}
}

// TestBucketStore_ConcurrentChargesPreserveCount pins the concurrency
// contract under -race: 100 goroutines race for tokens against a
// capacity-50 bucket. Exactly 50 must succeed; the other 50 must be
// rejected. Anything else (101 successes, partial-credit consumption
// during reject) means the per-bucket mutex is broken.
func TestBucketStore_ConcurrentChargesPreserveCount(t *testing.T) {
	t.Parallel()
	cfg := &sqsQueueThrottle{SendCapacity: 50, SendRefillPerSecond: 1}
	now := time.Date(2026, 4, 27, 10, 0, 0, 0, time.UTC)
	store := newBucketStore(func() time.Time { return now }, time.Hour)
	var (
		wg        sync.WaitGroup
		successes int64
		mu        sync.Mutex
	)
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if store.charge(cfg, "orders", bucketActionSend, 1, 1).allowed {
				mu.Lock()
				successes++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 50, successes,
		"exactly capacity successes; broken mutex would let some race past or double-charge")
}

// --- Validator tests ---

// TestValidateThrottleConfig_NilOrEmpty is the no-op: a meta with no
// Throttle, or with the zero-valued struct, validates clean and gets
// canonicalised so downstream code only has to handle the nil case.
func TestValidateThrottleConfig_NilOrEmpty(t *testing.T) {
	t.Parallel()
	m := &sqsQueueMeta{}
	require.NoError(t, validateThrottleConfig(m))
	require.Nil(t, m.Throttle)
	m.Throttle = &sqsQueueThrottle{}
	require.NoError(t, validateThrottleConfig(m))
	require.Nil(t, m.Throttle, "all-zero post-validate must canonicalise to nil")
}

// TestValidateThrottleConfig_BothZeroOrBothPositive pins the §3.2
// pair-wise rule: an action's capacity and refill must agree on
// whether the action is enabled.
func TestValidateThrottleConfig_BothZeroOrBothPositive(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		cfg     sqsQueueThrottle
		wantErr bool
	}{
		{"send capacity without refill", sqsQueueThrottle{SendCapacity: 10}, true},
		{"send refill without capacity", sqsQueueThrottle{SendRefillPerSecond: 1}, true},
		{"recv capacity without refill", sqsQueueThrottle{RecvCapacity: 10}, true},
		{"recv refill without capacity", sqsQueueThrottle{RecvRefillPerSecond: 1}, true},
		{"both positive ok", sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.cfg
			err := validateThrottleConfig(&sqsQueueMeta{Throttle: &cfg})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateThrottleConfig_CapacityGEMaxBatchCharge pins the §3.2
// floor for batch-covered actions: SendMessageBatch and
// DeleteMessageBatch each charge up to 10 tokens, so a capacity below
// 10 makes every full batch permanently unserviceable.
func TestValidateThrottleConfig_CapacityGEMaxBatchCharge(t *testing.T) {
	t.Parallel()
	err := validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{SendCapacity: 5, SendRefillPerSecond: 1},
	})
	require.Error(t, err)
	err = validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{RecvCapacity: 9, RecvRefillPerSecond: 1},
	})
	require.Error(t, err)
	err = validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 1},
	})
	require.NoError(t, err)
}

// TestValidateThrottleConfig_DefaultBucketBatchFloor pins the
// Default* batch floor: Default* gets the same batch-capacity ≥ 10
// floor as Send/Recv because resolveActionConfig
// falls Send/Recv traffic through to Default when the dedicated
// pair is unset. Without the floor a Default-only config of
// {capacity=5, refill=1} would accept SendMessageBatch entries=10
// requests at the validator and reject them forever at the bucket.
func TestValidateThrottleConfig_DefaultBucketBatchFloor(t *testing.T) {
	t.Parallel()
	// Capacity 1 (below the batch floor) must reject.
	err := validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{DefaultCapacity: 1, DefaultRefillPerSecond: 1},
	})
	require.Error(t, err)
	// Capacity below batch floor at 5 must also reject.
	err = validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{DefaultCapacity: 5, DefaultRefillPerSecond: 1},
	})
	require.Error(t, err)
	// Capacity exactly at the batch floor is accepted.
	err = validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{DefaultCapacity: 10, DefaultRefillPerSecond: 1},
	})
	require.NoError(t, err)
}

// TestValidateThrottleConfig_CapacityGERefill pins the §3.2 burst
// rule: capacity below refill makes the bucket unable to accumulate
// any burst headroom — the capacity floor is the refill rate.
func TestValidateThrottleConfig_CapacityGERefill(t *testing.T) {
	t.Parallel()
	err := validateThrottleConfig(&sqsQueueMeta{
		Throttle: &sqsQueueThrottle{SendCapacity: 10, SendRefillPerSecond: 50},
	})
	require.Error(t, err)
}

// TestParseThrottleFloat_RejectsBadInputs covers the per-field
// parser: NaN, infinity, negative values, malformed strings, and the
// hard ceiling all reject with InvalidAttributeValue.
func TestParseThrottleFloat_RejectsBadInputs(t *testing.T) {
	t.Parallel()
	bad := []string{
		"",
		"not a number",
		"NaN",
		"Inf",
		"-1",
		"-0.5",
		"1e100",     // > hard ceiling
		"100000.01", // > hard ceiling by epsilon
	}
	for _, in := range bad {
		t.Run(in, func(t *testing.T) {
			t.Parallel()
			_, err := parseThrottleFloat(in)
			require.Error(t, err, "input %q must be rejected", in)
		})
	}
	// Boundary: hard ceiling exactly is accepted.
	v, err := parseThrottleFloat("100000")
	require.NoError(t, err)
	require.Equal(t, 100000.0, v)
}

// TestComputeRetryAfter_FloorsAtOneSecond pins the §3.4 minimum-1
// floor: HTTP/1.1 §10.2.3 specifies integer-second granularity, so
// even a sub-second wait is rounded up to 1.
func TestComputeRetryAfter_FloorsAtOneSecond(t *testing.T) {
	t.Parallel()
	// needed=0.5, refill=10 → ceil(0.05) = 1
	require.Equal(t, time.Second, computeRetryAfter(1, 0.5, 10))
	// needed=1, refill=100 → ceil(0.01) = 1
	require.Equal(t, time.Second, computeRetryAfter(1, 0, 100))
}
