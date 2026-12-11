package kv

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

// fakeLeaseEngine implements raftengine.Engine + raftengine.LeaseProvider
// with controllable applied index, lease duration, and LinearizableRead
// behaviour, plus call counters for assertions.
type fakeLeaseEngine struct {
	applied                  uint64
	leaseDur                 time.Duration
	linearizableErr          error
	linearizableCalls        atomic.Int32
	proposeErr               error // when set, Propose returns it (warm-up failure tests)
	proposeCalls             atomic.Int32
	proposeHook              func() // invoked inside Propose before returning (race injection)
	proposeCtxHook           func(context.Context)
	proposeApply             func([]byte) // invoked after a successful propose (FSM apply simulation)
	state                    atomic.Value // stores raftengine.State; default Leader
	lastQuorumAckMonoNs      atomic.Int64 // 0 = no ack yet. Updated by setQuorumAck().
	leaderLossCallbacksMu    sync.Mutex
	leaderLossCallbacks      []fakeLeaseEngineCb
	registerLeaderLossCalled atomic.Int32
}

// fakeLeaseEngineCb pairs a callback with a unique sentinel pointer so
// deregister can target THIS specific registration even when callbacks
// are removed out of order, matching the production etcd engine.
type fakeLeaseEngineCb struct {
	id *struct{}
	fn func()
}

func (e *fakeLeaseEngine) State() raftengine.State {
	if v := e.state.Load(); v != nil {
		return v.(raftengine.State) //nolint:forcetypeassert
	}
	return raftengine.StateLeader
}
func (e *fakeLeaseEngine) Leader() raftengine.LeaderInfo {
	return raftengine.LeaderInfo{ID: "n1", Address: "127.0.0.1:0"}
}
func (e *fakeLeaseEngine) VerifyLeader(context.Context) error { return nil }
func (e *fakeLeaseEngine) LinearizableRead(context.Context) (uint64, error) {
	e.linearizableCalls.Add(1)
	if e.linearizableErr != nil {
		return 0, e.linearizableErr
	}
	return e.applied, nil
}
func (e *fakeLeaseEngine) Status() raftengine.Status {
	return raftengine.Status{State: raftengine.StateLeader, AppliedIndex: e.applied}
}
func (e *fakeLeaseEngine) Configuration(context.Context) (raftengine.Configuration, error) {
	return raftengine.Configuration{}, nil
}
func (e *fakeLeaseEngine) SnapshotEvery() uint64 { return 10_000 }
func (e *fakeLeaseEngine) Propose(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	e.proposeCalls.Add(1)
	if e.proposeCtxHook != nil {
		e.proposeCtxHook(ctx)
	}
	if e.proposeHook != nil {
		e.proposeHook()
	}
	if e.proposeErr != nil {
		return nil, e.proposeErr
	}
	if e.proposeApply != nil {
		e.proposeApply(data)
	}
	return &raftengine.ProposalResult{}, nil
}
func (e *fakeLeaseEngine) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return e.Propose(ctx, data)
}
func (e *fakeLeaseEngine) Close() error                 { return nil }
func (e *fakeLeaseEngine) LeaseDuration() time.Duration { return e.leaseDur }
func (e *fakeLeaseEngine) AppliedIndex() uint64         { return e.applied }
func (e *fakeLeaseEngine) LastQuorumAck() monoclock.Instant {
	// Honor the raftengine.LeaseProvider contract that non-leaders
	// return the zero Instant, mirroring the production etcd engine.
	// A test that sets a fresh ack and a non-leader state MUST still
	// see the slow path taken; a divergent fake would hide regressions
	// where production code stops gating on engine.State() before
	// consulting LastQuorumAck.
	if e.State() != raftengine.StateLeader {
		return monoclock.Zero
	}
	ns := e.lastQuorumAckMonoNs.Load()
	if ns == 0 {
		return monoclock.Zero
	}
	return monoclock.FromNanos(ns)
}
func (e *fakeLeaseEngine) RegisterLeaderLossCallback(fn func()) func() {
	e.registerLeaderLossCalled.Add(1)
	// Unique sentinel per registration so deregister can target THIS
	// entry even after earlier entries were removed. Mirrors the
	// production etcd engine semantics; a naive index-based remover
	// would drop the wrong callback under out-of-order deregister.
	slot := &struct{}{}
	e.leaderLossCallbacksMu.Lock()
	e.leaderLossCallbacks = append(e.leaderLossCallbacks, fakeLeaseEngineCb{id: slot, fn: fn})
	e.leaderLossCallbacksMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			e.leaderLossCallbacksMu.Lock()
			defer e.leaderLossCallbacksMu.Unlock()
			for i, c := range e.leaderLossCallbacks {
				if c.id != slot {
					continue
				}
				// Zero the tail before truncating so the removed
				// callback's captured *Coordinate can be GC'd.
				// Mirrors the production etcd engine.
				last := len(e.leaderLossCallbacks) - 1
				copy(e.leaderLossCallbacks[i:], e.leaderLossCallbacks[i+1:])
				e.leaderLossCallbacks[last] = fakeLeaseEngineCb{}
				e.leaderLossCallbacks = e.leaderLossCallbacks[:last]
				return
			}
		})
	}
}

func (e *fakeLeaseEngine) fireLeaderLoss() {
	e.leaderLossCallbacksMu.Lock()
	cbs := make([]func(), len(e.leaderLossCallbacks))
	for i, c := range e.leaderLossCallbacks {
		cbs[i] = c.fn
	}
	e.leaderLossCallbacksMu.Unlock()
	for _, cb := range cbs {
		cb()
	}
}

// nonLeaseEngine implements only raftengine.Engine, not LeaseProvider.
// Used to verify the type-assertion fallback.
type nonLeaseEngine struct {
	linearizableCalls atomic.Int32
	linearizableErr   error
}

func (e *nonLeaseEngine) State() raftengine.State { return raftengine.StateLeader }
func (e *nonLeaseEngine) Leader() raftengine.LeaderInfo {
	return raftengine.LeaderInfo{ID: "n1", Address: "127.0.0.1:0"}
}
func (e *nonLeaseEngine) VerifyLeader(context.Context) error { return nil }
func (e *nonLeaseEngine) LinearizableRead(context.Context) (uint64, error) {
	e.linearizableCalls.Add(1)
	if e.linearizableErr != nil {
		return 0, e.linearizableErr
	}
	return 42, nil
}
func (e *nonLeaseEngine) Status() raftengine.Status {
	return raftengine.Status{State: raftengine.StateLeader, AppliedIndex: 42}
}
func (e *nonLeaseEngine) Configuration(context.Context) (raftengine.Configuration, error) {
	return raftengine.Configuration{}, nil
}
func (e *nonLeaseEngine) SnapshotEvery() uint64 { return 10_000 }
func (e *nonLeaseEngine) Propose(context.Context, []byte) (*raftengine.ProposalResult, error) {
	return &raftengine.ProposalResult{}, nil
}
func (e *nonLeaseEngine) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return e.Propose(ctx, data)
}
func (e *nonLeaseEngine) Close() error { return nil }

// setQuorumAck is a test helper that drives the engine-driven lease
// anchor on the fake engine so tests can exercise the new PRIMARY
// fast path (LastQuorumAck + State==Leader) independently of the
// caller-side lease state.
func (e *fakeLeaseEngine) setQuorumAck(i monoclock.Instant) {
	if i.IsZero() {
		e.lastQuorumAckMonoNs.Store(0)
		return
	}
	e.lastQuorumAckMonoNs.Store(i.Nanos())
}

func applyHLCLeaseEntryToClock(t testing.TB, clock *HLC) func([]byte) {
	t.Helper()
	return func(data []byte) {
		if len(data) != hlcLeaseEntryLen || data[0] != raftEncodeHLCLease {
			return
		}
		rawCeilingMs := binary.BigEndian.Uint64(data[1:])
		if rawCeilingMs > uint64(math.MaxInt64) {
			t.Error("invalid HLC lease ceiling")
			return
		}
		clock.SetPhysicalCeiling(int64(rawCeilingMs))
	}
}

// --- Coordinate.LeaseRead -----------------------------------------------

// A delayed receipt, successful read or write cannot satisfy a later read.
func TestCoordinate_LeaseRead_CachedLeaseRequiresReadIndex(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 100, leaseDur: time.Hour}
	c := NewCoordinatorWithEngine(nil, eng)
	eng.setQuorumAck(monoclock.Now())
	idx, err := c.LeaseRead(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(100), idx)
	require.Equal(t, int32(1), eng.linearizableCalls.Load())
	eng.linearizableErr = raftengine.ErrNotLeader
	_, err = c.LeaseReadForKey(context.Background(), []byte("key"))
	require.ErrorIs(t, err, raftengine.ErrNotLeader)
	require.Equal(t, int32(2), eng.linearizableCalls.Load())
}

func TestCoordinate_LeaseRead_FallbackWhenEngineLacksLeaseProvider(t *testing.T) {
	t.Parallel()
	eng := &nonLeaseEngine{}
	c := NewCoordinatorWithEngine(nil, eng)

	idx, err := c.LeaseRead(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(42), idx)
	require.Equal(t, int32(1), eng.linearizableCalls.Load())

	// Without LeaseProvider the lease never becomes valid; every call
	// goes through LinearizableRead.
	_, err = c.LeaseRead(context.Background())
	require.NoError(t, err)
	require.Equal(t, int32(2), eng.linearizableCalls.Load())
}

// --- Leader-loss invalidation hook --------------------------------------

func TestCoordinate_CloseDeregistersLeaderLossCallback(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 1, leaseDur: time.Hour}
	c := NewCoordinatorWithEngine(nil, eng)
	require.Equal(t, int32(1), eng.registerLeaderLossCalled.Load())

	require.NoError(t, c.Close())

	require.Empty(t, eng.leaderLossCallbacks)
	require.NoError(t, c.Close())
}

// countingLeaseObserver records hits and misses for assertion purposes.
type countingLeaseObserver struct {
	hits   atomic.Int32
	misses atomic.Int32
}

func (o *countingLeaseObserver) ObserveLeaseRead(hit bool) {
	if hit {
		o.hits.Add(1)
		return
	}
	o.misses.Add(1)
}

func TestCoordinate_LeaseRead_ObserverCountsReadIndex(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 77, leaseDur: time.Hour}
	obs := &countingLeaseObserver{}
	c := NewCoordinatorWithEngine(nil, eng, WithLeaseReadObserver(obs))

	// First call: lease not yet extended → slow path, MISS.
	_, err := c.LeaseRead(context.Background())
	require.NoError(t, err)
	require.Equal(t, int32(0), obs.hits.Load())
	require.Equal(t, int32(1), obs.misses.Load())

	// Every later call also needs its own confirmation.
	for i := 0; i < 5; i++ {
		_, err := c.LeaseRead(context.Background())
		require.NoError(t, err)
	}
	require.Equal(t, int32(0), obs.hits.Load())
	require.Equal(t, int32(6), obs.misses.Load())
}

// --- leaseReadEngineCtx -------------------------------------------------

// TestLeaseReadEngineCtx_FastPath_SkipsLinearizableRead covers the
// core invariant for ShardStore.GetAt: a fresh LastQuorumAck with
// Leader state must return AppliedIndex directly, without calling
// engine.LinearizableRead. This is the fix for the post-#573
// read-index dispatcher saturation (each in-script redis.call was
// going through LinearizableRead every time).
func TestLeaseReadEngineCtx_FastPath_SkipsLinearizableRead(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 42, leaseDur: time.Hour}
	eng.setQuorumAck(monoclock.Now())

	idx, err := leaseReadEngineCtx(context.Background(), eng)
	require.NoError(t, err)
	require.Equal(t, uint64(42), idx)
	require.Equal(t, int32(0), eng.linearizableCalls.Load(),
		"fresh engine-driven lease must skip the LinearizableRead round-trip")
}

// TestLeaseReadEngineCtx_StaleAck_FallsThroughToLinearizable makes
// sure the fast path isn't taken when the engine's last quorum ack
// has aged past LeaseDuration.
func TestLeaseReadEngineCtx_StaleAck_FallsThroughToLinearizable(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 7, leaseDur: 50 * time.Millisecond}
	eng.setQuorumAck(monoclock.Now().Add(-time.Hour))

	idx, err := leaseReadEngineCtx(context.Background(), eng)
	require.NoError(t, err)
	require.Equal(t, uint64(7), idx)
	require.Equal(t, int32(1), eng.linearizableCalls.Load(),
		"stale ack must take the slow path exactly once")
}

// TestLeaseReadEngineCtx_NotLeader_FallsThrough verifies that a
// fresh ack alone is not sufficient — the engine must currently be
// Leader. Mirrors engineLeaseAckValid's state guard.
func TestLeaseReadEngineCtx_NotLeader_FallsThrough(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 99, leaseDur: time.Hour}
	eng.setQuorumAck(monoclock.Now())
	eng.state.Store(raftengine.StateFollower)
	// On a non-leader the fake honours the LeaseProvider contract and
	// returns zero ack, so the engineLeaseAckValid state guard also
	// fires — both layers must fail closed.
	eng.linearizableErr = errors.New("not leader")

	_, err := leaseReadEngineCtx(context.Background(), eng)
	require.Error(t, err)
	require.Equal(t, int32(1), eng.linearizableCalls.Load(),
		"non-leader must take the slow path; leader-only fast path must NOT serve")
}

// TestLeaseReadEngineCtx_NoLeaseProvider_FallsThrough covers engines
// that do not implement LeaseProvider. The helper must still work by
// routing every call through LinearizableRead.
func TestLeaseReadEngineCtx_NoLeaseProvider_FallsThrough(t *testing.T) {
	t.Parallel()
	eng := &nonLeaseEngine{}

	idx, err := leaseReadEngineCtx(context.Background(), eng)
	require.NoError(t, err)
	require.Equal(t, uint64(42), idx)
}

// TestLeaseReadEngineCtx_NilEngine returns ErrLeaderNotFound without
// panicking. Protects against a regression where the nil guard is
// removed.
func TestLeaseReadEngineCtx_NilEngine(t *testing.T) {
	t.Parallel()
	_, err := leaseReadEngineCtx(context.Background(), nil)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrLeaderNotFound)
}

// TestEngineLeaseAckValid_ZeroNowFailsClosed pins the clock-failure
// fail-closed behaviour on the engine-ack path: when monoclock.Now()
// returns the zero Instant (clock_gettime denied under seccomp or
// similar), the fast path must NOT certify the lease even against a
// fresh ack. Without the now.IsZero guard, a persistent clock
// failure would let ack.After(zero) still hold only accidentally
// (depends on ack.Nanos > 0); an explicit zero-check keeps the
// invariant independent of ack-value internals.
func TestEngineLeaseAckValid_ZeroNowFailsClosed(t *testing.T) {
	t.Parallel()
	ack := monoclock.Now() // fresh ack
	require.False(t,
		engineLeaseAckValid(raftengine.StateLeader, ack, monoclock.Zero, time.Hour),
		"zero now must force the slow path")
}
