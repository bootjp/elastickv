package kv

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestCoordinate_ProposeHLCLease_RequiresFreshReadIndex(t *testing.T) {
	t.Parallel()
	for _, proposeErr := range []error{nil, raftengine.ErrNotLeader} {
		eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour, proposeErr: proposeErr}
		c := NewCoordinatorWithEngine(nil, eng)
		require.ErrorIs(t, c.ProposeHLCLease(t.Context(), time.Now().UnixMilli()+hlcPhysicalWindowMs), proposeErr)
		require.Equal(t, int32(1), eng.proposeCalls.Load())
		idx, err := c.LeaseRead(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, 11, idx)
		require.EqualValues(t, 1, eng.linearizableCalls.Load())
	}
}

func TestCoordinate_RunHLCLeaseRenewal_BlockerSuppressesProposals(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour}
	c := NewCoordinatorWithEngine(nil, eng)
	var blocked atomic.Bool
	blocked.Store(true)
	c.SetHLCLeaseRenewalBlocker(blocked.Load)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.RunHLCLeaseRenewal(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	time.Sleep(hlcRenewalInterval + 100*time.Millisecond)
	require.Equal(t, int32(0), eng.proposeCalls.Load(),
		"blocked HLC renewal must not propose while startup rotation is active")

	blocked.Store(false)
	require.Eventually(t, func() bool {
		return eng.proposeCalls.Load() > 0
	}, 2*time.Second, 10*time.Millisecond,
		"HLC renewal should resume after startup rotation blocker clears")
}

func TestCoordinate_RenewHLCLeaseAsync_OverlapsSlowProposal(t *testing.T) {
	t.Parallel()
	eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	eng.proposeHook = func() {
		entered <- struct{}{}
		<-release
	}
	c := NewCoordinatorWithEngine(nil, eng)

	first := c.renewHLCLeaseAsync(context.Background())
	<-entered
	second := c.renewHLCLeaseAsync(context.Background())
	<-entered

	require.Equal(t, int32(2), eng.proposeCalls.Load(),
		"a slow renewal proposal must not monopolize newer ceiling proposals")
	close(release)
	testutil.Closed(t, first, time.Second, "first renewal")
	testutil.Closed(t, second, time.Second, "second renewal")
}

// TestShardedCoordinator_RenewHLCLease_WarmsGroupLease proves the
// sharded renewal path warms the target group's lease on a successful
// propose, so LeaseReadForKey on a key owned by that group serves from the
// fast path without a per-shard LinearizableRead.
func TestShardedCoordinator_RenewHLCLease_WarmsGroupLease(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	g1 := coord.groups[1]
	require.False(t, g1.lease.valid(monoclock.Now()))

	coord.renewHLCLease(context.Background(), 1, g1)
	require.Equal(t, int32(1), eng1.proposeCalls.Load())
	require.True(t, g1.lease.valid(monoclock.Now()),
		"a successful renewal propose must warm the target group's lease")

	// LeaseReadForKey on a default-group key ("apple" -> group 1) now
	// hits the warmed lease.
	idx, err := coord.LeaseReadForKey(context.Background(), []byte("apple"))
	require.NoError(t, err)
	require.Equal(t, uint64(100), idx)
	require.Equal(t, int32(0), eng1.linearizableCalls.Load(),
		"warmed default-group lease must serve the read without LinearizableRead")
}

// TestShardedCoordinator_RenewHLCLease_FailedProposeDoesNotWarmLease is
// the sharded counterpart of the single-shard safety case: a failed
// propose must leave the target group's lease cold.
func TestShardedCoordinator_RenewHLCLease_FailedProposeDoesNotWarmLease(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	eng1.proposeErr = errors.New("propose rejected: no quorum")
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	g1 := coord.groups[1]

	coord.renewHLCLease(context.Background(), 1, g1)
	require.Equal(t, int32(1), eng1.proposeCalls.Load())
	require.False(t, g1.lease.valid(monoclock.Now()),
		"a failed renewal propose must NOT warm the target group's lease")

	// LeaseReadForKey on a default-group key must still take the slow path.
	_, err := coord.LeaseReadForKey(context.Background(), []byte("apple"))
	require.NoError(t, err)
	require.Equal(t, int32(1), eng1.linearizableCalls.Load(),
		"cold default-group lease after a failed renewal must fall through to LinearizableRead")
}

// TestShardedCoordinator_RenewHLCLease_LeadershipLossErrorInvalidatesLease
// is the sharded counterpart of the sequential leadership-loss case: if
// the target group's Propose returns a leadership-loss error, the
// already-warm group lease must be eagerly invalidated, matching
// leaseRefreshingTxn's leadership-loss branch on that same group.
func TestShardedCoordinator_RenewHLCLease_LeadershipLossErrorInvalidatesLease(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	g1 := coord.groups[1]

	coord.renewHLCLease(context.Background(), 1, g1)
	require.True(t, g1.lease.valid(monoclock.Now()), "precondition: target group lease must be warm")

	eng1.proposeErr = raftengine.ErrNotLeader
	coord.renewHLCLease(context.Background(), 1, g1)
	require.False(t, g1.lease.valid(monoclock.Now()),
		"a leadership-loss propose error must EAGERLY invalidate the target group's warm lease")
}

// TestShardedCoordinator_RenewHLCLease_NonLeadershipErrorKeepsLease
// proves the sharded invalidation is narrow: a non-leadership propose
// failure must NOT tear down the already-warm target group lease.
func TestShardedCoordinator_RenewHLCLease_NonLeadershipErrorKeepsLease(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	g1 := coord.groups[1]

	coord.renewHLCLease(context.Background(), 1, g1)
	require.True(t, g1.lease.valid(monoclock.Now()), "precondition: target group lease must be warm")

	eng1.proposeErr = errors.New("propose rejected: no quorum")
	coord.renewHLCLease(context.Background(), 1, g1)
	require.True(t, g1.lease.valid(monoclock.Now()),
		"a non-leadership propose error must NOT invalidate the target group's warm lease")
}

// TestShardedCoordinator_RenewHLCLease_LeaderLossDuringProposeDoesNotWarm
// pins the generation guard for the sharded path.
func TestShardedCoordinator_RenewHLCLease_LeaderLossDuringProposeDoesNotWarm(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	g1 := coord.groups[1]
	eng1.proposeHook = func() { eng1.fireLeaderLoss() }

	coord.renewHLCLease(context.Background(), 1, g1)
	require.False(t, g1.lease.valid(monoclock.Now()),
		"a leader-loss racing the propose must prevent the target group's lease warm-up")
}

func TestShardedCoordinator_RenewHLCLeases_ProposesToEveryLedGroup(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	coord := mustShardedLeaseCoord(t, eng1, eng2)

	done := coord.renewHLCLeases(context.Background())
	requireRenewalDone(t, done)

	require.Equal(t, int32(1), eng1.proposeCalls.Load())
	require.Equal(t, int32(1), eng2.proposeCalls.Load())
	require.True(t, coord.groups[1].lease.valid(monoclock.Now()))
	require.True(t, coord.groups[2].lease.valid(monoclock.Now()))

	idx, err := coord.LeaseReadForKey(context.Background(), []byte("zebra"))
	require.NoError(t, err)
	require.Equal(t, uint64(200), idx)
	require.Equal(t, int32(0), eng2.linearizableCalls.Load(),
		"the non-default group lease must be warmed by all-group renewal")
}

func TestShardedCoordinator_RenewHLCLeases_PhaseDOnlyRenewsTimestampGroup(t *testing.T) {
	t.Parallel()
	eng0 := newShardedLeaseEngine(50)
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	distEngine := distribution.NewEngine()
	distEngine.UpdateRoute([]byte("a"), []byte("m"), 1)
	distEngine.UpdateRoute([]byte("m"), nil, 2)
	phaseD := NewTSOStateMachine(NewHLC())
	require.Nil(t, phaseD.Apply(marshalTSOCutover()))
	require.Nil(t, phaseD.Apply(marshalTSOPhaseD(0)))
	coord := NewShardedCoordinator(distEngine, map[uint64]*ShardGroup{
		0: {Engine: eng0},
		1: {Engine: eng1},
		2: {Engine: eng2},
	}, 1, NewHLC(), nil).
		WithTimestampGroup(0).
		WithTSOCutoverState(phaseD)

	done := coord.renewHLCLeases(context.Background())
	requireRenewalDone(t, done)

	require.Equal(t, int32(1), eng0.proposeCalls.Load())
	require.Equal(t, int32(0), eng1.proposeCalls.Load())
	require.Equal(t, int32(0), eng2.proposeCalls.Load())
}

func TestShardedCoordinator_RecoverHLCLease_ProposesToEveryLedGroup(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	eng1.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	eng2.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	coord.clock = clock

	require.NoError(t, coord.RecoverHLCLease(context.Background()))
	require.Equal(t, int32(1), eng1.proposeCalls.Load())
	require.Equal(t, int32(1), eng2.proposeCalls.Load())

	got, err := clock.NextFenced()
	require.NoError(t, err)
	require.NotZero(t, got)
}

func TestShardedCoordinator_RecoverHLCLease_LogicalCeilingExhausted(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	ceiling := time.Now().Add(time.Minute).UnixMilli()
	clock.SetPhysicalCeiling(ceiling)
	clock.Observe((uint64(ceiling) << hlcLogicalBits) | hlcLogicalMask)
	eng := newShardedLeaseEngine(100)
	eng.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	follower := newShardedLeaseEngine(200)
	follower.state.Store(raftengine.StateFollower)
	coord := mustShardedLeaseCoord(t, eng, follower)
	coord.clock = clock

	_, err := coord.nextTxnTSAfter(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, int32(1), eng.proposeCalls.Load())
	_, err = clock.NextFenced()
	require.NoError(t, err)
	require.Greater(t, clock.PhysicalCeiling(), ceiling)
}

func TestCoordinate_RecoverHLCLease_LogicalCeilingExhausted(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	ceiling := time.Now().Add(time.Minute).UnixMilli()
	clock.SetPhysicalCeiling(ceiling)
	clock.Observe((uint64(ceiling) << hlcLogicalBits) | hlcLogicalMask)
	eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour}
	eng.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	coord := NewCoordinatorWithEngine(nil, eng, WithHLC(clock))

	require.NoError(t, coord.RecoverHLCLease(context.Background()))
	require.Equal(t, int32(1), eng.proposeCalls.Load())
	require.Greater(t, clock.PhysicalCeiling(), ceiling)
	_, err := clock.NextFenced()
	require.NoError(t, err)
}

func TestShardedCoordinator_RecoverHLCLease_SlowTargetDoesNotBlockSuccessfulPeer(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	eng1.proposeHook = func() {
		enteredOnce.Do(func() { close(entered) })
		<-release
	}
	eng1.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	eng2.proposeApply = applyHLCLeaseEntryToClock(t, clock)
	coord := mustShardedLeaseCoord(t, eng1, eng2)
	coord.clock = clock

	errCh := make(chan error, 1)
	go func() {
		errCh <- coord.RecoverHLCLease(context.Background())
	}()

	require.Eventually(t, func() bool {
		select {
		case <-entered:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return eng2.proposeCalls.Load() == 1
	}, time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		_, err := clock.NextFenced()
		return err == nil
	}, time.Second, 10*time.Millisecond,
		"a delayed first target must not stop another target from advancing the recovery ceiling")

	select {
	case err := <-errCh:
		require.Failf(t, "RecoverHLCLease returned before all attempts finished", "err=%v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, <-errCh)
}

func TestShardedCoordinator_RecoverHLCLease_SucceedsWhenAnyTargetAdvancesCeiling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		failFirst  bool
		failSecond bool
	}{
		{name: "first fails then second advances", failFirst: true},
		{name: "first advances then second fails", failSecond: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := NewHLC()
			clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
			eng1 := newShardedLeaseEngine(100)
			eng2 := newShardedLeaseEngine(200)
			eng1.proposeApply = applyHLCLeaseEntryToClock(t, clock)
			eng2.proposeApply = applyHLCLeaseEntryToClock(t, clock)
			if tc.failFirst {
				eng1.proposeErr = errors.New("group 1 unavailable")
			}
			if tc.failSecond {
				eng2.proposeErr = errors.New("group 2 unavailable")
			}
			coord := mustShardedLeaseCoord(t, eng1, eng2)
			coord.clock = clock

			require.NoError(t, coord.RecoverHLCLease(context.Background()))
			require.Equal(t, int32(1), eng1.proposeCalls.Load())
			require.Equal(t, int32(1), eng2.proposeCalls.Load())

			got, err := clock.NextFenced()
			require.NoError(t, err)
			require.NotZero(t, got)
		})
	}
}

func TestShardedCoordinator_RenewHLCLeases_SkipsNonLeaders(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	eng2.state.Store(raftengine.StateFollower)
	coord := mustShardedLeaseCoord(t, eng1, eng2)

	done := coord.renewHLCLeases(context.Background())
	requireRenewalDone(t, done)

	require.Equal(t, int32(1), eng1.proposeCalls.Load())
	require.Equal(t, int32(0), eng2.proposeCalls.Load())
	require.True(t, coord.groups[1].lease.valid(monoclock.Now()))
	require.False(t, coord.groups[2].lease.valid(monoclock.Now()))
}

func TestShardedCoordinator_RenewHLCLeases_SlowGroupDoesNotBlockPeers(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	eng1.proposeHook = func() {
		enteredOnce.Do(func() { close(entered) })
		<-release
	}
	coord := mustShardedLeaseCoord(t, eng1, eng2)

	done := coord.renewHLCLeases(context.Background())
	<-entered
	require.Eventually(t, func() bool {
		return eng2.proposeCalls.Load() == 1
	}, time.Second, 10*time.Millisecond,
		"a slow led group must not delay renewal for another led group")
	close(release)
	requireRenewalDone(t, done)
}

func TestShardedCoordinator_RenewHLCLeases_UsesProposalTimeoutBeyondCadence(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	deadlineRemaining := make(chan time.Duration, 1)
	eng1.proposeCtxHook = func(ctx context.Context) {
		deadline, ok := ctx.Deadline()
		if !ok {
			deadlineRemaining <- 0
			return
		}
		deadlineRemaining <- time.Until(deadline)
	}
	coord := mustShardedLeaseCoord(t, eng1, eng2)

	done := coord.renewHLCLeases(context.Background())
	requireRenewalDone(t, done)

	remaining := testutil.Recv(t, deadlineRemaining, time.Second, "timed out waiting for captured renewal deadline")
	require.Greater(t, remaining, hlcRenewalInterval,
		"renewal proposals need a timeout longer than the cadence under load")
	require.LessOrEqual(t, remaining, hlcRenewalProposalTimeout)
}

func TestHLCLeaseRenewalTimingHasPhysicalWindowMargin(t *testing.T) {
	t.Parallel()
	window := time.Duration(hlcPhysicalWindowMs) * time.Millisecond
	require.Less(t, hlcRenewalInterval+hlcRenewalProposalTimeout, window)
	require.Less(t, uint64(hlcPhysicalWindowMs), defaultTxnLockTTLms)
}

func TestHLCLeaseRenewalCadencePreservesLogicalCapacity(t *testing.T) {
	t.Parallel()
	require.LessOrEqual(t, hlcRenewalInterval, time.Second,
		"each renewal exposes one 16-bit logical window; a longer cadence lowers timestamp allocation capacity")
}

func TestShardedCoordinator_RenewHLCLeases_SkipsInFlightGroupWithoutBlockingPeers(t *testing.T) {
	t.Parallel()
	eng1 := newShardedLeaseEngine(100)
	eng2 := newShardedLeaseEngine(200)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	releaseBlocked := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseBlocked)
	eng1.proposeHook = func() {
		entered <- struct{}{}
		<-release
	}
	coord := mustShardedLeaseCoord(t, eng1, eng2)

	first := coord.renewHLCLeases(context.Background())
	<-entered
	require.Eventually(t, func() bool {
		coord.hlcRenewalMu.Lock()
		_, inFlight := coord.hlcRenewalInFlight[2]
		coord.hlcRenewalMu.Unlock()
		return eng2.proposeCalls.Load() == 1 && !inFlight
	}, 2*time.Second, 10*time.Millisecond,
		"precondition: the first round must fully finish for the non-blocked group")

	second := coord.renewHLCLeases(context.Background())
	require.Eventually(t, func() bool {
		return eng2.proposeCalls.Load() == 2
	}, 2*time.Second, 10*time.Millisecond,
		"other led groups must still renew while one group is in flight")
	requireRenewalDone(t, second)
	select {
	case <-entered:
		t.Fatal("slow in-flight group launched an overlapping renewal")
	default:
	}
	require.Equal(t, int32(1), eng1.proposeCalls.Load(),
		"a slow in-flight group should be skipped until the previous renewal finishes")
	require.Equal(t, int32(2), eng2.proposeCalls.Load(),
		"other led groups must still renew while one group is in flight")

	releaseBlocked()
	requireRenewalDone(t, first)

	third := coord.renewHLCLeases(context.Background())
	requireRenewalDone(t, third)
	require.Equal(t, int32(2), eng1.proposeCalls.Load(),
		"the group remains eligible for later renewal after the previous proposal finishes")
	require.Equal(t, int32(3), eng2.proposeCalls.Load(),
		"other groups remain independently eligible on later renewal ticks")
}

func TestShardedCoordinator_ProposeHLCLease_UsesDedicatedTimestampGroup(t *testing.T) {
	t.Parallel()
	eng0 := newShardedLeaseEngine(300)
	eng1 := newShardedLeaseEngine(100)
	distEngine := distribution.NewEngine()
	distEngine.UpdateRoute([]byte(""), nil, 1)
	coord := NewShardedCoordinator(distEngine, map[uint64]*ShardGroup{
		0: {Engine: eng0},
		1: {Engine: eng1},
	}, 1, NewHLC(), nil).WithTimestampGroup(0)

	err := coord.ProposeHLCLease(context.Background(), time.Now().UnixMilli()+hlcPhysicalWindowMs)
	require.NoError(t, err)
	require.Equal(t, int32(1), eng0.proposeCalls.Load())
	require.Equal(t, int32(0), eng1.proposeCalls.Load())
	require.True(t, coord.groups[0].lease.valid(monoclock.Now()),
		"a synchronous timestamp renewal must warm the timestamp group's lease")
}

func requireRenewalDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	testutil.Closed(t, done, 2*time.Second, "timed out waiting for HLC lease renewals")
}
