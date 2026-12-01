package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/keyviz"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

const (
	testTSOBatchSize     = 3
	testTSOInitialBase   = 100
	testTSOPollInterval  = time.Millisecond
	testTSOWaitTimeout   = 5 * time.Millisecond
	testTSOFutureCeiling = time.Hour
)

func TestHLCNextBatchFencedReturnsConsecutiveWindow(t *testing.T) {
	t.Parallel()
	h := NewHLC()
	h.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())

	base, err := h.NextBatchFenced(testTSOBatchSize)
	require.NoError(t, err)
	require.Equal(t, base+testTSOBatchSize-1, h.Current())
}

func TestHLCNextBatchFencedRejectsExpiredCeiling(t *testing.T) {
	t.Parallel()
	h := NewHLC()
	h.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())

	_, err := h.NextBatchFenced(1)
	require.ErrorIs(t, err, ErrCeilingExpired)
}

func TestHLCNextBatchFencedRejectsExhaustedCeilingWindow(t *testing.T) {
	t.Parallel()
	h := NewHLC()
	ceiling := time.Now().Add(testTSOFutureCeiling).UnixMilli()
	h.SetPhysicalCeiling(ceiling)
	h.Observe((uint64(ceiling) << hlcLogicalBits) | (hlcLogicalMask - 1)) //nolint:gosec // ceiling is a positive Unix ms timestamp.

	_, err := h.NextBatchFenced(2)
	require.ErrorIs(t, err, ErrCeilingExpired)
	require.Equal(t, uint64(1), h.NextFencedRejections())
}

func TestHLCNextBatchFencedBumpsWallOnLogicalOverflow(t *testing.T) {
	t.Parallel()
	h := NewHLC()
	futureWall := uint64(time.Now().Add(testTSOFutureCeiling).UnixMilli()) //nolint:gosec // Unix ms is non-negative.
	h.Observe((futureWall << hlcLogicalBits) | (hlcLogicalMask - 1))

	base, err := h.NextBatchFenced(testTSOBatchSize)
	require.NoError(t, err)
	require.Equal(t, (futureWall+1)<<hlcLogicalBits, base)
	require.Equal(t, base+testTSOBatchSize-1, h.Current())
}

func TestBatchAllocatorReusesWindowUntilExhausted(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)

	ctx := context.Background()
	for i := range testTSOBatchSize {
		got, err := alloc.Next(ctx)
		require.NoError(t, err)
		require.EqualValues(t, testTSOInitialBase+i, got)
	}
	got, err := alloc.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+testTSOBatchSize, got)
	require.EqualValues(t, 2, tso.calls.Load())
}

func TestBatchAllocatorInvalidateDropsCachedWindow(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)

	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, got)

	alloc.Invalidate()

	got, err = alloc.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+testTSOBatchSize, got)
	require.EqualValues(t, 2, tso.calls.Load())
}

func TestShardedCoordinatorBackupFloorDropsCachedTSOWindow(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())
	coord := NewShardedCoordinator(
		distribution.NewEngineWithDefaultRoute(),
		map[uint64]*ShardGroup{1: {Engine: newStubLeaderEngine()}},
		1,
		clock,
		nil,
	)
	local, err := NewLocalTSOAllocator(coord)
	require.NoError(t, err)
	batch, err := NewBatchAllocator(local, testTSOBatchSize)
	require.NoError(t, err)
	coord.WithTSOAllocator(batch)

	first, err := coord.Next(context.Background())
	require.NoError(t, err)
	floor := first + 100
	coord.ObserveTimestampFloor(floor)

	next, err := coord.Next(context.Background())
	require.NoError(t, err)
	require.Greater(t, next, floor)

	coord.ObserveTimestampFloor(floor)
	afterDuplicateFloor, err := coord.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, next+1, afterDuplicateFloor)
}

func TestBatchAllocatorNextAfterSkipsCachedSlotsBelowFloor(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)

	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, got)

	got, err = alloc.NextAfter(context.Background(), testTSOInitialBase+5)
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+6, got)
	require.EqualValues(t, 3, tso.calls.Load())
}

func TestBatchAllocatorRejectsInvalidatedWindowSnapshot(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)

	alloc.win.Store(&windowSnapshot{
		base:  testTSOInitialBase,
		size:  positiveIntToUint64(testTSOBatchSize),
		epoch: alloc.epoch.Load(),
	})
	alloc.Invalidate()

	got, ok := alloc.tryWindowAfter(0)
	require.False(t, ok)
	require.Zero(t, got)
}

func TestCoordinateLeaderLossInvalidatesTimestampWindow(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)
	eng := &fakeLeaseEngine{leaseDur: time.Second}
	coord := NewCoordinatorWithEngine(nil, eng, WithTSOAllocator(alloc))
	defer func() { require.NoError(t, coord.Close()) }()

	got, err := coord.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, got)

	eng.fireLeaderLoss()

	got, err = coord.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+testTSOBatchSize, got)
	require.EqualValues(t, 2, tso.calls.Load())
}

func TestShardedCoordinatorLeaderLossInvalidatesTimestampWindow(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)
	eng := &fakeLeaseEngine{leaseDur: time.Second}
	dist := distribution.NewEngine()
	dist.UpdateRoute(nil, nil, 1)
	coord := NewShardedCoordinator(dist, map[uint64]*ShardGroup{
		1: {Engine: eng},
	}, 1, NewHLC(), nil).WithTSOAllocator(alloc)
	defer func() { require.NoError(t, coord.Close()) }()

	got, err := coord.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, got)

	eng.fireLeaderLoss()

	got, err = coord.Next(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+testTSOBatchSize, got)
	require.EqualValues(t, 2, tso.calls.Load())
}

func TestNewBatchAllocatorRejectsOversizedBatch(t *testing.T) {
	t.Parallel()
	_, err := NewBatchAllocator(&fakeTSOAllocator{leader: true}, maxHLCBatchSize+1)
	require.ErrorIs(t, err, ErrInvalidTSOBatchSize)
}

func TestLocalTSOAllocatorWaitsForLeadership(t *testing.T) {
	t.Parallel()
	coord := &fakeTSOCoordinator{clock: NewHLC()}
	alloc, err := NewLocalTSOAllocator(coord, WithTSOLeaderPollInterval(testTSOPollInterval))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), testTSOWaitTimeout)
	defer cancel()
	_, err = alloc.Next(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	coord.leader.Store(true)
	coord.clock.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())
	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.NotZero(t, got)
}

func TestLocalTSOAllocatorAcceptsTimestampLeader(t *testing.T) {
	t.Parallel()
	coord := &fakeTimestampLeaderCoordinator{clock: NewHLC()}
	coord.clock.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())
	coord.timestampLeader.Store(true)

	alloc, err := NewLocalTSOAllocator(coord, WithTSOLeaderPollInterval(testTSOPollInterval))
	require.NoError(t, err)

	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.NotZero(t, got)
	require.False(t, coord.IsLeader())
}

func TestLocalTSOAllocatorRenewsExpiredCeilingBeforeIssuing(t *testing.T) {
	t.Parallel()
	coord := &renewingTSOCoordinator{clock: NewHLC()}
	coord.leader.Store(true)
	coord.clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	alloc, err := NewLocalTSOAllocator(coord, WithTSOLeaderPollInterval(testTSOPollInterval))
	require.NoError(t, err)

	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.NotZero(t, got)
	require.EqualValues(t, 1, coord.proposeCalls.Load())
	require.Greater(t, coord.clock.PhysicalCeiling(), time.Now().UnixMilli())
}

func TestLocalTSOAllocatorKeepsFailClosedWhenRenewalFails(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("renewal rejected")
	coord := &renewingTSOCoordinator{clock: NewHLC(), proposeErr: sentinel}
	coord.leader.Store(true)
	coord.clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	alloc, err := NewLocalTSOAllocator(coord, WithTSOLeaderPollInterval(testTSOPollInterval))
	require.NoError(t, err)

	_, err = alloc.Next(context.Background())
	require.ErrorIs(t, err, sentinel)
	require.EqualValues(t, 1, coord.proposeCalls.Load())
}

func TestShardedCoordinatorReportsAnyShardAsTimestampLeader(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {},
		2: {Engine: newStubLeaderEngine()},
	}, 1, NewHLC(), nil)

	require.False(t, coord.IsLeader())
	require.True(t, coord.IsTimestampLeader())
}

func TestShardedCoordinatorDedicatedGroupDoesNotBlockDataLeaderTimestampBridge(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		0: {Engine: newStubFollowerEngine("")},
		1: {Engine: newStubLeaderEngine()},
	}, 1, NewHLC(), nil)

	require.True(t, coord.IsTimestampLeader())
}

func TestShardedCoordinatorTimestampBridgeIgnoresReservedGroupLeader(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	newCoord := func() *ShardedCoordinator {
		return NewShardedCoordinator(engine, map[uint64]*ShardGroup{
			0: {Engine: newStubLeaderEngine()},
			1: {Engine: newStubFollowerEngine("")},
		}, 1, NewHLC(), nil)
	}

	t.Run("configured data groups", func(t *testing.T) {
		require.False(t, newCoord().WithAllShardGroups(1).IsTimestampLeader())
	})

	t.Run("legacy fallback", func(t *testing.T) {
		require.False(t, newCoord().IsTimestampLeader())
	})
}

func TestShardedCoordinatorUsesDedicatedTimestampGroupLeader(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	dataLeaderOnly := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		0: {Engine: newStubFollowerEngine("")},
		1: {Engine: newStubLeaderEngine()},
		2: {Engine: newStubFollowerEngine("")},
	}, 1, NewHLC(), nil).WithTimestampGroup(0)
	require.False(t, dataLeaderOnly.IsTimestampLeader())

	tsoLeader := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		0: {Engine: newStubLeaderEngine()},
		1: {Engine: newStubFollowerEngine("")},
		2: {Engine: newStubFollowerEngine("")},
	}, 1, NewHLC(), nil).WithTimestampGroup(0)
	require.True(t, tsoLeader.IsTimestampLeader())
}

func TestNextTimestampAfterThroughFallbackWithoutCoordinatorClock(t *testing.T) {
	t.Parallel()
	got, err := NextTimestampThrough(context.Background(), &Coordinate{}, "test")
	require.NoError(t, err)
	require.EqualValues(t, 1, got)

	got, err = NextTimestampAfterThrough(context.Background(), nil, testTSOInitialBase, "test")
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+1, got)

	got, err = NextTimestampAfterThrough(context.Background(), &Coordinate{}, testTSOInitialBase, "test")
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+1, got)

	_, err = NextTimestampAfterThrough(context.Background(), nil, ^uint64(0), "test")
	require.ErrorIs(t, err, ErrTxnCommitTSRequired)
}

func TestNextTimestampAfterThroughUsesAllocatorFloor(t *testing.T) {
	t.Parallel()
	tso := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(tso, testTSOBatchSize)
	require.NoError(t, err)
	coord := &Coordinate{tsAllocator: alloc}

	got, err := NextTimestampThrough(context.Background(), coord, "test")
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, got)

	got, err = NextTimestampAfterThrough(context.Background(), coord, testTSOInitialBase+5, "test")
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+6, got)
}

func TestBeginReadTimestampThroughPreservesLegacyBeforePhaseD(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{next: testTSOInitialBase}
	coord := &Coordinate{tsAllocator: alloc}

	readTS, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test read timestamp")
	require.NoError(t, err)
	require.Equal(t, uint64(42), readTS.Timestamp())
	require.Zero(t, alloc.nextCalls.Load())
	require.Zero(t, alloc.validateCalls.Load())
}

func TestBeginReadTimestampThroughValidatesAppliedWatermarkDuringPhaseD(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{next: testTSOInitialBase, phaseDActive: true, phaseDRequired: true}
	coord := &Coordinate{tsAllocator: alloc}

	readTS, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test read timestamp")
	require.NoError(t, err)
	require.Equal(t, uint64(42), readTS.Timestamp())
	require.Zero(t, alloc.nextCalls.Load())
	require.Equal(t, uint64(1), alloc.validateCalls.Load())
	require.Equal(t, uint64(42), alloc.validated.Load())
}

func TestBeginReadTimestampThroughFailsClosedOnValidationError(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{
		next:           testTSOInitialBase,
		phaseDActive:   true,
		phaseDRequired: true,
		validateErr:    ErrTSOTimestampInvalid,
	}
	coord := &Coordinate{tsAllocator: alloc}

	_, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test read timestamp")
	require.ErrorIs(t, err, ErrTSOTimestampInvalid)
	require.Zero(t, alloc.nextCalls.Load())
	require.Equal(t, uint64(1), alloc.validateCalls.Load())
}

func TestBeginReadTimestampThroughActivatesPhaseDBeforeValidation(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{next: testTSOInitialBase, phaseDRequired: true}
	coord := &Coordinate{tsAllocator: alloc}

	readTS, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test phase D activation")
	require.NoError(t, err)
	require.Equal(t, uint64(42), readTS.Timestamp())
	require.Equal(t, uint64(1), alloc.nextCalls.Load())
	require.Equal(t, uint64(1), alloc.validateCalls.Load())
}

func TestBatchAllocatorDropsPrePhaseDWindowAfterActivation(t *testing.T) {
	t.Parallel()
	raw := &phaseDWindowTSO{nextBase: testTSOInitialBase, leader: true}
	alloc, err := NewBatchAllocator(raw, testTSOBatchSize)
	require.NoError(t, err)

	first, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(testTSOInitialBase), first)
	raw.phaseD = true
	raw.floor = testTSOInitialBase + testTSOBatchSize - 1

	readTS, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(testTSOInitialBase+testTSOBatchSize), readTS)
	require.Equal(t, uint64(2), raw.calls.Load())
}

func TestBeginReadTimestampThroughFindsAllocatorBehindKeyVizDecorator(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{next: testTSOInitialBase, phaseDActive: true, phaseDRequired: true}
	coord := WithKeyVizLabel(&Coordinate{tsAllocator: alloc}, keyviz.LabelRedis)

	readTS, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test decorated read timestamp")
	require.NoError(t, err)
	require.Equal(t, uint64(42), readTS.Timestamp())
	require.Equal(t, uint64(1), alloc.validateCalls.Load())
}

func TestBeginReadTimestampThroughRejectsDecoratorWithoutInnerVoucher(t *testing.T) {
	t.Parallel()
	alloc := &phaseDTestAllocator{
		next:           testTSOInitialBase,
		phaseDActive:   true,
		phaseDRequired: true,
		validateErr:    ErrTSOTimestampPrePhaseD,
	}
	coord := WithKeyVizLabel(&noVoucherTSOCoordinator{alloc: alloc, clock: NewHLC()}, keyviz.LabelRedis)

	_, err := BeginReadTimestampThrough(context.Background(), coord, 42, "test decorated read timestamp")
	require.ErrorIs(t, err, ErrTSOProtocolUnsupported)
	require.Equal(t, uint64(1), alloc.validateCalls.Load())
}

func TestKeyVizLabeledCoordinatorRecoversExpiredHLCCeiling(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	eng := &fakeLeaseEngine{
		applied:      11,
		leaseDur:     time.Hour,
		proposeApply: applyHLCLeaseEntryToClock(t, clock),
	}
	coord := WithKeyVizLabel(NewCoordinatorWithEngine(nil, eng, WithHLC(clock)), keyviz.LabelRedis)

	got, err := NextTimestampThrough(context.Background(), coord, "redis allocate ts")
	require.NoError(t, err)
	require.NotZero(t, got)
	require.Equal(t, int32(1), eng.proposeCalls.Load())
}

func TestCoordinateTimestampRecoveryKeepsFailClosedWhenRenewalFails(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("propose rejected: no quorum")
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour, proposeErr: sentinel}
	coord := WithKeyVizLabel(NewCoordinatorWithEngine(nil, eng, WithHLC(clock)), keyviz.LabelRedis)

	_, err := NextTimestampThrough(context.Background(), coord, "redis allocate ts")
	require.ErrorIs(t, err, ErrCeilingExpired)
	require.Contains(t, err.Error(), "on-demand HLC lease renewal failed")
	require.Equal(t, int32(1), eng.proposeCalls.Load())
}

func TestCoordinateTimestampRecoveryPreservesContextErrorWhenRenewalFails(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "canceled", err: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := NewHLC()
			clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
			eng := &fakeLeaseEngine{applied: 11, leaseDur: time.Hour, proposeErr: tc.err}
			coord := WithKeyVizLabel(NewCoordinatorWithEngine(nil, eng, WithHLC(clock)), keyviz.LabelRedis)

			_, err := NextTimestampThrough(context.Background(), coord, "redis allocate ts")
			require.ErrorIs(t, err, ErrCeilingExpired)
			require.ErrorIs(t, err, tc.err)
			require.Contains(t, err.Error(), "on-demand HLC lease renewal failed")
			require.Equal(t, int32(1), eng.proposeCalls.Load())
		})
	}
}

func TestLocalTSOAllocatorRecoversExpiredHLCCeiling(t *testing.T) {
	t.Parallel()
	clock := NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	coord := &fakeTSOCoordinator{clock: clock}
	coord.leader.Store(true)
	coord.recoverHLCLease = func(context.Context) error {
		clock.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())
		return nil
	}
	alloc, err := NewLocalTSOAllocator(coord, WithTSOLeaderPollInterval(testTSOPollInterval))
	require.NoError(t, err)

	got, err := alloc.Next(context.Background())
	require.NoError(t, err)
	require.NotZero(t, got)
	require.EqualValues(t, 1, coord.recoverCalls.Load())
}

func TestCoordinateUsesTSOAllocatorForIssuedTimestamps(t *testing.T) {
	t.Parallel()

	staleClock := NewHLC()
	staleClock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())
	coord := &Coordinate{
		clock:       staleClock,
		tsAllocator: &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true},
	}

	startTS, err := coord.nextStartTS(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, startTS)

	commitTS, err := coord.resolveDispatchCommitTS(context.Background(), 0, startTS)
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+1, commitTS)
}

func TestShardedCoordinatorRawFollowerDefersTSOAllocationToLeaderPath(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), nil, 1)
	txn := &recordingTransactional{
		responses: []*TransactionResponse{{CommitIndex: 3}},
	}
	alloc := &blockingTimestampAllocator{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {
			Engine: newStubFollowerEngine(""),
			Txn:    txn,
		},
	}, 1, NewHLC(), nil).WithTSOAllocator(alloc)

	ctx, cancel := context.WithTimeout(context.Background(), testTSOWaitTimeout)
	defer cancel()
	_, err := coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("b"), Value: []byte("raw")}},
	})
	require.NoError(t, err)
	require.EqualValues(t, 0, alloc.calls.Load())
	require.EqualValues(t, 0, txn.requests[0].Ts)
	require.Len(t, txn.requests[0].Mutations, 1)
	require.Equal(t, []byte("b"), txn.requests[0].Mutations[0].Key)
	require.Equal(t, []byte("raw"), txn.requests[0].Mutations[0].Value)
}

func TestShardedCoordinatorRejectsTSORawPointWriteAfterStamping(t *testing.T) {
	t.Parallel()

	txn := &recordingTransactional{}
	coord := NewShardedCoordinator(newMigrationFloorEngine(t, testTSOInitialBase), map[uint64]*ShardGroup{
		1: {Txn: txn},
	}, 1, NewHLC(), nil).WithTSOAllocator(&fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true})

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("z"), Value: []byte("v")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
	require.Empty(t, txn.requests, "coordinator must reject after TSO stamping before proposing")
}

func TestShardedCoordinatorUsesTSOAllocatorForRawTxnAndDelPrefix(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	g1Txn := &recordingTransactional{
		responses: []*TransactionResponse{
			{CommitIndex: 3},
			{CommitIndex: 7},
			{CommitIndex: 11},
		},
	}
	g2Txn := &recordingTransactional{
		responses: []*TransactionResponse{
			{CommitIndex: 5},
		},
	}
	staleClock := NewHLC()
	staleClock.SetPhysicalCeiling(time.Now().Add(-time.Millisecond).UnixMilli())

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, staleClock, nil).WithTSOAllocator(&fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true})

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("b"), Value: []byte("raw")}},
	})
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase, g1Txn.requests[0].Ts)

	_, err = coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("prefix")}},
	})
	require.NoError(t, err)
	require.EqualValues(t, testTSOInitialBase+1, g1Txn.requests[1].Ts)
	require.EqualValues(t, testTSOInitialBase+1, g2Txn.requests[0].Ts)

	_, err = coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true,
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("b"), Value: []byte("txn")}},
	})
	require.NoError(t, err)
	txnReq := g1Txn.requests[2]
	require.EqualValues(t, testTSOInitialBase+2, txnReq.Ts)
	require.EqualValues(t, testTSOInitialBase+3, requestTxnMeta(t, txnReq).CommitTS)
}

func TestShardedCoordinatorTSORawRejectsRouteWriteTimestampFloor(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), GroupID: 1, State: distribution.RouteStateActive, MinWriteTSExclusive: testTSOInitialBase},
		},
	}))

	g1Txn := &recordingTransactional{}
	alloc := &fakeTSOAllocator{nextBase: testTSOInitialBase, leader: true}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
	}, 1, NewHLC(), nil).WithTSOAllocator(alloc)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("b"), Value: []byte("raw")}},
	})
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.EqualValues(t, 1, alloc.calls.Load())
	require.Empty(t, g1Txn.requests)
}

type fakeTSOAllocator struct {
	nextBase uint64
	calls    atomic.Uint64
	leader   bool
}

type phaseDTestAllocator struct {
	next           uint64
	phaseDActive   bool
	phaseDRequired bool
	validateErr    error
	nextCalls      atomic.Uint64
	validateCalls  atomic.Uint64
	validated      atomic.Uint64
}

func (a *phaseDTestAllocator) Next(context.Context) (uint64, error) {
	a.nextCalls.Add(1)
	return a.next, nil
}

func (a *phaseDTestAllocator) NextAfter(_ context.Context, min uint64) (uint64, error) {
	a.nextCalls.Add(1)
	if a.next <= min {
		return min + 1, nil
	}
	return a.next, nil
}

func (a *phaseDTestAllocator) ValidateDurableTimestamp(_ context.Context, timestamp uint64) error {
	a.validateCalls.Add(1)
	a.validated.Store(timestamp)
	return a.validateErr
}

func (a *phaseDTestAllocator) PhaseDActive() bool   { return a.phaseDActive }
func (a *phaseDTestAllocator) PhaseDRequired() bool { return a.phaseDRequired }

type phaseDWindowTSO struct {
	nextBase uint64
	floor    uint64
	phaseD   bool
	leader   bool
	calls    atomic.Uint64
}

func (a *phaseDWindowTSO) Next(ctx context.Context) (uint64, error) {
	return a.NextBatch(ctx, 1)
}

func (a *phaseDWindowTSO) NextBatch(_ context.Context, n int) (uint64, error) {
	a.calls.Add(1)
	base := a.nextBase
	a.nextBase += uint64(n) //nolint:gosec // positive test batch size.
	return base, nil
}

func (a *phaseDWindowTSO) IsLeader() bool { return a.leader }

func (a *phaseDWindowTSO) RunLeaseRenewal(ctx context.Context) { <-ctx.Done() }

func (a *phaseDWindowTSO) ValidateDurableTimestamp(_ context.Context, timestamp uint64) error {
	if timestamp <= a.floor {
		return ErrTSOTimestampInvalid
	}
	return nil
}

func (a *phaseDWindowTSO) PhaseDActive() bool   { return a.phaseD }
func (a *phaseDWindowTSO) PhaseDRequired() bool { return a.phaseD }
func (a *phaseDWindowTSO) PhaseDFloor() uint64  { return a.floor }

func (f *fakeTSOAllocator) Next(ctx context.Context) (uint64, error) {
	return f.NextBatch(ctx, 1)
}

func (f *fakeTSOAllocator) NextBatch(_ context.Context, n int) (uint64, error) {
	if n <= 0 {
		return 0, errors.WithStack(ErrInvalidTSOBatchSize)
	}
	f.calls.Add(1)
	base := f.nextBase
	f.nextBase += uint64(n) //nolint:gosec // n is validated positive above.
	return base, nil
}

func (f *fakeTSOAllocator) IsLeader() bool { return f.leader }

func (f *fakeTSOAllocator) RunLeaseRenewal(ctx context.Context) {
	<-ctx.Done()
}

type blockingTimestampAllocator struct {
	calls atomic.Uint64
}

func (b *blockingTimestampAllocator) Next(ctx context.Context) (uint64, error) {
	b.calls.Add(1)
	<-ctx.Done()
	return 0, ctx.Err()
}

type fakeTSOCoordinator struct {
	leader          atomic.Bool
	clock           *HLC
	recoverCalls    atomic.Uint64
	recoverHLCLease func(context.Context) error
}

type noVoucherTSOCoordinator struct {
	alloc TimestampAllocator
	clock *HLC
}

func (c *noVoucherTSOCoordinator) Dispatch(context.Context, *OperationGroup[OP]) (*CoordinateResponse, error) {
	return nil, errors.New("dispatch not implemented")
}

func (c *noVoucherTSOCoordinator) IsLeader() bool { return true }

func (c *noVoucherTSOCoordinator) VerifyLeader(context.Context) error { return nil }

func (c *noVoucherTSOCoordinator) LinearizableRead(context.Context) (uint64, error) { return 0, nil }

func (c *noVoucherTSOCoordinator) RaftLeader() string { return "" }

func (c *noVoucherTSOCoordinator) IsLeaderForKey([]byte) bool { return true }

func (c *noVoucherTSOCoordinator) VerifyLeaderForKey(context.Context, []byte) error { return nil }

func (c *noVoucherTSOCoordinator) RaftLeaderForKey([]byte) string { return "" }

func (c *noVoucherTSOCoordinator) Clock() *HLC { return c.clock }

func (c *noVoucherTSOCoordinator) TimestampAllocator() TimestampAllocator { return c.alloc }

func (f *fakeTSOCoordinator) IsLeader() bool {
	return f.leader.Load()
}

func (f *fakeTSOCoordinator) Clock() *HLC {
	return f.clock
}

func (f *fakeTSOCoordinator) RecoverHLCLease(ctx context.Context) error {
	f.recoverCalls.Add(1)
	if f.recoverHLCLease != nil {
		return f.recoverHLCLease(ctx)
	}
	return errors.WithStack(errHLCLeaseRecoveryUnavailable)
}

type fakeTimestampLeaderCoordinator struct {
	leader          atomic.Bool
	timestampLeader atomic.Bool
	clock           *HLC
}

func (f *fakeTimestampLeaderCoordinator) IsLeader() bool {
	return f.leader.Load()
}

func (f *fakeTimestampLeaderCoordinator) IsTimestampLeader() bool {
	return f.timestampLeader.Load()
}

func (f *fakeTimestampLeaderCoordinator) Clock() *HLC {
	return f.clock
}

type renewingTSOCoordinator struct {
	leader       atomic.Bool
	clock        *HLC
	proposeErr   error
	proposeCalls atomic.Uint64
}

func (f *renewingTSOCoordinator) IsLeader() bool {
	return f.leader.Load()
}

func (f *renewingTSOCoordinator) Clock() *HLC {
	return f.clock
}

func (f *renewingTSOCoordinator) RecoverHLCLease(context.Context) error {
	f.proposeCalls.Add(1)
	if f.proposeErr != nil {
		return f.proposeErr
	}
	f.clock.SetPhysicalCeiling(time.Now().Add(testTSOFutureCeiling).UnixMilli())
	return nil
}

// mutableTSOCutoverState is the durable, consensus-owned group-0 migration
// state as the coordinator sees it. The marker can be applied long after
// startup -- by a --tsoModeFile reload or by another node -- so the flag flips
// while the coordinator is already serving.
type mutableTSOCutoverState struct {
	cutover atomic.Bool
	phaseD  atomic.Bool
}

func (s *mutableTSOCutoverState) CutoverActive() bool { return s.cutover.Load() }
func (s *mutableTSOCutoverState) PhaseDActive() bool  { return s.phaseD.Load() }

// A deployment that starts in legacy warm-up never calls WithTimestampGroup:
// pinning up front would narrow lease renewal to group 0 while persistence
// timestamps still come from the data groups. When the Phase-D marker lands
// afterwards, the coordinator must pin group 0 anyway. Leaving it unpinned made
// shouldRenewHLCGroup retire every data group with no timestamp group to renew
// instead, so every ceiling expired and issuance failed with ErrCeilingExpired.
func TestShardedCoordinatorPinsCandidateTimestampGroupOnPhaseD(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	state := &mutableTSOCutoverState{}
	groups := map[uint64]*ShardGroup{
		0: {Engine: newStubLeaderEngine()},
		1: {Engine: newStubLeaderEngine()},
		2: {Engine: newStubLeaderEngine()},
	}
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), nil).
		WithAllShardGroups(1, 2).
		WithTSOCutoverState(state).
		WithTimestampGroupCandidate(0)

	// Legacy warm-up: the data groups still own renewal and the reserved group
	// must not be treated as the timestamp leader.
	require.Equal(t, []uint64{1, 2}, coord.timestampLeaseRenewalGroupIDs())
	require.True(t, coord.shouldRenewHLCGroup(1, groups[1]))
	require.True(t, coord.shouldRenewHLCGroup(2, groups[2]))

	// The marker applies while the process is running.
	state.cutover.Store(true)
	state.phaseD.Store(true)

	require.Equal(t, []uint64{0}, coord.timestampLeaseRenewalGroupIDs(),
		"group 0 must own renewal once Phase D is active")
	require.True(t, coord.shouldRenewHLCGroup(0, groups[0]),
		"the timestamp group must keep renewing its own ceiling")
	require.False(t, coord.shouldRenewHLCGroup(1, groups[1]))
	require.False(t, coord.shouldRenewHLCGroup(2, groups[2]))

	targets := coord.hlcLeaseRecoveryTargets()
	require.Len(t, targets, 1)
	require.Equal(t, uint64(0), targets[0].gid)
}

// Without a candidate there is no group to hand renewal to, so retiring the
// data groups would leave nothing renewing any ceiling at all. Keep renewing
// rather than expiring the whole cluster.
func TestShardedCoordinatorKeepsRenewingWithoutTimestampGroupUnderPhaseD(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	state := &mutableTSOCutoverState{}
	state.cutover.Store(true)
	state.phaseD.Store(true)
	groups := map[uint64]*ShardGroup{
		1: {Engine: newStubLeaderEngine()},
		2: {Engine: newStubLeaderEngine()},
	}
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), nil).
		WithTSOCutoverState(state)

	require.True(t, coord.shouldRenewHLCGroup(1, groups[1]))
	require.True(t, coord.shouldRenewHLCGroup(2, groups[2]))
}

// WithTimestampGroup keeps pinning immediately, candidate or not.
func TestShardedCoordinatorExplicitTimestampGroupStillPinsWithoutPhaseD(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	groups := map[uint64]*ShardGroup{
		0: {Engine: newStubLeaderEngine()},
		1: {Engine: newStubFollowerEngine("")},
	}
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), nil).WithTimestampGroup(0)

	require.Equal(t, []uint64{0}, coord.timestampLeaseRenewalGroupIDs())
	require.True(t, coord.IsTimestampLeader())
}
