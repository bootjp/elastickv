package kv

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func setupTwoShardStore(t *testing.T) (*ShardStore, map[uint64]*ShardGroup, func()) {
	t.Helper()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))

	st2 := store.NewMVCCStore()
	r2, stop2 := newSingleRaft(t, "g2", NewKvFSMWithHLC(st2, NewHLC()))

	e1 := r1
	e2 := r2
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: st1, Txn: NewLeaderProxyWithEngine(e1)},
		2: {Engine: e2, Store: st2, Txn: NewLeaderProxyWithEngine(e2)},
	}
	shardStore := NewShardStore(engine, groups)

	return shardStore, groups, func() {
		stop1()
		stop2()
	}
}

func makePrepareRequest(startTS uint64, key, value, primaryKey []byte) *pb.Request {
	return &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{
				Op:    pb.Op_PUT,
				Key:   []byte(txnMetaPrefix),
				Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: defaultTxnLockTTLms, CommitTS: 0}),
			},
			{Op: pb.Op_PUT, Key: key, Value: value},
		},
	}
}

func TestLockResolutionForStatus_RolledBackTimestampOverflow(t *testing.T) {
	t.Parallel()

	phase, ts, err := lockResolutionForStatus(
		lockTxnStatus{status: txnStatusRolledBack},
		txnLock{StartTS: math.MaxUint64},
		[]byte("k"),
		0,
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked))
	require.Equal(t, pb.Phase_NONE, phase)
	require.Zero(t, ts)
}

func TestLockResolutionForStatus_RolledBackUsesCleanupNowWhenAhead(t *testing.T) {
	t.Parallel()

	phase, ts, err := lockResolutionForStatus(
		lockTxnStatus{status: txnStatusRolledBack},
		txnLock{StartTS: 10},
		[]byte("k"),
		200,
	)
	require.NoError(t, err)
	require.Equal(t, pb.Phase_ABORT, phase)
	require.Equal(t, uint64(200), ts)
}

func TestShardStoreGetAt_ReturnsTxnLockedForPendingLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	e1 := r1
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: st1, Txn: NewLeaderProxyWithEngine(e1)},
	}
	shardStore := NewShardStore(engine, groups)

	startTS := uint64(1)
	key := []byte("k")

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, key, []byte("v"), key)})
	require.NoError(t, err)

	_, err = shardStore.GetAt(ctx, key, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked, got %v", err)
	groups[1].ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	_, err = shardStore.GetVersionAt(ctx, key, ^uint64(0))
	require.ErrorIs(t, err, ErrTxnLocked)
}

func TestShardStoreLeaderGetAtChecksReadinessBeforeResolvingPendingLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	route := distribution.RouteDescriptor{
		RouteID: 1,
		Start:   []byte("a"),
		End:     []byte("z"),
		GroupID: 1,
		State:   distribution.RouteStateActive,
	}
	shardStore, group := newReadinessShardStore(t, route)
	applyTargetReadiness(t, group)

	lockTS := uint64(1)
	key := []byte("b")
	require.NoError(t, group.Store.PutAt(ctx, txnLockKey(key), encodeTxnLock(txnLock{
		StartTS:    lockTS,
		PrimaryKey: key,
	}), lockTS, 0))

	resolvedRoute, _, ok := shardStore.routeAndGroupForKey(key)
	require.True(t, ok)
	_, err := shardStore.leaderReadPoint(ctx, group, resolvedRoute, key, ^uint64(0), 0, false)
	require.ErrorIs(t, err, ErrRouteCutoverPending)

	_, lockErr := group.Store.GetAt(ctx, txnLockKey(key), ^uint64(0))
	require.NoError(t, lockErr)
}

func TestShardStoreGetAt_ReturnsTxnLockedForPendingCrossShardTxn(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(1)
	primaryKey := []byte("b")
	secondaryKey := []byte("x")

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)
	_, err = groups[2].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, secondaryKey, []byte("v2"), primaryKey)})
	require.NoError(t, err)

	_, err = shardStore.GetAt(ctx, primaryKey, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked for primary key, got %v", err)

	_, err = shardStore.GetAt(ctx, secondaryKey, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked for secondary key, got %v", err)
}

func TestShardStoreGetAt_DoesNotAbortSecondaryBeforePrimaryPrepare(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	const startTS = uint64(10)
	const commitTS = uint64(20)
	primaryKey := []byte("b")
	secondaryKey := []byte("x")
	_, err := groups[2].Txn.Commit(ctx, []*pb.Request{
		makePrepareRequest(startTS, secondaryKey, []byte("value"), primaryKey),
	})
	require.NoError(t, err)

	_, err = shardStore.GetAt(ctx, secondaryKey, ^uint64(0))
	require.ErrorIs(t, err, ErrTxnLocked)
	_, err = groups[2].Store.GetAt(ctx, txnLockKey(secondaryKey), ^uint64(0))
	require.NoError(t, err, "a read cannot discard a secondary intent before the primary is prepared")

	_, err = groups[1].Txn.Commit(ctx, []*pb.Request{
		makePrepareRequest(startTS, primaryKey, []byte("primary"), primaryKey),
	})
	require.NoError(t, err)
	commitPrimary(t, groups[1], startTS, commitTS, primaryKey)
	value, err := shardStore.GetAt(ctx, secondaryKey, commitTS)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)
}

func TestShardStoreGetAt_ResolvesCommittedSecondaryLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(1)
	commitTS := uint64(2)

	primaryKey := []byte("b") // group 1
	secondaryKey := []byte("x")

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)
	_, err = groups[2].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, secondaryKey, []byte("v2"), primaryKey)})
	require.NoError(t, err)

	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: 0, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{commitPrimary})
	require.NoError(t, err)

	// Reading the secondary key should resolve it based on the primary commit record.
	v, err := shardStore.GetAt(ctx, secondaryKey, commitTS)
	require.NoError(t, err)
	require.Equal(t, "v2", string(v))
}

func TestShardStoreScanAt_ResolvesCommittedCrossShardTxn(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(2)
	commitTS := uint64(3)
	primaryKey := []byte("b")
	secondaryKey := []byte("x")

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)
	_, err = groups[2].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, secondaryKey, []byte("v2"), primaryKey)})
	require.NoError(t, err)

	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: 0, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{commitPrimary})
	require.NoError(t, err)

	kvs, err := shardStore.ScanAt(ctx, []byte("a"), []byte("z"), 100, commitTS)
	require.NoError(t, err)
	require.Len(t, kvs, 2)

	got := map[string]string{}
	for _, kvp := range kvs {
		got[string(kvp.Key)] = string(kvp.Value)
	}
	require.Equal(t, "v1", got[string(primaryKey)])
	require.Equal(t, "v2", got[string(secondaryKey)])

	_, err = groups[2].Store.GetAt(ctx, txnLockKey(secondaryKey), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestShardStoreScanAt_ReturnsTxnLockedForPendingLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	e1 := r1
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: st1, Txn: NewLeaderProxyWithEngine(e1)},
	}
	shardStore := NewShardStore(engine, groups)

	key := []byte("k")
	require.NoError(t, st1.PutAt(ctx, key, []byte("old"), 1, 0))

	startTS := uint64(2)
	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, key, []byte("v"), key)})
	require.NoError(t, err)

	_, err = shardStore.ScanAt(ctx, []byte(""), nil, 100, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked, got %v", err)
}

func TestShardStoreScanAt_ReturnsTxnLockedForPendingLockWithoutCommittedValue(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	e1 := r1
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: st1, Txn: NewLeaderProxyWithEngine(e1)},
	}
	shardStore := NewShardStore(engine, groups)

	key := []byte("k")
	startTS := uint64(1)
	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, key, []byte("v"), key)})
	require.NoError(t, err)

	// User-key range does not include raw !txn|lock|... keys, so lock-only
	// pending writes must still be detected through lock-range scanning.
	_, err = shardStore.ScanAt(ctx, []byte("k"), []byte("l"), 100, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked, got %v", err)
}

func TestShardStoreScanAtWithReadFence_SkipsOutOfRoutePendingLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	groups := map[uint64]*ShardGroup{
		1: {Engine: r1, Store: st1, Txn: NewLeaderProxyWithEngine(r1)},
	}
	shardStore := NewShardStore(engine, groups)

	rawPrefix := []byte("!redis|meta|")
	left := []byte("!redis|meta|a")
	right := []byte("!redis|meta|z")
	require.NoError(t, st1.PutAt(ctx, right, []byte("right"), 1, 0))

	startTS := uint64(2)
	_, err := groups[1].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(startTS, left, []byte("left"), left)})
	require.NoError(t, err)

	kvs, err := shardStore.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, ^uint64(0), false, 0, shardStore.ReadRouteVersion(), []byte("m"), nil)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, right, kvs[0].Key)
	require.Equal(t, []byte("right"), kvs[0].Value)
}

// Locks belonging to another logical route must not fail a route-bound scan.
// The raw budget (routeFilteredRawLockScanLimit) still bounds the paging, but
// it is large enough to walk past a page of foreign locks and return the rows
// this route actually owns.
func TestShardStoreScanAtWithReadFence_PagesPastForeignLocks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	groups := map[uint64]*ShardGroup{
		1: {Engine: r1, Store: st1, Txn: NewLeaderProxyWithEngine(r1)},
	}
	shardStore := NewShardStore(engine, groups)

	rawPrefix := []byte("!redis|meta|")
	right := []byte("!redis|meta|z")
	require.NoError(t, st1.PutAt(ctx, right, []byte("right"), 1, 0))

	require.Equal(t, lockPageLimit, boundedTxnLockScanLimit(1))
	for i := uint64(0); i <= lockPageLimit; i++ {
		key := []byte(fmt.Sprintf("!redis|meta|a%04d", i))
		lock := encodeTxnLock(txnLock{
			StartTS:     10 + i,
			TTLExpireAt: ^uint64(0),
			PrimaryKey:  key,
		})
		require.NoError(t, st1.PutAt(ctx, txnLockKey(key), lock, 10+i, 0))
	}

	kvs, err := shardStore.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, ^uint64(0), false, 0, shardStore.ReadRouteVersion(), []byte("m"), nil)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, right, kvs[0].Key)
}

func TestScanTxnLockPagesAtWithRouteFilter_BoundsMatchingLocks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	rawPrefix := []byte("!redis|meta|")
	rawEnd := prefixScanEnd(rawPrefix)
	for i := uint64(0); i <= lockPageLimit; i++ {
		key := []byte(fmt.Sprintf("!redis|meta|z%04d", i))
		lock := encodeTxnLock(txnLock{
			StartTS:     10 + i,
			TTLExpireAt: ^uint64(0),
			PrimaryKey:  key,
		})
		require.NoError(t, st.PutAt(ctx, txnLockKey(key), lock, 10+i, 0))
	}

	_, err := scanTxnLockPagesAtWithRouteFilter(ctx, st, txnLockKey(rawPrefix), txnLockKey(rawEnd), ^uint64(0), lockPageLimit, []byte(""), nil)
	require.ErrorIs(t, err, ErrTxnLocked)
}

func TestShardStoreScanAtWithReadFence_BoundsLockScanToCurrentRawPage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	groups := map[uint64]*ShardGroup{
		1: {Engine: r1, Store: st1, Txn: NewLeaderProxyWithEngine(r1)},
	}
	shardStore := NewShardStore(engine, groups)

	rawPrefix := []byte("!redis|meta|")
	for i := uint64(0); i < routeFilteredScanBatchMin; i++ {
		key := []byte(fmt.Sprintf("!redis|meta|a%04d", i))
		require.NoError(t, st1.PutAt(ctx, key, []byte("left"), i+1, 0))
	}

	right := []byte("!redis|meta|m001")
	require.NoError(t, st1.PutAt(ctx, right, []byte("right"), 1000, 0))

	farLocked := []byte("!redis|meta|z999")
	lock := encodeTxnLock(txnLock{
		StartTS:     2000,
		TTLExpireAt: ^uint64(0),
		PrimaryKey:  farLocked,
	})
	require.NoError(t, st1.PutAt(ctx, txnLockKey(farLocked), lock, 2000, 0))

	kvs, err := shardStore.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, ^uint64(0), false, 0, shardStore.ReadRouteVersion(), []byte("m"), nil)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, right, kvs[0].Key)
	require.Equal(t, []byte("right"), kvs[0].Value)
}

func TestShardStoreScanAtWithReadFence_ReverseBoundsLockScanToPage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	groups := map[uint64]*ShardGroup{
		1: {Engine: r1, Store: st1, Txn: NewLeaderProxyWithEngine(r1)},
	}
	shardStore := NewShardStore(engine, groups)

	rawPrefix := []byte("!redis|meta|")
	left := []byte("!redis|meta|a")
	right := []byte("!redis|meta|z")
	require.NoError(t, st1.PutAt(ctx, right, []byte("right"), 1, 0))

	startTS := uint64(2)
	_, err := groups[1].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(startTS, left, []byte("left"), left)})
	require.NoError(t, err)

	kvs, err := shardStore.ScanAtWithReadFence(ctx, rawPrefix, prefixScanEnd(rawPrefix), 1, ^uint64(0), true, 1, shardStore.ReadRouteVersion(), []byte(""), nil)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, right, kvs[0].Key)
}

func TestShardStoreScanKeysAt_ReturnsTxnLockedForPendingLockWithoutCommittedValue(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	groups := map[uint64]*ShardGroup{
		1: {Engine: r1, Store: st1, Txn: NewLeaderProxyWithEngine(r1)},
	}
	shardStore := NewShardStore(engine, groups)

	key := []byte("k")
	startTS := uint64(1)
	_, err := groups[1].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(startTS, key, []byte("v"), key)})
	require.NoError(t, err)

	_, err = shardStore.ScanKeysAt(ctx, []byte("k"), []byte("l"), 100, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked, got %v", err)
}

func TestShardStoreScanKeysAt_ResolvesCommittedSecondaryLockWithoutCommittedValue(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(1)
	commitTS := uint64(2)
	primaryKey := []byte("b")
	secondaryKey := []byte("x")

	_, err := groups[1].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)
	_, err = groups[2].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(startTS, secondaryKey, []byte("v2"), primaryKey)})
	require.NoError(t, err)

	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: 0, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(ctx, []*pb.Request{commitPrimary})
	require.NoError(t, err)

	keys, err := shardStore.ScanKeysAt(ctx, []byte("x"), []byte("z"), 100, commitTS)
	require.NoError(t, err)
	require.Equal(t, [][]byte{secondaryKey}, keys)
}

func TestShardStoreScanAt_ReturnsTxnLockedWhenPendingLockExceedsUserLimit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	r1, stop1 := newSingleRaft(t, "g1", NewKvFSMWithHLC(st1, NewHLC()))
	defer stop1()

	e1 := r1
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: st1, Txn: NewLeaderProxyWithEngine(e1)},
	}
	shardStore := NewShardStore(engine, groups)

	// A normal committed user key so ScanAt can return data if lock checks miss.
	require.NoError(t, st1.PutAt(ctx, []byte("c"), []byte("visible"), 1, 0))

	committedPrimary := []byte("p")
	committedSecondary := []byte("a")
	committedStartTS := uint64(2)
	committedCommitTS := uint64(3)
	prepareCommitted := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    committedStartTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: committedPrimary, LockTTLms: defaultTxnLockTTLms, CommitTS: 0})},
			{Op: pb.Op_PUT, Key: committedPrimary, Value: []byte("vp")},
			{Op: pb.Op_PUT, Key: committedSecondary, Value: []byte("va")},
		},
	}
	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{prepareCommitted})
	require.NoError(t, err)
	commitCommittedPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    committedStartTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: committedPrimary, CommitTS: committedCommitTS})},
			{Op: pb.Op_PUT, Key: committedPrimary},
		},
	}
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{commitCommittedPrimary})
	require.NoError(t, err)

	// Create a later pending lock-only write that must block the scan.
	pendingPrimary := []byte("b")
	pendingStartTS := uint64(4)
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(pendingStartTS, pendingPrimary, []byte("vb"), pendingPrimary)})
	require.NoError(t, err)

	// limit=1 should not hide pending locks after one resolved lock.
	_, err = shardStore.ScanAt(ctx, []byte("a"), []byte("z"), 1, ^uint64(0))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrTxnLocked), "expected ErrTxnLocked, got %v", err)
}

func TestShardStoreScanAt_ResolvesCommittedSecondaryLocks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(2)
	commitTS := uint64(3)

	primaryKey := []byte("b")
	secondaryKey1 := []byte("x")
	secondaryKey2 := []byte("y")
	require.NoError(t, groups[2].Store.PutAt(ctx, secondaryKey1, []byte("old2"), 1, 0))
	require.NoError(t, groups[2].Store.PutAt(ctx, secondaryKey2, []byte("old3"), 1, 0))

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)

	prepareMeta := &pb.Mutation{
		Op:    pb.Op_PUT,
		Key:   []byte(txnMetaPrefix),
		Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: defaultTxnLockTTLms, CommitTS: 0}),
	}
	prepareSecondary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			prepareMeta,
			{Op: pb.Op_PUT, Key: secondaryKey1, Value: []byte("v2")},
			{Op: pb.Op_PUT, Key: secondaryKey2, Value: []byte("v3")},
		},
	}
	_, err = groups[2].Txn.Commit(context.Background(), []*pb.Request{prepareSecondary})
	require.NoError(t, err)

	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: 0, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{commitPrimary})
	require.NoError(t, err)

	kvs, err := shardStore.ScanAt(ctx, []byte("w"), nil, 100, commitTS)
	require.NoError(t, err)
	require.Len(t, kvs, 2)

	got := map[string]string{}
	for _, kvp := range kvs {
		got[string(kvp.Key)] = string(kvp.Value)
	}
	require.Equal(t, "v2", got[string(secondaryKey1)])
	require.Equal(t, "v3", got[string(secondaryKey2)])
}

func TestShardStoreScanAt_ResolvesCommittedSecondaryLockWithoutCommittedValue(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	shardStore, groups, cleanup := setupTwoShardStore(t)
	defer cleanup()

	startTS := uint64(1)
	commitTS := uint64(2)
	primaryKey := []byte("b")
	secondaryKey := []byte("x")

	_, err := groups[1].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, primaryKey, []byte("v1"), primaryKey)})
	require.NoError(t, err)
	_, err = groups[2].Txn.Commit(context.Background(), []*pb.Request{makePrepareRequest(startTS, secondaryKey, []byte("v2"), primaryKey)})
	require.NoError(t, err)

	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: 0, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(context.Background(), []*pb.Request{commitPrimary})
	require.NoError(t, err)

	kvs, err := shardStore.ScanAt(ctx, []byte("x"), []byte("z"), 100, commitTS)
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, secondaryKey, kvs[0].Key)
	require.Equal(t, []byte("v2"), kvs[0].Value)
}

func TestShardStorePhysicalLimitScanPreservesRouteProofDuringLockResolution(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 2,
		Routes: []distribution.RouteDescriptor{{
			RouteID:             1,
			Start:               []byte("a"),
			End:                 []byte("z"),
			GroupID:             1,
			State:               distribution.RouteStateActive,
			MinWriteTSExclusive: 100,
		}},
	}))

	st1 := store.NewMVCCStore()
	fsm := NewKvFSMWithHLC(st1, NewHLC(), WithRouteHistory(WrapDistributionEngine(engine), 1))
	applyFSM, ok := fsm.(*kvFSM)
	require.True(t, ok)
	txn := &localApplyTransactional{fsm: applyFSM}

	groups := map[uint64]*ShardGroup{
		1: {Store: st1, Txn: txn},
	}
	shardStore := NewShardStore(engine, groups)
	applyTargetReadiness(t, groups[1])

	startTS := uint64(101)
	commitTS := uint64(120)
	primaryKey := []byte("b")
	secondaryKey := []byte("c")
	require.NoError(t, st1.PutAt(ctx, secondaryKey, []byte("old"), 1, 0))
	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: primaryKey, Value: []byte("vp")},
			{Op: pb.Op_PUT, Key: secondaryKey, Value: []byte("vs")},
		},
	}
	_, err := groups[1].Txn.Commit(ctx, []*pb.Request{prepare})
	require.NoError(t, err)
	commitPrimary := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primaryKey},
		},
	}
	_, err = groups[1].Txn.Commit(ctx, []*pb.Request{commitPrimary})
	require.NoError(t, err)

	route, ok := engine.GetRoute(secondaryKey)
	require.True(t, ok)
	kvs, _, err := shardStore.scanRouteAtLeaderPhysicalLimit(ctx, groups[1], route, []byte(""), nil, 10, 10, commitTS, false)
	require.NoError(t, err)
	got := map[string]string{}
	for _, kvp := range kvs {
		got[string(kvp.Key)] = string(kvp.Value)
	}
	require.Equal(t, "vs", got[string(secondaryKey)])

	_, lockErr := st1.GetAt(ctx, txnLockKey(secondaryKey), ^uint64(0))
	require.ErrorIs(t, lockErr, store.ErrKeyNotFound)
}

type localApplyTransactional struct {
	fsm *kvFSM
}

func (t *localApplyTransactional) Commit(ctx context.Context, reqs []*pb.Request) (*TransactionResponse, error) {
	for _, req := range reqs {
		if err := t.fsm.handleTxnRequest(ctx, req, txnRequestResolveTS(req)); err != nil {
			return nil, err
		}
	}
	return &TransactionResponse{}, nil
}

func (t *localApplyTransactional) Abort(ctx context.Context, reqs []*pb.Request) (*TransactionResponse, error) {
	return t.Commit(ctx, reqs)
}

func txnRequestResolveTS(req *pb.Request) uint64 {
	meta, _, err := extractTxnMeta(req.GetMutations())
	if err == nil && meta.CommitTS != 0 {
		return meta.CommitTS
	}
	return req.GetTs()
}

func TestShardStoreScanAt_FiltersTxnInternalKeysWithoutRaft(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	st1 := store.NewMVCCStore()
	groups := map[uint64]*ShardGroup{
		1: {Store: st1},
	}
	shardStore := NewShardStore(engine, groups)

	userKey := []byte("k")
	require.NoError(t, st1.PutAt(ctx, txnLockKey(userKey), []byte("lock"), 1, 0))
	require.NoError(t, st1.PutAt(ctx, userKey, []byte("v"), 1, 0))

	kvs, err := shardStore.ScanAt(ctx, []byte(""), nil, 100, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, userKey, kvs[0].Key)
	require.Equal(t, []byte("v"), kvs[0].Value)
}

func TestScanTxnLockPagesAt_RejectsIncompleteResults(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	const lockCount = lockPageLimit + 45
	start, end := txnLockScanBounds([]byte("list:"), []byte("list;"))
	for i := range lockCount {
		key := []byte(fmt.Sprintf("list:%04d", i))
		require.NoError(t, st.PutAt(ctx, txnLockKey(key), []byte("lock"), 1, 0))
	}

	for _, limit := range []int{lockPageLimit, lockCount - 1} {
		kvs, err := scanTxnLockPagesAt(ctx, st, start, end, 1, limit)
		require.ErrorIs(t, err, ErrTxnLocked)
		require.Empty(t, kvs)
	}

	kvs, err := scanTxnLockPagesAt(ctx, st, start, end, 1, lockCount)
	require.NoError(t, err)
	require.Len(t, kvs, lockCount)

	kvs, err = scanTxnLockPagesAt(ctx, st, start, txnLockKey([]byte("list:0256")), 1, lockPageLimit)
	require.NoError(t, err)
	require.Len(t, kvs, lockPageLimit)
}

// A route-bound lock scan walks a physical range shared with other logical
// routes. Locks that the route filter rejects must not consume the conflict
// budget, or a migrated-range scan fails with ErrTxnLocked without ever seeing
// a lock of its own.
func TestScanTxnLockPagesAtWithRouteFilter_IgnoresOtherRouteLocks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	rawPrefix := []byte("!redis|meta|")
	rawEnd := prefixScanEnd(rawPrefix)
	// One page worth of locks plus one, all under user keys "z...".
	for i := uint64(0); i <= lockPageLimit; i++ {
		key := []byte(fmt.Sprintf("!redis|meta|z%04d", i))
		lock := encodeTxnLock(txnLock{
			StartTS:     10 + i,
			TTLExpireAt: ^uint64(0),
			PrimaryKey:  key,
		})
		require.NoError(t, st.PutAt(ctx, txnLockKey(key), lock, 10+i, 0))
	}

	// Route bounds ["a","b") exclude every "z..." user key above.
	got, err := scanTxnLockPagesAtWithRouteFilter(
		ctx, st, txnLockKey(rawPrefix), txnLockKey(rawEnd), ^uint64(0),
		lockPageLimit, []byte("a"), []byte("b"))
	require.NoError(t, err)
	require.Empty(t, got)
}

// The raw cap still fails closed: a scan that cannot page past the unrelated
// locks within its physical budget reports ErrTxnLocked rather than claiming
// the range is lock-free.
func TestScanTxnLockPagesAtWithRouteFilter_RawBudgetStillFailsClosed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	rawPrefix := []byte("!redis|meta|")
	rawEnd := prefixScanEnd(rawPrefix)
	for i := uint64(0); i <= lockPageLimit; i++ {
		key := []byte(fmt.Sprintf("!redis|meta|z%04d", i))
		lock := encodeTxnLock(txnLock{
			StartTS:     10 + i,
			TTLExpireAt: ^uint64(0),
			PrimaryKey:  key,
		})
		require.NoError(t, st.PutAt(ctx, txnLockKey(key), lock, 10+i, 0))
	}

	// limit=1 gives a raw budget of routeFilteredLockScanFactor, far below the
	// first physical page.
	_, err := scanTxnLockPagesAtWithRouteFilter(
		ctx, st, txnLockKey(rawPrefix), txnLockKey(rawEnd), ^uint64(0),
		1, []byte("a"), []byte("b"))
	require.ErrorIs(t, err, ErrTxnLocked)
}

func TestRouteFilteredRawLockScanLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int
		want  int
	}{
		{name: "non-positive falls back to one page", limit: 0, want: lockPageLimit},
		{name: "negative falls back to one page", limit: -1, want: lockPageLimit},
		{name: "scaled by the factor", limit: 10, want: 10 * routeFilteredLockScanFactor},
		{name: "clamped at the maximum", limit: maxRouteFilteredLockScan, want: maxRouteFilteredLockScan},
		{
			name:  "boundary scales without overflowing the cap",
			limit: maxRouteFilteredLockScan / routeFilteredLockScanFactor,
			want:  maxRouteFilteredLockScan,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, routeFilteredRawLockScanLimit(tt.limit))
		})
	}
}
