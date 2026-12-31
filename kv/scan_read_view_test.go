package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type scanThenCommitStore struct {
	store.MVCCStore
	afterScan func()
	scanStart []byte
}

func (s scanThenCommitStore) WithScanView(ctx context.Context, read func(store.ScanView) error) error {
	provider, ok := s.MVCCStore.(store.ScanViewProvider)
	if !ok {
		return store.ErrNotSupported
	}
	return provider.WithScanView(ctx, func(view store.ScanView) error {
		return read(scanThenCommitView{view, scanThenCommitReader{view, s.afterScan, s.scanStart}})
	})
}

func (s scanThenCommitStore) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return (scanThenCommitReader{s.MVCCStore, s.afterScan, s.scanStart}).ScanAt(ctx, start, end, limit, ts)
}

func (s scanThenCommitStore) ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error) {
	keys, err := s.MVCCStore.ScanKeysAt(ctx, start, end, limit, ts)
	if err == nil && bytes.Equal(start, s.scanStart) {
		s.afterScan()
	}
	return keys, err
}

func (s scanThenCommitStore) ScanAtPhysicalLimit(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error) {
	return s.scanPhysicalAt(ctx, start, end, visibleLimit, physicalLimit, ts, false)
}

func (s scanThenCommitStore) ReverseScanAtPhysicalLimit(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*store.KVPair, bool, error) {
	return s.scanPhysicalAt(ctx, start, end, visibleLimit, physicalLimit, ts, true)
}

func (s scanThenCommitStore) scanPhysicalAt(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*store.KVPair, bool, error) {
	rows, reached, err := scanLocalPhysicalLimit(ctx, s.MVCCStore, start, end, visibleLimit, physicalLimit, ts, reverse)
	if err == nil && bytes.Equal(start, s.scanStart) {
		s.afterScan()
	}
	return rows, reached, err
}

type scanThenCommitView struct {
	store.ScanView
	reader scanThenCommitReader
}

func (s scanThenCommitView) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.reader.ScanAt(ctx, start, end, limit, ts)
}

func (s scanThenCommitView) ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error) {
	keys, err := s.ScanView.ScanKeysAt(ctx, start, end, limit, ts)
	if err == nil && bytes.Equal(start, s.reader.scanStart) {
		s.reader.afterScan()
	}
	return keys, err
}

func (s scanThenCommitView) ScanPhysicalAt(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*store.KVPair, bool, error) {
	rows, reached, err := s.ScanView.ScanPhysicalAt(ctx, start, end, visibleLimit, physicalLimit, ts, reverse)
	if err == nil && bytes.Equal(start, s.reader.scanStart) {
		s.reader.afterScan()
	}
	return rows, reached, err
}

func (s scanThenCommitView) ScanReverseAt(ctx context.Context, start, end []byte, limit int, ts uint64, keysOnly bool) ([]*store.KVPair, error) {
	rows, err := s.ScanView.ScanReverseAt(ctx, start, end, limit, ts, keysOnly)
	if err == nil && bytes.Equal(start, s.reader.scanStart) {
		s.reader.afterScan()
	}
	return rows, err
}

type scanThenCommitReader struct {
	store.ScanReader
	afterScan func()
	scanStart []byte
}

func (s scanThenCommitReader) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	rows, err := s.ScanReader.ScanAt(ctx, start, end, limit, ts)
	if err == nil && bytes.Equal(start, s.scanStart) {
		s.afterScan()
	}
	return rows, err
}

func TestLeaderScanSeesCommitBetweenDataAndLockProbe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		before bool
		op     pb.Op
	}{
		{name: "overwrite", before: true, op: pb.Op_PUT},
		{name: "insert", op: pb.Op_PUT},
		{name: "delete", before: true, op: pb.Op_DEL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, tc.before, tc.op, scanForward)
		})
	}
}

func TestStagedLeaderScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	for _, kind := range []concurrentScanKind{scanStagedForward, scanStagedReverse} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, false, pb.Op_PUT, kind)
			testLeaderScanConcurrentCommit(t, true, pb.Op_PUT, kind)
			testLeaderScanConcurrentCommit(t, true, pb.Op_DEL, kind)
		})
	}
}

type concurrentScanKind string

const (
	scanStagedForward   concurrentScanKind = "staged-forward"
	scanStagedReverse   concurrentScanKind = "staged-reverse"
	scanForward         concurrentScanKind = "forward"
	scanFilteredForward concurrentScanKind = "filtered-forward"
	scanFilteredReverse concurrentScanKind = "filtered-reverse"
	scanForwardKeys     concurrentScanKind = "forward-keys"
	scanReverse         concurrentScanKind = "reverse"
	scanReverseKeys     concurrentScanKind = "reverse-keys"
	scanPhysicalForward concurrentScanKind = "physical-forward"
	scanPhysicalReverse concurrentScanKind = "physical-reverse"
)

func TestRouteFilteredLeaderScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	for _, kind := range []concurrentScanKind{scanFilteredForward, scanFilteredReverse} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, false, pb.Op_PUT, kind)
		})
	}
}

func TestLeaderKeyScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	for _, kind := range []concurrentScanKind{scanForwardKeys, scanReverseKeys} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, false, pb.Op_PUT, kind)
		})
	}
}

func TestLeaderReverseScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	testLeaderScanConcurrentCommit(t, true, pb.Op_PUT, scanReverse)
}

func TestLeaderPhysicalScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		kind   concurrentScanKind
		before bool
		op     pb.Op
	}{
		{name: "forward-insert", kind: scanPhysicalForward, op: pb.Op_PUT},
		{name: "reverse-insert", kind: scanPhysicalReverse, op: pb.Op_PUT},
		{name: "forward-overwrite", kind: scanPhysicalForward, before: true, op: pb.Op_PUT},
		{name: "reverse-delete", kind: scanPhysicalReverse, before: true, op: pb.Op_DEL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, tc.before, tc.op, tc.kind)
		})
	}
}

func testLeaderScanConcurrentCommit(t *testing.T, before bool, op pb.Op, kind concurrentScanKind) {
	t.Helper()
	f := newTwoGroupReadFixture(t)
	ctx := t.Context()
	primary, secondary := []byte("a-item"), []byte("b-item")
	if kind == scanPhysicalForward || kind == scanPhysicalReverse {
		secondary = store.ListItemKey(secondary, 0)
	}
	prepareConcurrentScan(t, f, primary, secondary, before, op)
	commit := func(id uint64, k []byte) {
		_, err := f.groups[id].Txn.Commit(ctx, []*pb.Request{{
			IsTxn: true, Phase: pb.Phase_COMMIT, Ts: 10,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primary, CommitTS: 20})},
				{Op: pb.Op_PUT, Key: k},
			},
		}})
		require.NoError(t, err)
	}
	commit(1, primary)
	for id := range f.groups {
		activateSnapshotTestCommitFence(t, f, id)
		_, err := f.shards.AdvanceReadWatermarkForGroup(ctx, id, 30)
		require.NoError(t, err)
	}
	called := false
	f.groups[2].Store = scanThenCommitStore{MVCCStore: f.stores[2], scanStart: secondary, afterScan: func() {
		require.False(t, called)
		called = true
		commit(2, secondary)
	}}
	rows, err := scanDuringCommit(ctx, f.shards, secondary, kind)
	require.NoError(t, err)
	require.True(t, called)
	if op == pb.Op_DEL {
		require.Empty(t, rows)
		_, err := f.stores[2].GetAt(ctx, secondary, 30)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		return
	}
	require.Len(t, rows, 1)
	require.Equal(t, secondary, rows[0].Key)
	if kind == scanForwardKeys || kind == scanReverseKeys {
		require.Nil(t, rows[0].Value)
	} else {
		require.Equal(t, "after", string(rows[0].Value))
	}
	value, err := f.stores[2].GetAt(ctx, secondary, 30)
	require.NoError(t, err)
	require.Equal(t, "after", string(value))
}

func prepareConcurrentScan(t *testing.T, f *twoGroupReadFixture, primary, secondary []byte, before bool, op pb.Op) {
	t.Helper()
	ctx := t.Context()
	if before {
		require.NoError(t, f.onePhase(t, 2, 5, 10, string(secondary), "before"))
	}
	require.NoError(t, f.onePhase(t, 1, 5, 10, string(primary), "before"))
	for id, key := range map[uint64][]byte{1: primary, 2: secondary} {
		req := makePrepareRequest(10, key, []byte("after"), primary)
		if id == 2 && op == pb.Op_DEL {
			req.Mutations[1] = &pb.Mutation{Op: pb.Op_DEL, Key: key}
		}
		_, err := f.groups[id].Txn.Commit(ctx, []*pb.Request{req})
		require.NoError(t, err)
	}
}

func scanDuringCommit(ctx context.Context, shards *ShardStore, key []byte, kind concurrentScanKind) ([]*store.KVPair, error) {
	end := []byte("b-z")
	switch kind {
	case scanStagedForward, scanStagedReverse:
		route := distribution.Route{Start: []byte("b"), End: []byte("c"), GroupID: 2, StagedVisibilityActive: true, MigrationJobID: 9}
		g := shards.groups[2]
		rows, locks, err := shards.readLeaderUnfilteredPage(ctx, g, route, key, end, 10, 30, kind == scanStagedReverse)
		if err != nil {
			return nil, err
		}
		return shards.resolveScanLocks(ctx, g, route, rows, locks, 30)
	case scanForward:
		return shards.ScanAt(ctx, key, end, 10, 30)
	case scanFilteredForward, scanFilteredReverse:
		return shards.ScanAtWithReadFence(ctx, key, end, 10, 30, kind == scanFilteredReverse, 2, 0, []byte("b"), []byte("c"))
	case scanReverse:
		return shards.ReverseScanAt(ctx, key, end, 10, 30)
	case scanReverseKeys:
		return shards.ReverseScanKeyRowsAtWithReadFence(ctx, key, end, 10, 30, ReverseKeyScanOptions{})
	case scanForwardKeys:
		keys, err := shards.ScanKeysAt(ctx, key, end, 10, 30)
		return kvPairsFromKeys(keys), err
	case scanPhysicalForward, scanPhysicalReverse:
		return scanPhysicalDuringCommit(ctx, shards, key, nextScanCursor(key), kind == scanPhysicalReverse)
	}
	return nil, store.ErrNotSupported
}

func scanPhysicalDuringCommit(ctx context.Context, shards *ShardStore, key, end []byte, reverse bool) ([]*store.KVPair, error) {
	scan := shards.ScanAtPhysicalLimit
	if reverse {
		scan = shards.ReverseScanAtPhysicalLimit
	}
	rows, reached, err := scan(ctx, key, end, 10, 100, 30)
	if reached && err == nil {
		return nil, store.ErrNotSupported
	}
	return rows, err
}

func TestProtectedForwardScanRequiresReadView(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	ctx := t.Context()
	key := []byte("b-item")
	require.NoError(t, f.onePhase(t, 2, 5, 10, string(key), "value"))
	f.groups[2].Store = struct{ store.MVCCStore }{f.stores[2]}
	rows, err := f.shards.ScanAt(ctx, key, []byte("b-z"), 10, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	keys, err := f.shards.ScanKeysAt(ctx, key, []byte("b-z"), 10, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{key}, keys)

	activateSnapshotTestCommitFence(t, f, 2)
	rows, err = f.shards.ScanAt(ctx, key, []byte("b-z"), 10, 10)
	require.ErrorIs(t, err, store.ErrNotSupported)
	require.Empty(t, rows)
	keys, err = f.shards.ScanKeysAt(ctx, key, []byte("b-z"), 10, 10)
	require.ErrorIs(t, err, store.ErrNotSupported)
	require.Empty(t, keys)
}

func TestLeaderPhysicalScanOrdersAndLimitsResolvedRows(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		name := "forward"
		if reverse {
			name = "reverse"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testLeaderPhysicalResultBounds(t, reverse)
		})
	}
}

func testLeaderPhysicalResultBounds(t *testing.T, reverse bool) {
	t.Helper()
	ctx := t.Context()
	f := newTwoGroupReadFixture(t)
	primary := []byte("a-item")
	start := store.ListItemKey([]byte("b-item"), 0)
	middle := store.ListItemKey([]byte("b-item"), 1)
	last := store.ListItemKey([]byte("b-item"), 2)
	end := nextScanCursor(last)
	require.NoError(t, f.onePhase(t, 2, 5, 10, string(middle), "middle"))
	_, err := f.groups[1].Txn.Commit(ctx, []*pb.Request{makePrepareRequest(10, primary, []byte("primary"), primary)})
	require.NoError(t, err)
	req := makePrepareRequest(10, start, []byte("first"), primary)
	req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: last, Value: []byte("last")})
	_, err = f.groups[2].Txn.Commit(ctx, []*pb.Request{req})
	require.NoError(t, err)
	require.NoError(t, applyTxnResolution(ctx, f.groups[1], pb.Phase_COMMIT, txnDecisionSlot{primary: primary, start: 10}, 20, [][]byte{primary}))
	activateSnapshotTestCommitFence(t, f, 2)
	_, err = f.shards.AdvanceReadWatermarkForGroup(ctx, 2, 30)
	require.NoError(t, err)

	scan := f.shards.ScanAtPhysicalLimit
	first := start
	if reverse {
		scan = f.shards.ReverseScanAtPhysicalLimit
		first = last
	}
	rows, reached, err := scan(ctx, start, end, 2, 100, 30)
	require.NoError(t, err)
	require.False(t, reached)
	require.Equal(t, [][]byte{first, middle}, keysFromKVs(rows))

	rows, reached, err = scan(ctx, start, end, 2, 1, 30)
	require.NoError(t, err)
	require.True(t, reached)
	require.Equal(t, [][]byte{first}, keysFromKVs(rows))
}
