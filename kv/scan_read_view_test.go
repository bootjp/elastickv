package kv

import (
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type scanThenCommitStore struct {
	store.MVCCStore
	afterScan func()
}

func (s scanThenCommitStore) WithScanView(ctx context.Context, read func(store.ScanView) error) error {
	provider, ok := s.MVCCStore.(store.ScanViewProvider)
	if !ok {
		return store.ErrNotSupported
	}
	return provider.WithScanView(ctx, func(view store.ScanView) error {
		return read(scanThenCommitView{view, scanThenCommitReader{view, s.afterScan}})
	})
}

func (s scanThenCommitStore) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return (scanThenCommitReader{s.MVCCStore, s.afterScan}).ScanAt(ctx, start, end, limit, ts)
}

type scanThenCommitView struct {
	store.ScanView
	reader scanThenCommitReader
}

func (s scanThenCommitView) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	return s.reader.ScanAt(ctx, start, end, limit, ts)
}

func (s scanThenCommitView) ScanReverseAt(ctx context.Context, start, end []byte, limit int, ts uint64, keysOnly bool) ([]*store.KVPair, error) {
	rows, err := s.ScanView.ScanReverseAt(ctx, start, end, limit, ts, keysOnly)
	if err == nil && string(start) == "b-item" {
		s.reader.afterScan()
	}
	return rows, err
}

type scanThenCommitReader struct {
	store.ScanReader
	afterScan func()
}

func (s scanThenCommitReader) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	rows, err := s.ScanReader.ScanAt(ctx, start, end, limit, ts)
	if err == nil && string(start) == "b-item" {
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
			testLeaderScanConcurrentCommit(t, tc.before, tc.op, false, false)
		})
	}
}

func TestRouteFilteredLeaderScanSeesConcurrentCommit(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		name := "forward"
		if reverse {
			name = "reverse"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testLeaderScanConcurrentCommit(t, false, pb.Op_PUT, true, reverse)
		})
	}
}

func testLeaderScanConcurrentCommit(t *testing.T, before bool, op pb.Op, routeFiltered, reverse bool) {
	t.Helper()
	f := newTwoGroupReadFixture(t)
	ctx := t.Context()
	primary, secondary := []byte("a-item"), []byte("b-item")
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
	f.groups[2].Store = scanThenCommitStore{f.stores[2], func() {
		require.False(t, called)
		called = true
		commit(2, secondary)
	}}
	var rows []*store.KVPair
	var err error
	if routeFiltered {
		rows, err = f.shards.ScanAtWithReadFence(ctx, secondary, []byte("b-z"), 10, 30, reverse, 2, 0, []byte("b"), []byte("c"))
	} else {
		rows, err = f.shards.ScanAt(ctx, secondary, []byte("b-z"), 10, 30)
	}
	require.NoError(t, err)
	require.True(t, called)
	if op == pb.Op_DEL {
		require.Empty(t, rows)
		_, err := f.stores[2].GetAt(ctx, secondary, 30)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		return
	}
	require.Len(t, rows, 1)
	require.Equal(t, "after", string(rows[0].Value))
	value, err := f.stores[2].GetAt(ctx, secondary, 30)
	require.NoError(t, err)
	require.Equal(t, "after", string(value))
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

	activateSnapshotTestCommitFence(t, f, 2)
	rows, err = f.shards.ScanAt(ctx, key, []byte("b-z"), 10, 10)
	require.ErrorIs(t, err, store.ErrNotSupported)
	require.Empty(t, rows)
}
