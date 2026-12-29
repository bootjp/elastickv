package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const rawReceiptKey = "jepsen-grpc/raw/79"

// A missing receipt or a zero index cannot prove application.
type rawReceiptCoordinator struct {
	kv.Coordinator
	t           *testing.T
	op          kv.OP
	receipt     *kv.CoordinateResponse
	dispatchErr error
	refusals    []error
	dispatches  int
	cancel      context.CancelFunc
}

func (c *rawReceiptCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.t.Helper()
	// Inspect each attempt before the next one can change the request.
	require.NotNil(c.t, req)
	require.False(c.t, req.IsTxn)
	want := &kv.Elem[kv.OP]{Op: c.op, Key: []byte(rawReceiptKey)}
	if c.op == kv.Put {
		want.Value = []byte("11")
	}
	require.Equal(c.t, []*kv.Elem[kv.OP]{want}, req.Elems)
	c.dispatches++
	if c.dispatches <= len(c.refusals) {
		return nil, c.refusals[c.dispatches-1]
	}
	if c.dispatches > len(c.refusals)+1 {
		// An illegal replay would mask a lost receipt with a later success.
		return &kv.CoordinateResponse{CommitIndex: 999}, nil
	}
	if c.cancel != nil {
		require.NoError(c.t, ctx.Err())
		c.cancel() // The new dispatch has started, so the earlier proof no longer applies.
		require.ErrorIs(c.t, ctx.Err(), context.Canceled)
	}
	return c.receipt, c.dispatchErr
}

func (*rawReceiptCoordinator) LinearizableRead(context.Context) (uint64, error) { return 1, nil }

func (*rawReceiptCoordinator) Clock() *kv.HLC { return kv.NewHLC() }

func (*rawReceiptCoordinator) IsLeaderForKey([]byte) bool { return true }

func requireMissingRawReceipt(t *testing.T, err error, coordinator *rawReceiptCoordinator) {
	t.Helper()
	require.Equal(t, len(coordinator.refusals)+1, coordinator.dispatches, "a missing receipt does not authorize a replay")
	requireRawIndeterminate(t, err)
}

func requireRawIndeterminate(t *testing.T, err error) {
	t.Helper()
	st, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.Unknown, st.Code())
	require.Equal(t, "Operation outcome unknown", st.Message())
	details := st.Details()
	require.Len(t, details, 1)
	info, ok := details[0].(*errdetails.ErrorInfo)
	require.True(t, ok)
	// Pin the client-visible contract independently of the emitter.
	require.Equal(t, "elastickv.public.grpc", info.GetDomain())
	require.Equal(t, "INDETERMINATE", info.GetReason())
}

func runRawReceiptStores(t *testing.T, check func(*testing.T, store.MVCCStore, []error)) {
	t.Helper()
	proof := handoffNonadmissionProof(t)
	for _, tc := range []struct {
		name     string
		active   bool
		refusals []error
	}{
		{name: "ordinary"},
		{name: "active handoff", active: true},
		{name: "after rejection", active: true, refusals: []error{proof}},
		{name: "after two rejections", active: true, refusals: []error{proof, proof}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			if tc.active {
				check(t, &handoffTestStore{MVCCStore: st}, tc.refusals)
				return
			}
			check(t, st, nil)
		})
	}
}

func TestRawPutDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T) {
	t.Parallel()
	runRawReceiptStores(t, checkRawPutDoesNotAcknowledgeWithoutAppliedIndex)
}

func checkRawPutDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T, st store.MVCCStore, refusals []error) {
	t.Helper()
	ctx := t.Context()
	key := []byte(rawReceiptKey)
	require.NoError(t, st.PutAt(ctx, key, []byte("10"), 10, 0))
	for _, receipt := range []*kv.CoordinateResponse{nil, {}, {CommitTS: 1002}} {
		coordinator := &rawReceiptCoordinator{t: t, op: kv.Put, receipt: receipt, refusals: refusals}
		server := NewGRPCServer(st, coordinator)

		put, err := server.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("11")})
		requireMissingRawReceipt(t, err, coordinator)
		require.False(t, put.GetSuccess())
		require.Zero(t, put.GetCommitIndex())

		read, err := server.RawGet(ctx, &pb.RawGetRequest{Key: key})
		require.NoError(t, err)
		require.True(t, read.GetExists())
		require.Equal(t, []byte("10"), read.GetValue())
	}
}

func TestRawDeleteDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T) {
	t.Parallel()
	runRawReceiptStores(t, checkRawDeleteDoesNotAcknowledgeWithoutAppliedIndex)
}

func checkRawDeleteDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T, st store.MVCCStore, refusals []error) {
	t.Helper()
	ctx := t.Context()
	key := []byte(rawReceiptKey)
	require.NoError(t, st.PutAt(ctx, key, []byte("10"), 10, 0))
	for _, receipt := range []*kv.CoordinateResponse{nil, {}, {CommitTS: 1002}} {
		coordinator := &rawReceiptCoordinator{t: t, op: kv.Del, receipt: receipt, refusals: refusals}
		server := NewGRPCServer(st, coordinator)

		deleted, err := server.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
		requireMissingRawReceipt(t, err, coordinator)
		require.False(t, deleted.GetSuccess())
		require.Zero(t, deleted.GetCommitIndex())

		read, err := server.RawGet(ctx, &pb.RawGetRequest{Key: key})
		require.NoError(t, err)
		require.True(t, read.GetExists())
		require.Equal(t, []byte("10"), read.GetValue())
	}
}

// Pin the receipt below the real coordinator as well. A monotonically
// increasing HLC could otherwise pass the live test's ordering checks.
type rawReceiptTransaction struct {
	kv.Transactional
	t       *testing.T
	indexes []uint64
}

func (x *rawReceiptTransaction) Commit(_ context.Context, requests []*pb.Request) (*kv.TransactionResponse, error) {
	x.t.Helper()
	require.Len(x.t, requests, 1)
	require.NotEmpty(x.t, x.indexes)
	index := x.indexes[0]
	x.indexes = x.indexes[1:]
	require.NotEqual(x.t, index, requests[0].GetTs())
	return &kv.TransactionResponse{CommitIndex: index}, nil
}

func checkRawReceiptRPC(t *testing.T, ctx context.Context, server *GRPCServer, op kv.OP, want uint64) {
	t.Helper()
	key := []byte(rawReceiptKey)
	var response interface {
		GetSuccess() bool
		GetCommitIndex() uint64
	}
	var err error
	if op == kv.Put {
		response, err = server.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("11")})
	} else {
		response, err = server.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
	}
	if want == 0 {
		requireRawIndeterminate(t, err)
	} else {
		require.NoError(t, err)
	}
	require.Equal(t, want != 0, response.GetSuccess())
	require.Equal(t, want, response.GetCommitIndex())
}

func TestRawHandoffRequiresProofBeforeReplay(t *testing.T) {
	t.Parallel()
	proof := handoffNonadmissionProof(t)
	runRawReceiptStores(t, func(t *testing.T, st store.MVCCStore, refusals []error) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"unknown", kv.ErrTransactionOutcomeUnknown},
			{"route fenced without proof", kv.ErrRouteWriteFenced},
			{"cutover pending without proof", kv.ErrRouteCutoverPending},
			{"mixed result", errors.Join(proof, kv.ErrTransactionOutcomeUnknown)},
			{"canceled", context.Canceled},
			{"deadline", context.DeadlineExceeded},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, op := range []kv.OP{kv.Put, kv.Del} {
					c := &rawReceiptCoordinator{t: t, op: op, refusals: refusals, dispatchErr: tc.err}
					checkRawReceiptRPC(t, t.Context(), NewGRPCServer(st, c), op, 0)
					require.Equal(t, len(refusals)+1, c.dispatches)
				}
			})
		}
	})
}

func TestRawHandoffCancellationDuringDispatch(t *testing.T) {
	t.Parallel()
	proof := handoffNonadmissionProof(t)
	st := &handoffTestStore{MVCCStore: store.NewMVCCStore()}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	for _, tc := range []struct {
		name    string
		receipt *kv.CoordinateResponse
		err     error
		want    uint64
	}{
		{name: "missing receipt"},
		{name: "timestamp only", receipt: &kv.CoordinateResponse{CommitTS: 73}},
		{name: "applied", receipt: &kv.CoordinateResponse{CommitIndex: 42}, want: 42},
		{name: "canceled", err: context.Canceled},
		{name: "outcome unknown", err: kv.ErrTransactionOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range []kv.OP{kv.Put, kv.Del} {
				ctx, cancel := context.WithCancel(t.Context())
				c := &rawReceiptCoordinator{
					t: t, op: op, refusals: []error{proof}, cancel: cancel,
					receipt: tc.receipt, dispatchErr: tc.err,
				}
				checkRawReceiptRPC(t, ctx, NewGRPCServer(st, c), op, tc.want)
				cancel()
				require.Equal(t, 2, c.dispatches)
			}
		})
	}
}

func TestRawMutationsReturnTransactionIndex(t *testing.T) {
	t.Parallel()
	engine := &raftenginetest.StubEngine{}
	engine.StateValue = raftengine.StateLeader
	txn := &rawReceiptTransaction{t: t}
	coord := kv.NewCoordinatorWithEngine(txn, engine)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	server := NewGRPCServer(st, coord)
	for _, op := range []kv.OP{kv.Put, kv.Del} {
		for _, index := range []uint64{17, 0, 1<<53 + 17, 1<<63 + 43, ^uint64(0)} {
			txn.indexes = []uint64{index}
			checkRawReceiptRPC(t, t.Context(), server, op, index)
			require.Empty(t, txn.indexes)
		}
	}
}

func TestRawMutationsReturnAppliedIndex(t *testing.T) {
	t.Parallel()
	runRawReceiptStores(t, checkRawMutationsReturnAppliedIndex)
}

func checkRawMutationsReturnAppliedIndex(t *testing.T, st store.MVCCStore, refusals []error) {
	t.Helper()
	ctx := t.Context()
	key := []byte(rawReceiptKey)

	// Neither field orders the other. Also exercise low bits above the
	// exact integer range of a float64 and an index without an HLC.
	for _, receipt := range []kv.CoordinateResponse{
		{CommitIndex: 17, CommitTS: 1<<56 + 1},
		{CommitIndex: 18, CommitTS: 1<<56 + 1},
		{CommitIndex: 1<<63 + 2, CommitTS: 23},
		{CommitIndex: ^uint64(0), CommitTS: 23},
		{CommitIndex: 1<<53 + 23, CommitTS: 1002},
		{CommitIndex: 1, CommitTS: 0},
		{CommitIndex: 42, CommitTS: 0},
		{CommitIndex: 1<<63 + 3, CommitTS: 0},
	} {
		coordinator := &rawReceiptCoordinator{t: t, op: kv.Put, receipt: &receipt, refusals: refusals}
		server := NewGRPCServer(st, coordinator)
		want := receipt.CommitIndex
		put, err := server.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("11")})
		require.NoError(t, err)
		require.True(t, put.GetSuccess())
		require.Equal(t, want, put.GetCommitIndex())
		require.Equal(t, len(refusals)+1, coordinator.dispatches)

		coordinator = &rawReceiptCoordinator{t: t, op: kv.Del, receipt: &receipt, refusals: refusals}
		server = NewGRPCServer(st, coordinator)
		deleted, err := server.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
		require.NoError(t, err)
		require.True(t, deleted.GetSuccess())
		require.Equal(t, want, deleted.GetCommitIndex())
		require.Equal(t, len(refusals)+1, coordinator.dispatches)
	}
}
