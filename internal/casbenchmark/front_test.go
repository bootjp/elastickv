package casbenchmark

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testOwner struct {
	ctx                context.Context
	finishErr          error
	finished, canceled int
}

func (o *testOwner) Context() context.Context { return o.ctx }
func (o *testOwner) Validate() error          { return nil }
func (o *testOwner) CancelAndJoin()           { o.canceled++ }
func (o *testOwner) Finish(err error) error {
	o.finished++
	return errors.CombineErrors(err, o.finishErr)
}

func TestOwnedRetainsAdmissionUntilResultValidation(t *testing.T) {
	t.Parallel()
	owner := &testOwner{ctx: t.Context(), finishErr: status.Error(codes.Unknown, "revoked")}
	front := &Frontend{admit: func(context.Context) (adapter.RequestOwnership, error) { return owner, nil }}
	result, err := front.owned(t.Context(), func(ctx context.Context) (any, error) {
		require.Equal(t, owner.ctx, ctx)
		return "not publishable", nil
	})
	require.Nil(t, result)
	require.Equal(t, codes.Unknown, status.Code(err))
	require.Equal(t, 1, owner.finished)
	require.Equal(t, 1, owner.canceled)
}

func TestOwnedRejectsAbsentOrInvalidOwnership(t *testing.T) {
	t.Parallel()
	invalid := &testOwner{}
	for name, admit := range map[string]adapter.RequestAdmission{
		"unprotected": nil,
		"nil owner":   func(context.Context) (adapter.RequestOwnership, error) { return nil, nil },
		"nil context": func(context.Context) (adapter.RequestOwnership, error) { return invalid, nil },
	} {
		t.Run(name, func(t *testing.T) {
			called := false
			_, err := (&Frontend{admit: admit}).owned(t.Context(), func(context.Context) (any, error) { called = true; return nil, nil })
			require.Error(t, err)
			require.False(t, called)
		})
	}
	require.Equal(t, 1, invalid.canceled)
}

type rejectionProposer struct{}

func (rejectionProposer) Propose(context.Context, []byte) (*raftengine.ProposalResult, error) {
	return &raftengine.ProposalResult{CommitIndex: 7, Response: store.ErrWriteConflict}, nil
}
func (p rejectionProposer) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return p.Propose(ctx, data)
}

func certifiedRejection(t *testing.T) error {
	t.Helper()
	manager := kv.NewTransactionWithProposer(rejectionProposer{})
	t.Cleanup(manager.Close)
	_, err := manager.Commit(t.Context(), []*pb.Request{{IsTxn: true, Ts: 1, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("bench1535/key"), Value: []byte("value")}}}})
	require.True(t, kv.IsCertifiedOnePhaseConflict(err))
	return err
}

type dispatchCoordinator struct {
	kv.Coordinator
	err      error
	response *kv.CoordinateResponse
	request  *kv.OperationGroup[kv.OP]
}

func (c *dispatchCoordinator) Dispatch(_ context.Context, request *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.request = request
	return c.response, c.err
}
func (*dispatchCoordinator) Clock() *kv.HLC { return nil }

func TestSubmitDoesNotCertifyUnknownOrMixedFailures(t *testing.T) {
	t.Parallel()
	certified := certifiedRejection(t)
	for name, tc := range map[string]struct {
		failure error
		code    codes.Code
	}{
		"certified":     {certified, codes.Aborted},
		"raw conflict":  {store.ErrWriteConflict, codes.Unknown},
		"lost response": {io.EOF, codes.Unknown},
		"mixed":         {errors.Join(certified, io.EOF), codes.Unknown},
		"unknown":       {kv.ErrTransactionOutcomeUnknown, codes.Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			coord := &dispatchCoordinator{err: tc.failure}
			stamp, err := kv.BeginReadTimestampThrough(t.Context(), nil, 1, "test")
			require.NoError(t, err)
			result, err := (&Frontend{coord: coord}).submit(t.Context(), &pb.CompareAndSwapRequest{Key: []byte("bench1535/key"), ExpectedCommitTs: 1}, stamp)
			require.Nil(t, result)
			require.Equal(t, tc.code, status.Code(err))
			require.Equal(t, uint64(1), coord.request.StartTS)
			require.Equal(t, [][]byte{[]byte("bench1535/key")}, coord.request.ReadKeys)
		})
	}
}

func TestTakeBindsClientKeyVersionAndConsumesOnce(t *testing.T) {
	t.Parallel()
	stamp, err := kv.BeginReadTimestampThrough(t.Context(), nil, 1, "test")
	require.NoError(t, err)
	var released atomic.Int32
	p := &pin{client: "owner", key: "bench1535/key", stamp: stamp, version: 1, created: time.Now(), release: func() { released.Add(1) }, timer: time.AfterFunc(time.Hour, func() {})}
	t.Cleanup(func() { p.timer.Stop() })
	front := &Frontend{pins: map[string]*pin{"id": p}}
	req := &pb.CompareAndSwapRequest{Key: []byte(p.key), ExpectedCommitTs: 1}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(ClientHeader, "other", HandleHeader, "id"))
	_, err = front.take(ctx, req)
	require.Error(t, err)
	require.Zero(t, released.Load())
	ctx = metadata.NewIncomingContext(t.Context(), metadata.Pairs(ClientHeader, "owner", HandleHeader, "id"))
	_, err = front.take(ctx, &pb.CompareAndSwapRequest{Key: []byte("bench1535/other"), ExpectedCommitTs: 1})
	require.Error(t, err)
	_, err = front.take(ctx, &pb.CompareAndSwapRequest{Key: req.Key, ExpectedCommitTs: 2})
	require.Error(t, err)
	taken, err := front.take(ctx, req)
	require.NoError(t, err)
	require.Zero(t, released.Load(), "consumption must retain the pin until submission returns")
	finishPin(taken)
	require.Equal(t, int32(1), released.Load())
	_, err = front.take(ctx, req)
	require.Error(t, err)
	require.Equal(t, int32(1), released.Load())
}

func TestBenchmarkRequestCannotTargetPrivateOrUnboundedKeys(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"private/key", "bench1535/" + string(make([]byte, maxKeyBytes))} {
		require.Error(t, validateRequest("Fresh", &pb.CompareAndSwapRequest{Key: []byte(key), ExpectedCommitTs: 1}))
	}
	require.Error(t, validateRequest("Fresh", &pb.CompareAndSwapRequest{Key: []byte("bench1535/key")}))
	require.Error(t, validateRequest("Fresh", &pb.CompareAndSwapRequest{Key: []byte("bench1535/key"), ExpectedCommitTs: 1, Value: make([]byte, maxValueBytes+1)}))
	require.NoError(t, validateRequest("Acquire", &pb.CompareAndSwapRequest{Key: []byte("bench1535/key")}))
}
