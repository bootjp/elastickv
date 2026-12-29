package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// The zero value simulates a mutation with no proof of application.
type rawReceiptCoordinator struct {
	kv.Coordinator
	receipt kv.CoordinateResponse
}

func (c *rawReceiptCoordinator) Dispatch(context.Context, *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	receipt := c.receipt
	return &receipt, nil
}

func (*rawReceiptCoordinator) LinearizableRead(context.Context) (uint64, error) { return 1, nil }

func (*rawReceiptCoordinator) Clock() *kv.HLC { return kv.NewHLC() }

func (*rawReceiptCoordinator) IsLeaderForKey([]byte) bool { return true }

func TestRawPutDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("jepsen-grpc/raw/79")
	require.NoError(t, st.PutAt(ctx, key, []byte("10"), 10, 0))
	for _, ts := range []uint64{0, 1002} {
		server := NewGRPCServer(st, &rawReceiptCoordinator{receipt: kv.CoordinateResponse{CommitTS: ts}})

		put, err := server.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("11")})
		require.Error(t, err, "a write without an applied-index receipt must not be acknowledged")
		require.False(t, put.GetSuccess())

		read, err := server.RawGet(ctx, &pb.RawGetRequest{Key: key})
		require.NoError(t, err)
		require.True(t, read.GetExists())
		require.Equal(t, []byte("10"), read.GetValue())
	}
}

func TestRawDeleteDoesNotAcknowledgeWithoutAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("jepsen-grpc/raw/79")
	require.NoError(t, st.PutAt(ctx, key, []byte("10"), 10, 0))
	for _, ts := range []uint64{0, 1002} {
		server := NewGRPCServer(st, &rawReceiptCoordinator{receipt: kv.CoordinateResponse{CommitTS: ts}})

		deleted, err := server.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
		require.Error(t, err, "a delete without an applied-index receipt must not be acknowledged")
		require.False(t, deleted.GetSuccess())

		read, err := server.RawGet(ctx, &pb.RawGetRequest{Key: key})
		require.NoError(t, err)
		require.True(t, read.GetExists())
		require.Equal(t, []byte("10"), read.GetValue())
	}
}

func TestRawMutationsReturnAppliedIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("jepsen-grpc/raw/79")

	// Use indexes with low bits that would be lost by narrowing or float conversion.
	putReceipt := kv.CoordinateResponse{CommitIndex: 1<<53 + 17, CommitTS: 1001}
	putServer := NewGRPCServer(st, &rawReceiptCoordinator{receipt: putReceipt})
	put, err := putServer.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("11")})
	require.NoError(t, err)
	require.True(t, put.GetSuccess())
	require.Equal(t, putReceipt.CommitIndex, put.GetCommitIndex())

	deleteReceipt := kv.CoordinateResponse{CommitIndex: 1<<53 + 23, CommitTS: 1002}
	deleteServer := NewGRPCServer(st, &rawReceiptCoordinator{receipt: deleteReceipt})
	deleted, err := deleteServer.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
	require.NoError(t, err)
	require.True(t, deleted.GetSuccess())
	require.Equal(t, deleteReceipt.CommitIndex, deleted.GetCommitIndex())
}
