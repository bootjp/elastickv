package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestRawReadBudgetOldPeer(t *testing.T) {
	t.Parallel()
	addr := startRawKVServer(t, &fakeRawKVServer{getResp: &pb.RawGetResponse{Exists: true, Value: []byte("abc")}})
	conn := grpctest.Dial(t, addr)
	req := &pb.RawGetRequest{Key: []byte("a"), Ts: 1}
	ctx := store.WithReadByteBudget(t.Context(), 10)
	_, err := readRawPoint(ctx, conn, req)
	require.ErrorIs(t, err, ErrReadBudgetUnsupported)
	client := pb.NewRawKVClient(conn)
	_, err = readRawScanPages(ctx, client, &pb.RawScanAtRequest{Limit: 2})
	require.ErrorIs(t, err, ErrReadBudgetUnsupported)

	got, err := readRawPoint(t.Context(), conn, req)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got.Value))
	_, err = readRawScanPages(t.Context(), client, &pb.RawScanAtRequest{Limit: 2})
	require.NoError(t, err)
}

func TestRawReadBudgetHeader(t *testing.T) {
	t.Parallel()
	for _, values := range [][]string{{"1", "2"}, {"-1"}, {"7a"}, {"67108865"}, {""}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{rawReadBudgetHeader: values})
		_, err := BeginRawReadBudget(ctx)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

type budgetPagePeer struct {
	pb.UnimplementedRawKVServer
	firstAck []string
}

func (p *budgetPagePeer) RawScanAt(ctx context.Context, req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
	first := len(req.GetStartKey()) == 0
	key, offered, ack := "b", 4, []string{"1"}
	if first {
		key, offered, ack = "a", 8, p.firstAck
	}
	ctx, err := BeginRawReadBudget(ctx)
	if err != nil {
		return nil, err
	}
	if b := store.ReadBudgetFromContext(ctx); b == nil || b.Remaining() != offered {
		return nil, status.Error(codes.InvalidArgument, "wrong page allowance")
	}
	if err := grpc.SetTrailer(ctx, metadata.MD{rawReadRemainingTrailer: ack}); err != nil {
		return nil, err
	}
	return &pb.RawScanAtResponse{Kv: []*pb.RawKVPair{{Key: []byte(key), Value: []byte("12")}}, HasNext: &first}, nil
}

func TestRawReadBudgetPageAccounting(t *testing.T) {
	t.Parallel()
	for _, ack := range [][]string{{"4"}, {"9"}, {"6"}, {"-1"}, {"x"}, {"4", "4"}} {
		client := pb.NewRawKVClient(grpctest.Dial(t, startRawKVServer(t, &budgetPagePeer{firstAck: ack})))
		ctx := store.WithReadByteBudget(t.Context(), 8)
		resp, err := readRawScanPages(ctx, client, &pb.RawScanAtRequest{Limit: 2})
		if len(ack) == 1 && ack[0] == "4" {
			require.NoError(t, err)
			require.Len(t, resp.GetKv(), 2)
			require.Equal(t, 1, store.ReadBudgetFromContext(ctx).Remaining())
			continue
		}
		require.ErrorIs(t, err, ErrReadBudgetUnsupported)
		require.Nil(t, resp)
	}
}
