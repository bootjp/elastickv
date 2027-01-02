package kv

import (
	"context"
	"strconv"

	internalutil "github.com/bootjp/elastickv/internal"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	rawReadBudgetHeader     = "x-elastickv-read-budget"
	rawReadRemainingTrailer = "x-elastickv-read-remaining"
	// Allow room for protobuf framing, including up to 1024 scan rows.
	rawReadMessageOverhead = 64 << 10
)

// ErrReadBudgetUnsupported means that a peer could not account for its reads.
var ErrReadBudgetUnsupported = errors.New("peer did not acknowledge read byte budget")

func parseRawReadBytes(values []string, limit int) (int, bool) {
	if len(values) != 1 {
		return 0, false
	}
	n, err := strconv.ParseUint(values[0], 10, 31)
	return int(n), err == nil && int(n) <= limit
}

// BeginRawReadBudget propagates a caller's remaining allowance to this hop.
// Ordinary RawKV reads do not opt in and keep their existing behavior.
func BeginRawReadBudget(ctx context.Context) (context.Context, error) {
	values := metadata.ValueFromIncomingContext(ctx, rawReadBudgetHeader)
	if len(values) == 0 {
		return ctx, nil
	}
	n, ok := parseRawReadBytes(values, internalutil.GRPCMaxMessageBytes)
	if !ok {
		return ctx, errors.WithStack(status.Error(codes.InvalidArgument, "invalid read byte budget"))
	}
	return store.WithReadByteBudget(ctx, n), nil
}

// FinishRawReadBudget also accounts for discarded rows and failed attempts.
func FinishRawReadBudget(ctx context.Context, err error) error {
	b := store.ReadBudgetFromContext(ctx)
	if b == nil {
		return err
	}
	trailer := metadata.Pairs(rawReadRemainingTrailer, strconv.Itoa(b.Remaining()))
	if trailerErr := grpc.SetTrailer(ctx, trailer); trailerErr != nil && err == nil {
		return errors.WithStack(trailerErr)
	}
	switch {
	case errors.Is(err, store.ErrReadBudgetExceeded):
		return errors.WithStack(status.Error(codes.OutOfRange, "read byte budget exceeded"))
	case errors.Is(err, ErrReadBudgetUnsupported):
		return errors.WithStack(status.Error(codes.FailedPrecondition, ErrReadBudgetUnsupported.Error()))
	default:
		return err
	}
}

func callRawRead[Q, R any](ctx context.Context, req *Q, call func(context.Context, *Q, ...grpc.CallOption) (*R, error)) (*R, error) {
	b := store.ReadBudgetFromContext(ctx)
	if b == nil {
		reply, err := call(ctx, req)
		return reply, errors.WithStack(err)
	}
	offered := min(b.Remaining(), internalutil.GRPCMaxMessageBytes)
	ctx = metadata.AppendToOutgoingContext(ctx, rawReadBudgetHeader, strconv.Itoa(offered))
	var trailer metadata.MD
	recv := min(offered+rawReadMessageOverhead, internalutil.GRPCMaxMessageBytes)
	reply, err := call(ctx, req, grpc.Trailer(&trailer), grpc.MaxCallRecvMsgSize(recv))
	left, ok := parseRawReadBytes(trailer.Get(rawReadRemainingTrailer), offered)
	// With no accounting on a failed call, a retry cannot reuse its allowance.
	if !ok {
		left = 0
	}
	if chargeErr := b.Reserve(offered - left); chargeErr != nil {
		return nil, errors.WithStack(chargeErr)
	}
	if status.Code(err) == codes.OutOfRange {
		return nil, store.ErrReadBudgetExceeded
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !ok || rawReadPayloadBytes(reply) > offered-left {
		return nil, ErrReadBudgetUnsupported
	}
	return reply, nil
}

func rawReadPayloadBytes(reply any) int {
	switch r := reply.(type) {
	case *pb.RawGetResponse:
		return len(r.GetValue())
	case *pb.RawLatestCommitTSResponse:
		// Presence and commit proofs carry no user values. Charge the
		// peer's actual work, including any generation rows it read.
		return 0
	case *pb.RawScanAtResponse:
		n := 0
		for _, row := range r.GetKv() {
			n += len(row.GetKey()) + len(row.GetValue())
		}
		return n
	default:
		return internalutil.GRPCMaxMessageBytes + 1
	}
}
