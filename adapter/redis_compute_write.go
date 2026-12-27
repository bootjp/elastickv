package adapter

import (
	"context"
	"io"
	"strings"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RedisComputeClient has no local storage or command forwarding capability.
// A nil Write preserves the original read-only endpoint.
type RedisComputeClient struct {
	Read  pb.ComputeReadClient
	Write pb.ComputeWriteClient
}

// Command returns the RESP2 reply and whether the caller must close the
// session before reading another command, including one already buffered.
func (c RedisComputeClient) Command(ctx context.Context, args [][]byte) (reply []byte, closeSession bool) {
	if c.Write == nil || len(args) == 0 {
		return RedisComputeCommand(ctx, c.Read, args), false
	}
	name := strings.ToUpper(string(args[0]))
	switch name {
	case cmdGet:
		return RedisComputeCommand(ctx, c.Read, args), false
	case cmdSet, cmdSetNX, cmdSetEx, cmdGetDel, cmdIncr, cmdDel:
	default:
		return redcon.AppendError(nil, "ERR unsupported compute command"), false
	}
	if invalid := invalidComputeWrite(name, args); invalid != nil {
		return invalid, false
	}
	return c.write(ctx, name, args)
}

func invalidComputeWrite(name string, args [][]byte) []byte {
	if err := validateRedisArity(redcon.Command{Args: args}); err != nil {
		return redcon.AppendError(nil, err.Error())
	}
	if name == cmdDel && len(args) != redisCommandKeyArgCount {
		return redcon.AppendError(nil, "ERR only single-key DEL is supported")
	}
	if len(args[1]) > ComputeMaxKeyBytes {
		return redcon.AppendError(nil, "ERR key too long")
	}
	value := computeSetValue(name, args)
	if len(value) > ComputeMaxValueBytes {
		return redcon.AppendError(nil, "ERR value too long")
	}
	// Neither a short key nor a short value increases the option budget.
	// SETEX places its seconds before the value.
	commandBytes := len(args[0])
	for _, part := range args[2:] {
		commandBytes += len(part)
	}
	if commandBytes-len(value) > ComputeMaxCommandBytes {
		return redcon.AppendError(nil, "ERR command and options too long")
	}
	return nil
}

func (c RedisComputeClient) write(ctx context.Context, name string, args [][]byte) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(ctx, ComputeTimeout)
	defer cancel()
	stream, err := c.Write.Mutate(ctx)
	if err != nil {
		return computeWriteStartError(err), false
	}
	plan := redisWritePlan(args[1])
	projection, err := requestComputeProjection(stream, plan)
	if err != nil {
		return computeWriteStartError(err), false
	}
	data, ok := validateProjection(plan, projection)
	if !ok {
		return redcon.AppendError(nil, "ERR incompatible storage response"), false
	}
	ctx = context.WithValue(ctx, redisExpiryInstantKey{}, time.UnixMilli(projection.UnixMillis))
	decision := data.decide(ctx, name, args)
	return decision.submit(stream)
}

func requestComputeProjection(stream pb.ComputeWrite_MutateClient, plan *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error) {
	err := stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Project{Project: plan}})
	// A service missing on an older storage host can report EOF on Send.
	// Recv carries the authoritative status.
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, errors.WithStack(err)
	}
	frame, err := stream.Recv()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if frame.GetProjection() == nil || len(frame.ProtoReflect().GetUnknown()) != 0 {
		return nil, grpcStatusError(codes.FailedPrecondition, "invalid projection frame")
	}
	return frame.GetProjection(), nil
}

func computeWriteStartError(err error) []byte {
	code := status.Code(err)
	if code == codes.Unimplemented || code == codes.FailedPrecondition || code == codes.PermissionDenied || code == codes.Unauthenticated || code == codes.OutOfRange {
		return computeErrorReply(err)
	}
	return computeWriteNotApplied()
}

func computeWriteNotApplied() []byte { return redcon.AppendError(nil, "TRYAGAIN write not applied") }

type redisDecision struct {
	decision *pb.ComputeDecision
	reply    []byte
}

func (d redisDecision) submit(stream pb.ComputeWrite_MutateClient) ([]byte, bool) {
	outcome := d.receipt(stream)
	mutating := d.decision.Kind != pb.ComputeDecision_KEEP
	switch {
	case outcome == pb.ComputeWriteResponse_KEPT && !mutating, outcome == pb.ComputeWriteResponse_COMMITTED && mutating:
		return d.reply, false
	case outcome == pb.ComputeWriteResponse_LIMIT_EXCEEDED:
		return redcon.AppendError(nil, "ERR storage cleanup limit exceeded"), false
	case outcome == pb.ComputeWriteResponse_REJECTED, !mutating:
		return computeWriteNotApplied(), false
	default:
		return redcon.AppendError(nil, "UNKNOWN write outcome, reconcile before retrying"), true
	}
}

// Once Send is attempted, neither a transport error nor a partial receipt
// establishes a noncommit. In particular, do not replay INCR or GETDEL.
func (d redisDecision) receipt(stream pb.ComputeWrite_MutateClient) pb.ComputeWriteResponse_Outcome {
	if err := stream.Send(&pb.ComputeWriteRequest{Frame: &pb.ComputeWriteRequest_Decision{Decision: d.decision}}); err != nil {
		return pb.ComputeWriteResponse_UNKNOWN
	}
	if err := stream.CloseSend(); err != nil {
		return pb.ComputeWriteResponse_UNKNOWN
	}
	frame, err := stream.Recv()
	if err != nil || frame == nil || len(frame.ProtoReflect().GetUnknown()) != 0 {
		return pb.ComputeWriteResponse_UNKNOWN
	}
	if _, err = stream.Recv(); !errors.Is(err, io.EOF) {
		return pb.ComputeWriteResponse_UNKNOWN
	}
	return frame.GetOutcome()
}
