package adapter

import (
	"context"
	"io"
	"time"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

const (
	maxComputeWrites = 16
	// gRPC rounds its relative timeout up when encoding the deadline.
	computeDeadlineSlack = 100 * time.Millisecond
)

type computeWriteServer struct {
	pb.UnimplementedComputeWriteServer
	computeAccess
	blocked func() bool
}

// NewComputeWriteServer grants one authenticated pool writes to its reserved
// layout. Register it only on the separately authorized compute listener.
func NewComputeWriteServer(policy ComputeReadPolicy, st *kv.ShardStore, coord kv.Coordinator, tracker *kv.ActiveTimestampTracker, admission RequestAdmission, blocked func() bool) pb.ComputeWriteServer {
	return &computeWriteServer{computeAccess: computeAccess{
		policy: policy, store: st, coord: coord, tracker: tracker, admission: admission, slots: make(chan struct{}, maxComputeWrites),
	}, blocked: blocked}
}

// A child context alone cannot interrupt a blocked transport Send or Recv.
func boundedComputeStream(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && time.Until(deadline) <= ComputeTimeout+computeDeadlineSlack
}

func (s *computeWriteServer) Mutate(stream pb.ComputeWrite_MutateServer) error {
	ctx := stream.Context()
	if s.blocked == nil || s.blocked() {
		return grpcStatusError(codes.Unavailable, "storage unavailable")
	}
	if !boundedComputeStream(ctx) {
		return grpcStatusError(codes.InvalidArgument, "bounded compute deadline required")
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return grpcStatusError(codes.ResourceExhausted, "compute writes busy")
	}
	first, err := stream.Recv()
	if err != nil || first.GetProject() == nil || len(first.ProtoReflect().GetUnknown()) != 0 {
		return grpcStatusError(codes.InvalidArgument, "compute projection required")
	}
	plan := first.GetProject()
	if err := s.policy.authorizeLayout(plan, redisWritePlan); err != nil {
		return err
	}
	return s.transact(ctx, stream, plan)
}

func (s *computeWriteServer) transact(ctx context.Context, stream pb.ComputeWrite_MutateServer, plan *pb.ComputeReadRequest) error {
	var outcome pb.ComputeWriteResponse_Outcome
	err := withRedisRequestOwnership(ctx, s.admission, func(owned context.Context) error {
		if s.blocked() {
			return kv.ErrReadSnapshotScope
		}
		return s.withProjection(owned, plan, func(active context.Context, snap computeSnapshot, reply *pb.ComputeReadResponse) error {
			frame := &pb.ComputeWriteResponse{Frame: &pb.ComputeWriteResponse_Projection{Projection: reply}}
			if proto.Size(frame) > ComputeMaxReplyBytes {
				return errComputeLimit
			}
			if err := stream.Send(frame); err != nil {
				return errors.WithStack(err)
			}
			d, err := receiveComputeDecision(stream)
			if err != nil {
				return err
			}
			outcome = s.apply(active, snap, plan.Owner, d, projectedCollection(plan, reply))
			return nil
		})
	})
	// The admission owner must finish successfully before any positive receipt.
	// A lost status after submission is ambiguous to the caller.
	if err := computeProjectionError(ctx, err); err != nil {
		return err
	}
	if s.blocked() {
		return grpcStatusError(codes.Unavailable, "storage unavailable")
	}
	return errors.WithStack(stream.Send(&pb.ComputeWriteResponse{Frame: &pb.ComputeWriteResponse_Outcome_{Outcome: outcome}}))
}

func receiveComputeDecision(stream pb.ComputeWrite_MutateServer) (*pb.ComputeDecision, error) {
	frame, err := stream.Recv()
	if err != nil || frame.GetDecision() == nil || len(frame.ProtoReflect().GetUnknown()) != 0 {
		return nil, kv.ErrReadSnapshotScope
	}
	if _, err = stream.Recv(); !errors.Is(err, io.EOF) {
		return nil, kv.ErrReadSnapshotScope
	}
	return frame.GetDecision(), nil
}

func (s *computeWriteServer) apply(ctx context.Context, snap computeSnapshot, key []byte, d *pb.ComputeDecision, points redisProjection) pb.ComputeWriteResponse_Outcome {
	if !validComputeDecision(d) || s.blocked() || ctx.Err() != nil {
		return pb.ComputeWriteResponse_REJECTED
	}
	if d.Kind == pb.ComputeDecision_KEEP {
		if snap.timed.ValidateAllGroups(ctx) != nil || s.store.ReadFenceRouteVersion() != snap.version {
			return pb.ComputeWriteResponse_REJECTED
		}
		return pb.ComputeWriteResponse_KEPT
	}
	return s.commit(ctx, snap, key, d, points)
}

func (s *computeWriteServer) commit(ctx context.Context, snap computeSnapshot, key []byte, d *pb.ComputeDecision, points redisProjection) pb.ComputeWriteResponse_Outcome {
	change := redisComputeMutation(key, d)
	if points != nil {
		if err := snap.clearCollection(ctx, key, &change, points); err != nil {
			if errors.IsAny(err, errComputeLimit, store.ErrReadBudgetExceeded) {
				return pb.ComputeWriteResponse_LIMIT_EXCEEDED
			}
			return pb.ComputeWriteResponse_REJECTED
		}
	}
	if s.blocked() {
		return pb.ComputeWriteResponse_REJECTED
	}
	_, err := snap.timed.DispatchOnePhase(ctx, change)
	switch {
	case err == nil:
		return pb.ComputeWriteResponse_COMMITTED
	case errors.Is(err, kv.ErrTimedMutationNotSubmitted), kv.IsCertifiedOnePhaseConflict(err):
		return pb.ComputeWriteResponse_REJECTED
	default:
		return pb.ComputeWriteResponse_UNKNOWN
	}
}
