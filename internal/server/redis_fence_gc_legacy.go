package server

import (
	"context"
	"crypto/sha256"
	"os"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const legacyRedisFenceGCEnv = "ELASTICKV_LEGACY_REDIS_FENCE_GC"

type legacyRedisFenceGCServer struct {
	pb.UnimplementedLegacyRedisFenceGCServer
	maintenance *kv.LegacyRedisFenceMaintenance
}

func registerLegacyRedisFenceGC(gs grpc.ServiceRegistrar, runtimes []*clusterbootstrap.GroupRuntime,
	rt *clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup, defaultGroup uint64, token string,
) {
	if token == "" || os.Getenv(legacyRedisFenceGCEnv) != "true" || len(runtimes) != 1 ||
		len(groups) != 1 || rt.Spec.ID != defaultGroup || rt.BootstrapDomain != nil {
		return
	}
	maintenance := kv.NewLegacyRedisFenceMaintenance(rt.StateMachine, groups[defaultGroup])
	if maintenance != nil && maintenance.GroupID() == defaultGroup {
		pb.RegisterLegacyRedisFenceGCServer(gs, &legacyRedisFenceGCServer{maintenance: maintenance})
	}
}

func (s *legacyRedisFenceGCServer) candidateBatch(group uint64, versions []*pb.LegacyRedisFenceVersion) ([]store.RedisFenceRetirement, error) {
	if group != s.maintenance.GroupID() || len(versions) > store.MaxLegacyRedisFenceBatch {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "wrong group or too many legacy fence candidates"))
	}
	candidates := make([]store.RedisFenceRetirement, 0, len(versions))
	for _, version := range versions {
		if len(version.GetKey()) > store.MaxLegacyRedisFenceKeyBytes {
			return nil, errors.WithStack(status.Error(codes.InvalidArgument, "oversized legacy fence candidate"))
		}
		candidates = append(candidates, store.RedisFenceRetirement{Key: version.GetKey(), CommitTS: version.GetCommitTs()})
	}
	return candidates, nil
}

func (s *legacyRedisFenceGCServer) Inspect(ctx context.Context, req *pb.InspectLegacyRedisFencesRequest) (*pb.InspectLegacyRedisFencesResponse, error) {
	candidates, err := s.candidateBatch(req.GetGroupId(), req.GetCandidates())
	if err != nil {
		return nil, err
	}
	observations, err := s.maintenance.Inspect(ctx, req.GetCaptureAppliedIndex(), req.GetCaptureThrough(), candidates)
	if err != nil {
		return nil, legacyRedisFenceRPCError(err)
	}
	out := &pb.InspectLegacyRedisFencesResponse{Observations: make([]*pb.LegacyRedisFenceObservation, 0, len(observations))}
	for _, obs := range observations {
		out.Observations = append(out.Observations, &pb.LegacyRedisFenceObservation{
			Disposition: pb.LegacyRedisFenceDisposition(obs.Verdict), CommitTs: obs.CommitTS,
		})
	}
	return out, nil
}

func (s *legacyRedisFenceGCServer) Apply(ctx context.Context, req *pb.ApplyLegacyRedisFencesRequest) (*pb.LegacyRedisFenceReceipt, error) {
	candidates, err := s.candidateBatch(req.GetGroupId(), req.GetCandidates())
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 || len(req.GetPlanSha256()) != sha256.Size || uint64(len(candidates)) != req.GetEnd()-req.GetStart() {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "invalid legacy fence plan batch"))
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "cannot encode legacy fence plan batch"))
	}
	batch := store.LegacyRedisFenceBatch{
		PlanID: [sha256.Size]byte(req.GetPlanSha256()), Digest: sha256.Sum256(wire),
		Start: req.GetStart(), End: req.GetEnd(), CaptureThrough: req.GetCaptureThrough(), Candidates: candidates,
	}
	if !batch.ValidCursor() {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "invalid legacy fence plan cursor"))
	}
	receipt, err := s.maintenance.Apply(ctx, req.GetCaptureAppliedIndex(), batch)
	if err != nil {
		return nil, legacyRedisFenceRPCError(err)
	}
	return legacyRedisFenceRPCReceipt(receipt), nil
}

func (s *legacyRedisFenceGCServer) Progress(ctx context.Context, req *pb.LegacyRedisFenceProgressRequest) (*pb.LegacyRedisFenceReceipt, error) {
	if req.GetGroupId() != s.maintenance.GroupID() || len(req.GetPlanSha256()) != sha256.Size {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "invalid legacy fence plan identity"))
	}
	receipt, err := s.maintenance.Progress(ctx, [sha256.Size]byte(req.GetPlanSha256()))
	if err != nil {
		return nil, legacyRedisFenceRPCError(err)
	}
	return legacyRedisFenceRPCReceipt(receipt), nil
}

func legacyRedisFenceRPCReceipt(receipt store.LegacyRedisFenceReceipt) *pb.LegacyRedisFenceReceipt {
	return &pb.LegacyRedisFenceReceipt{Next: receipt.Next, RequestSha256: receipt.Digest[:],
		Retired: receipt.Retired, Skipped: receipt.Skipped}
}

func legacyRedisFenceRPCError(err error) error {
	switch {
	case errors.Is(err, store.ErrInvalidRedisFenceGCBatch):
		return errors.WithStack(status.Error(codes.FailedPrecondition, "legacy fence plan cursor or version bound rejected"))
	case errors.Is(err, kv.ErrRedisFenceGCUnsafe):
		return errors.WithStack(status.Error(codes.FailedPrecondition, err.Error()))
	default:
		return errors.WithStack(status.Error(codes.Unavailable, "legacy fence GC could not confirm the request outcome or required Raft capability"))
	}
}
