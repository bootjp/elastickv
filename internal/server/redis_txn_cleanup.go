package server

import (
	"context"
	"os"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type redisTxnCleanupServer struct {
	pb.UnimplementedRedisTxnCleanupServer
	maintenance *kv.LegacyRedisFenceMaintenance
	coordinator kv.Coordinator
}

func registerRedisTxnCleanup(gs grpc.ServiceRegistrar, runtimes []*clusterbootstrap.GroupRuntime,
	rt *clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup, defaultGroup uint64, token string, coord kv.Coordinator,
) {
	const enabled = "true"
	if token == "" || os.Getenv("ELASTICKV_REDIS_TXN_CLEANUP") != enabled || len(runtimes) != 1 ||
		len(groups) != 1 || rt.Spec.ID != defaultGroup || rt.BootstrapDomain != nil {
		return
	}
	maintenance := kv.NewLegacyRedisFenceMaintenance(rt.StateMachine, groups[defaultGroup])
	if maintenance != nil && maintenance.GroupID() == defaultGroup {
		pb.RegisterRedisTxnCleanupServer(gs, &redisTxnCleanupServer{maintenance: maintenance, coordinator: coord})
	}
}

func (s *redisTxnCleanupServer) Inspect(ctx context.Context, req *pb.InspectRedisTxnCleanupRequest) (*pb.RedisTxnCleanupPlan, error) {
	if req.GetGroupId() != s.maintenance.GroupID() {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "wrong Redis transaction cleanup group"))
	}
	plan, err := s.maintenance.InspectRedisTxnCleanup(ctx, req.GetKeys(), req.GetScope())
	return plan, redisTxnCleanupRPCError(err)
}

func (s *redisTxnCleanupServer) Apply(ctx context.Context, plan *pb.RedisTxnCleanupPlan) (*pb.RedisTxnCleanupResult, error) {
	count, err := s.maintenance.ApplyRedisTxnCleanup(ctx, s.coordinator, plan)
	if err != nil {
		return nil, redisTxnCleanupRPCError(err)
	}
	return &pb.RedisTxnCleanupResult{RemovedPairs: count}, nil
}

func redisTxnCleanupRPCError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, kv.ErrRedisTxnCleanupRejected) {
		return errors.WithStack(status.Error(codes.FailedPrecondition, "Redis transaction cleanup evidence changed or admission failed"))
	}
	return legacyRedisFenceRPCError(err)
}
