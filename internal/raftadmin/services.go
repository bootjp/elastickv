package raftadmin

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// OperationalServices configures Raft administration and gRPC health reporting.
type OperationalServices struct {
	// LeaderServices share the overall health status, including the unnamed service.
	LeaderServices []string
	// StaticServices stay available on followers until shutdown.
	StaticServices []string
	Admin          ServerOptions
}

func RegisterOperationalServices(ctx context.Context, gs *grpc.Server, engine raftengine.Engine, opts OperationalServices) {
	if gs == nil {
		return
	}
	if ctx == nil {
		panic("raftadmin: RegisterOperationalServices requires non-nil context")
	}

	pb.RegisterRaftAdminServer(gs, NewServer(engine, opts.Admin))

	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(gs, healthSrv)
	go observeStaticServingHealth(ctx, healthSrv, opts.StaticServices)
	go observeLeaderHealth(ctx, engine, healthSrv, opts.LeaderServices, healthPollInterval())
}
