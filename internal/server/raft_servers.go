package server

import (
	"context"
	"log/slog"
	"net"
	"slices"
	"sync"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	internalraftadmin "github.com/bootjp/elastickv/internal/raftadmin"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/raftmembership"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func registerS3BlobFetchServer(
	registrar grpc.ServiceRegistrar,
	enabled bool,
	st store.MVCCStore,
	observer adapter.S3BlobOffloadObserver,
	clock *kv.HLC,
	pushBlocked func() bool,
) []string {
	if !enabled {
		return nil
	}
	pb.RegisterS3BlobFetchServer(registrar, adapter.NewS3BlobFetchServer(
		st,
		observer,
		adapter.WithS3BlobFetchClock(clock),
		adapter.WithS3BlobFetchPushBlocked(pushBlocked),
	))
	return []string{"S3BlobFetch"}
}

func raftGRPCServerOptions(adminGRPCOpts nodeauth.AdminGRPCInterceptors) []grpc.ServerOption {
	return raftGRPCServerOptionsWithBase(adminGRPCOpts, internalutil.GRPCServerOptions())
}

func raftGRPCServerOptionsWithBase(adminGRPCOpts nodeauth.AdminGRPCInterceptors, baseOpts []grpc.ServerOption) []grpc.ServerOption {
	// extraOptsCap reserves slots for the unary + stream admin
	// interceptor options appended below. Sized as a constant so the
	// magic-number linter does not complain.
	const extraOptsCap = 2
	opts := make([]grpc.ServerOption, 0, len(baseOpts)+extraOptsCap)
	opts = append(opts, baseOpts...)
	// Collapse all interceptors into a single ChainUnaryInterceptor /
	// ChainStreamInterceptor call so a future grpc.UnaryInterceptor
	// (single-interceptor) option added anywhere in this chain cannot
	// silently overwrite the admin auth gate — gRPC-Go keeps only the
	// last option of the same type.
	unary := append([]grpc.UnaryServerInterceptor{}, adminGRPCOpts.Unary...)
	unary = append(unary, adapter.NewMigrationCoverageUnaryGate(adminGRPCOpts.MigrationReady))
	opts = append(opts, grpc.ChainUnaryInterceptor(unary...))
	if len(adminGRPCOpts.Stream) > 0 {
		opts = append(opts, grpc.ChainStreamInterceptor(adminGRPCOpts.Stream...))
	}
	return opts
}

func raftRuntimeServerOptions(transport []grpc.ServerOption, auth nodeauth.AdminGRPCInterceptors) []grpc.ServerOption {
	if len(transport) == 0 {
		return raftGRPCServerOptions(auth)
	}
	return append(slices.Clone(transport), raftGRPCServerOptionsWithBase(auth, internalutil.GRPCApplicationServerOptions())...)
}

func newRaftRuntimeServer(ctx context.Context, rt *clusterbootstrap.GroupRuntime, runtimes []*clusterbootstrap.GroupRuntime, catalogGroup uint64,
	auth nodeauth.AdminGRPCInterceptors,
) *grpc.Server {
	options := raftRuntimeServerOptions(rt.TransportServerOptions, auth)
	if rt.Spec.ID == 0 || rt.Spec.ID != catalogGroup || rt.BootstrapDomain == nil || auth.MigrationToken == "" || auth.MigrationPeerAuthReady.Check(ctx) != nil {
		return grpc.NewServer(options...)
	}
	server := grpc.NewServer(append(options, adapter.MigrationV4CodecOption(true))...)
	registerProtectedV4Services(server, rt, runtimes, auth.MigrationToken)
	return server
}

// internalOptionsForGroup builds the Internal server options for one runtime.
//
// Group 0 runs TSOStateMachine, whose Apply halts on the KV tags
// TransactionManager.Commit emits, so a forwarded PUT reaching its Internal
// server would stop group-0 apply and all centralized timestamp issuance.
func protectedHistoryInternalOptions(rt *clusterbootstrap.GroupRuntime, token string) []adapter.InternalOption {
	network := rt.BootstrapNetwork
	if network == nil || network.Control == nil || token == "" {
		return nil
	}
	return []adapter.InternalOption{adapter.WithProtectedMVCCHistoryProbe(func(ctx context.Context, address string, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		return network.Control.ProbeMigrationHistory(ctx, rt.Spec.ID, address, token, req)
	})}
}

func startRaftServers(
	ctx context.Context,
	lc *net.ListenConfig,
	eg *errgroup.Group,
	runtimes []*clusterbootstrap.GroupRuntime,
	shardGroups map[uint64]*kv.ShardGroup,
	shardStore *kv.ShardStore,
	coordinate kv.Coordinator,
	distServer *adapter.DistributionServer,
	relay *adapter.RedisPubSubRelay,
	proposalObserverForGroup func(uint64) kv.ProposalObserver,
	adminServer *adapter.AdminServer,
	adminGRPCOpts nodeauth.AdminGRPCInterceptors,
	forwardDeps adminForwardServerDeps,
	confChangeInterceptor raftmembership.AddHook,
	encWiring encryptionwiring.WriteWiring,
	sqsPartitionResolver kv.PartitionResolver,
	routeEngine *distribution.Engine,
	readTracker *kv.ActiveTimestampTracker,
	encryptionCfg encryptionwiring.Flags,
	kekConfigured bool,
	defaultGroupID uint64,
	raftID string,
	readWatermarkAdvance bool,
	s3BlobObserver adapter.S3BlobOffloadObserver,
	s3BlobPushBlocked func() bool,
) error {
	forwardLogger := slog.Default().With(slog.String("component", "admin"))
	enableMutators := encryptionwiring.MutatorsEnabled(encryptionCfg, kekConfigured)
	encryptionCapabilityFanout := encryptionwiring.BuildCapabilityFanout(ctx, eg, clusterbootstrap.RuntimeCores(runtimes), clusterbootstrap.BootstrapRuntimeDialOptions(runtimes), enableMutators)
	monitorFanout, releaseMonitorConns := encryptionwiring.BuildStorageEnvelopeV2MonitorFanout(clusterbootstrap.RuntimeCores(runtimes), clusterbootstrap.BootstrapRuntimeDialOptions(runtimes), enableMutators)
	encryptionwiring.StartStorageEnvelopeV2CapabilityMonitor(ctx, eg, monitorFanout, releaseMonitorConns, encWiring)
	writerRegistry, err := encryptionwiring.AdminDefaultWriterRegistry(encryptionCfg.SidecarPath, shardGroups, defaultGroupID)
	if err != nil {
		return errors.WithStack(err)
	}
	defaultAdmin, err := encryptionwiring.AdminDefaultRuntimeOptions(clusterbootstrap.RuntimeCores(runtimes), shardGroups, defaultGroupID, enableMutators || writerRegistry != nil)
	if err != nil {
		return errors.WithStack(err)
	}
	encryptionAdminServer := encryptionwiring.NewAdminServer(
		etcdraftengine.DeriveNodeID(raftID),
		encryptionCfg.SidecarPath,
		enableMutators,
		defaultAdmin.Engine,
		encryptionCapabilityFanout,
		writerRegistry,
		defaultAdmin.LatestAppliedIndex,
		adapter.WithEncryptionAdminPostCutoverProposer(defaultAdmin.PostCutoverProposer),
		adapter.WithEncryptionAdminCutoverBarrier(encWiring.RaftEnvelope.Barrier()),
	)
	catalogGroup, _ := distribution.CatalogGroupID(routeEngine)
	for _, rt := range runtimes {
		auth := withReceiptCapabilities(adminGRPCOpts, clusterbootstrap.RuntimeCore(rt).SnapshotEngine(), rt.Spec.ID, raftID)
		gs := newRaftRuntimeServer(ctx, rt, runtimes, catalogGroup, auth)
		trx := forwardTransactionForGroup(rt, shardGroups, observerForGroup(proposalObserverForGroup, rt.Spec.ID))
		grpcSvc := adapter.NewGRPCServer(shardStore, coordinate, adapter.WithGRPCActiveTimestampTracker(readTracker))
		pb.RegisterRawKVServer(gs, grpcSvc)
		pb.RegisterTransactionalKVServer(gs, grpcSvc)
		internalOpts := internalServerOptions(coordinate, adminServer, proposerForGroup(rt, shardGroups), shardGroups[rt.Spec.ID], rt.Spec.ID)
		internalOpts = append(internalOpts, adapter.WithInternalCASForwardRouting(rt.Spec.ID, shardStore.CheckVersionCASForwardRoute))
		internalOpts = append(internalOpts, clusterbootstrap.BootstrapInternalPolicyOptions(rt, proposerForGroup(rt, shardGroups))...)
		internalOpts = append(internalOpts, ttlInlineInternalOptions(rt)...)
		internalOpts = append(internalOpts, protectedHistoryInternalOptions(rt, adminGRPCOpts.MigrationToken)...)
		internalOpts = append(internalOpts, dedicatedTimestampCutoverOptions(shardGroups)...)
		internalOpts = append(internalOpts, adapter.WithInternalMigrationOwnershipReady(func() bool {
			return adapter.MigrationOwnershipRuntimeReady(trx, shardStore, distServer, rt.Spec.ID, clusterbootstrap.RuntimeCore(rt).SnapshotEngine(), adminGRPCOpts.MigrationReady)
		}))
		internalOpts = append(internalOpts, migrationInternalProtocolOptions(trx, shardStore, distServer, rt)...)
		internalOpts = append(internalOpts, internalReadWatermarkOptions(readWatermarkAdvance, rt, shardGroups)...)
		staticServingServices := registerS3BlobFetchServer(
			gs,
			adminGRPCOpts.S3BlobFetchEnabled,
			rt.Store,
			s3BlobObserver,
			coordinate.Clock(),
			s3BlobPushBlocked,
		)
		pb.RegisterInternalServer(gs, adapter.NewInternalWithEngine(
			trx,
			rt.Engine,
			coordinate.Clock(),
			relay,
			append(internalOpts,
				adapter.WithInternalPrepareEvidenceToken(adminGRPCOpts.Token),
				adapter.WithInternalStore(rt.Store),
				adapter.WithInternalPrimaryCommitEvidence(shardStore),
				adapter.WithInternalMigrationProposer(proposerForGroup(rt, shardGroups)),
				adapter.WithInternalRouteEngine(routeEngine),
				adapter.WithInternalActiveTimestampTracker(readTracker),
				adapter.WithInternalMigrationExportRouting(rt.Spec.ID, sqsPartitionResolver),
				adapter.WithMVCCHistoryPeers(adminGRPCOpts.MigrationToken, clusterbootstrap.BootstrapRuntimeDialOptions(runtimes)),
				adapter.WithInternalMVCCLearnerCompletion(rt.StateMachine),
			)...,
		))
		pb.RegisterDistributionServer(gs, distServer)
		registerAdminServerIfPresent(gs, adminServer)
		registerLegacyRedisFenceGC(gs, runtimes, rt, shardGroups, defaultGroupID, adminGRPCOpts.Token)
		registerRedisTxnCleanup(gs, runtimes, rt, shardGroups, defaultGroupID, adminGRPCOpts.Token, coordinate)
		// full_node_id MUST be per-node-stable, not per-shard.
		// rt.spec.id is the Raft group id which every replica of
		// the same group shares; using it as full_node_id makes
		// every node return the same CapabilityReport value and
		// BootstrapEncryption's writer-batch uniqueness validation
		// (adapter/encryption_admin.go validateWriterBatchUniqueness)
		// rejects the bootstrap with "duplicate full_node_id".
		// Derive a per-node uint64 from --raftId via the canonical
		// FNV-1a hash already used by raftengine for peer ids
		// (etcd.DeriveNodeID), so every node in the cluster reports
		// a stable, distinct value. Codex r1 P1 on PR #760.
		// Stage 6B-2 mutator gate is resolved once above the
		// per-shard loop. The admin control-plane itself is scoped to
		// the default group: writer-registry rows are written there,
		// ResyncSidecar's freshness gate must verify that group's
		// leader, and all mutating admin RPCs must commit into the
		// same FSM whose registry GetSidecarState/ResyncSidecar read.
		encryptionwiring.RegisterAdminServer(gs, encryptionAdminServer)
		registerAdminForwardServer(gs, forwardDeps, forwardLogger)
		clusterbootstrap.RuntimeCore(rt).RegisterGRPC(gs)
		internalraftadmin.RegisterOperationalServices(ctx, gs, rt.Engine, internalraftadmin.OperationalServices{
			LeaderServices: []string{"RawKV"},
			StaticServices: staticServingServices,
			Admin: internalraftadmin.ServerOptions{
				VersionCASCapable: rt.VersionCASCapable,
				Membership:        migrationMembershipInterceptor(rt, shardStore, proposerForGroup(rt, shardGroups), adminGRPCOpts.MigrationToken, confChangeInterceptor),
			},
		})
		reflection.Register(gs)

		grpcSock, err := lc.Listen(ctx, "tcp", rt.Spec.Address)
		if err != nil {
			return errors.Wrapf(err, "failed to listen on %s", rt.Spec.Address)
		}
		srv := gs
		lis := grpcSock
		grpcService := grpcSvc
		eg.Go(func() error {
			var closeOnce sync.Once
			closeService := func() {
				closeOnce.Do(func() { _ = grpcService.Close() })
			}
			stop := make(chan struct{})
			go func() {
				select {
				case <-ctx.Done():
					stopGRPCServerBounded(ctx, srv, rt.Spec.Address)
					_ = lis.Close()
					closeService()
				case <-stop:
				}
			}()
			err := srv.Serve(lis)
			close(stop)
			closeService()
			if errors.Is(err, grpc.ErrServerStopped) || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return errors.WithStack(err)
		})
	}
	return nil
}

func internalReadWatermarkOptions(enabled bool, rt *clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup) []adapter.InternalOption {
	if !enabled {
		return nil
	}
	return []adapter.InternalOption{adapter.WithInternalReadWatermarkProposer(proposerForGroup(rt, groups))}
}

func internalServerOptions(
	coordinate kv.Coordinator,
	adminServer *adapter.AdminServer,
	proposer raftengine.Proposer,
	group *kv.ShardGroup,
	groupID uint64,
) []adapter.InternalOption {
	opts := internalTimestampOptions(coordinate)
	if adminServer != nil {
		opts = append(opts, adapter.WithInternalAdminProposer(proposer))
	}
	if group != nil && group.Store != nil {
		opts = append(opts, adapter.WithInternalLastCommitTimestamp(group.Store.LastCommitTS))
	}
	if groupID == noderuntime.DedicatedTSORaftGroupID {
		opts = append(opts, adapter.WithKVForwardRejected())
	}
	return opts
}

func registerAdminServerIfPresent(gs grpc.ServiceRegistrar, adminServer *adapter.AdminServer) {
	if adminServer == nil {
		return
	}
	pb.RegisterAdminServer(gs, adminServer)
}

func internalTimestampOptions(coordinate kv.Coordinator) []adapter.InternalOption {
	var opts []adapter.InternalOption
	if alloc, ok := kv.ConfiguredTimestampAllocatorThrough(coordinate); ok {
		opts = append(opts, adapter.WithInternalTimestampAllocator(alloc))
	}
	// Sharded deployments own a route table with migration write floors; the
	// single-group coordinator has none and its gate allows every write. The
	// value probed here is whatever main.go handed the adapters, which in the
	// production path is startupGatedCoordinator -- see the forwards on that
	// type, without which this probe silently finds nothing.
	if gate, ok := coordinate.(kv.MutationWriteGate); ok {
		opts = append(opts, adapter.WithInternalWriteGate(gate))
	}
	if observer, ok := coordinate.(interface{ ObserveForwardedRequests([]*pb.Request) }); ok {
		opts = append(opts, adapter.WithInternalForwardWriteObserver(observer.ObserveForwardedRequests))
	}
	return opts
}
