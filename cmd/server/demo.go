package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/distribution/autosplit"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/noderuntime"
	internalraftadmin "github.com/bootjp/elastickv/internal/raftadmin"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/serverwiring"
	"github.com/bootjp/elastickv/keyviz"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

var (
	address        = flag.String("address", ":50051", "gRPC/Raft address")
	redisAddress   = flag.String("redisAddress", ":6379", "Redis address")
	dynamoAddress  = flag.String("dynamoAddress", ":8000", "DynamoDB-compatible API address")
	s3Address      = flag.String("s3Address", ":9000", "S3-compatible API address")
	s3Region       = flag.String("s3Region", demoS3Region, "S3 signing region")
	s3CredsFile    = flag.String("s3CredentialsFile", "", "Path to a JSON file containing static S3 credentials")
	s3PathStyle    = flag.Bool("s3PathStyleOnly", true, "Only accept path-style S3 requests")
	metricsAddress = flag.String("metricsAddress", "127.0.0.1:9090", "Prometheus metrics address")
	metricsToken   = flag.String("metricsToken", "", "Bearer token for Prometheus metrics; required for non-loopback metricsAddress")
	pprofAddress   = flag.String("pprofAddress", "", "Opt-in TCP host+port for pprof debug endpoints; disabled by default")
	pprofToken     = flag.String("pprofToken", "", "Bearer token for pprof; required for non-loopback pprofAddress")
	raftID         = flag.String("raftId", "", "Raft ID")
	raftDataDir    = flag.String("raftDataDir", "/var/lib/elastickv", "Raft data directory")
	raftBootstrap  = flag.Bool("raftBootstrap", false, "Bootstrap cluster")
	raftRedisMap   = flag.String("raftRedisMap", "", "Map of Raft address to Redis address (raftAddr=redisAddr,...)")
	raftS3Map      = flag.String("raftS3Map", "", "Map of Raft address to S3 address (raftAddr=s3Addr,...)")
	raftDynamoMap  = flag.String("raftDynamoMap", "", "Map of Raft address to DynamoDB address (raftAddr=dynamoAddr,...)")

	// The KeyViz and auto-split flag groups are shared with the server
	// binary through internal/serverwiring.
	keyVizFlags    = serverwiring.RegisterKeyVizFlags(flag.CommandLine)
	autoSplitFlags = serverwiring.RegisterAutoSplitFlags(flag.CommandLine)
)

const (
	kvParts             = 2
	defaultFileMode     = 0755
	raftObserveInterval = 5 * time.Second

	demoTickInterval   = 10 * time.Millisecond
	demoHeartbeatTick  = 1
	demoElectionTick   = 10
	demoMaxSizePerMsg  = 1 << 20
	demoMaxInflightMsg = 256
	demoS3Region       = "us-east-1"
)

func init() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))
}

type config struct {
	address        string
	redisAddress   string
	dynamoAddress  string
	s3Address      string
	s3Region       string
	s3CredsFile    string
	s3PathStyle    bool
	metricsAddress string
	metricsToken   string
	pprofAddress   string
	pprofToken     string
	raftID         string
	raftDataDir    string
	raftBootstrap  bool
	raftRedisMap   string
	raftS3Map      string
	raftDynamoMap  string
	// raftPeers, when non-empty, seeds the etcd raft factory with the
	// full cluster membership. Demo mode populates it for every node so
	// non-bootstrap nodes start with a known peer list instead of
	// failing with "no persisted peers and no peer list was supplied".
	raftPeers []raftengine.Server
}

func main() {
	flag.Parse()
	keyVizFlags.RecordExplicit(flag.CommandLine)

	eg, runCtx := errgroup.WithContext(context.Background())

	if *raftID != "" {
		// Single node mode
		cfg := config{
			address:        *address,
			redisAddress:   *redisAddress,
			dynamoAddress:  *dynamoAddress,
			s3Address:      *s3Address,
			s3Region:       *s3Region,
			s3CredsFile:    *s3CredsFile,
			s3PathStyle:    *s3PathStyle,
			metricsAddress: *metricsAddress,
			metricsToken:   *metricsToken,
			pprofAddress:   *pprofAddress,
			pprofToken:     *pprofToken,
			raftID:         *raftID,
			raftDataDir:    *raftDataDir,
			raftBootstrap:  *raftBootstrap,
			raftRedisMap:   *raftRedisMap,
			raftS3Map:      *raftS3Map,
			raftDynamoMap:  *raftDynamoMap,
		}
		if err := run(runCtx, eg, cfg); err != nil {
			logServerError(err)
			os.Exit(1)
		}
	} else {
		// Demo cluster mode (3 nodes)
		slog.Info("Starting demo cluster with 3 nodes...")
		demoMetricsToken := effectiveDemoMetricsToken(*metricsToken)
		demoPprofAddresses := []string{"127.0.0.1:6061", "127.0.0.1:6062", "127.0.0.1:6063"}
		if strings.TrimSpace(*pprofAddress) == "" {
			demoPprofAddresses = []string{"", "", ""}
		}
		nodes := []config{
			{
				address:        "127.0.0.1:50051",
				redisAddress:   "127.0.0.1:63791",
				dynamoAddress:  "127.0.0.1:63801",
				s3Address:      "127.0.0.1:63901",
				s3Region:       demoS3Region,
				s3PathStyle:    true,
				metricsAddress: "0.0.0.0:9091",
				metricsToken:   demoMetricsToken,
				pprofAddress:   demoPprofAddresses[0],
				raftID:         "n1",
				raftDataDir:    "", // In-memory
				raftBootstrap:  true,
			},
			{
				address:        "127.0.0.1:50052",
				redisAddress:   "127.0.0.1:63792",
				dynamoAddress:  "127.0.0.1:63802",
				s3Address:      "127.0.0.1:63902",
				s3Region:       demoS3Region,
				s3PathStyle:    true,
				metricsAddress: "0.0.0.0:9092",
				metricsToken:   demoMetricsToken,
				pprofAddress:   demoPprofAddresses[1],
				raftID:         "n2",
				raftDataDir:    "",
				raftBootstrap:  false,
			},
			{
				address:        "127.0.0.1:50053",
				redisAddress:   "127.0.0.1:63793",
				dynamoAddress:  "127.0.0.1:63803",
				s3Address:      "127.0.0.1:63903",
				s3Region:       demoS3Region,
				s3PathStyle:    true,
				metricsAddress: "0.0.0.0:9093",
				metricsToken:   demoMetricsToken,
				pprofAddress:   demoPprofAddresses[2],
				raftID:         "n3",
				raftDataDir:    "",
				raftBootstrap:  false,
			},
		}

		// Build raftRedisMap/raftS3Map/raftDynamoMap strings.
		var redisMapParts []string
		var s3MapParts []string
		var dynamoMapParts []string
		peers := make([]raftengine.Server, 0, len(nodes))
		for _, n := range nodes {
			redisMapParts = append(redisMapParts, n.address+"="+n.redisAddress)
			s3MapParts = append(s3MapParts, n.address+"="+n.s3Address)
			dynamoMapParts = append(dynamoMapParts, n.address+"="+n.dynamoAddress)
			peers = append(peers, raftengine.Server{
				Suffrage: "voter",
				ID:       n.raftID,
				Address:  n.address,
			})
		}
		raftRedisMapStr := strings.Join(redisMapParts, ",")
		raftS3MapStr := strings.Join(s3MapParts, ",")
		raftDynamoMapStr := strings.Join(dynamoMapParts, ",")

		for _, n := range nodes {
			n.raftRedisMap = raftRedisMapStr
			n.raftS3Map = raftS3MapStr
			n.raftDynamoMap = raftDynamoMapStr
			n.raftPeers = peers
			// etcd raft requires every member of a fresh cluster to
			// bootstrap with the same peer list. Override the per-node
			// raftBootstrap flag in demo mode so n2/n3 don't fail with
			// "no persisted peers and no peer list was supplied".
			n.raftBootstrap = true
			cfg := n // capture loop variable
			if err := run(runCtx, eg, cfg); err != nil {
				logServerError(err)
				os.Exit(1)
			}
		}

		// All three nodes were started with the same raftPeers list and
		// raftBootstrap=true above, so the etcd cluster is fully formed
		// at startup. joinCluster (AddVoter via raftadmin against
		// nodes[0]) is no longer needed and would actively misbehave
		// under etcd's randomised elections — nodes[0] is not guaranteed
		// to be leader, so the AddVoter RPC would either hit a follower
		// and be rejected, or add duplicates to an already-complete
		// configuration.
	}

	if err := eg.Wait(); err != nil {
		logServerError(err)
		os.Exit(1)
	}
}

func logServerError(err error) {
	if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelError) {
		logger.Error(err.Error())
	}
}

func effectiveDemoMetricsToken(token string) string {
	token = strings.TrimSpace(token)
	if token != "" {
		return token
	}
	return "demo-metrics-token"
}

// buildDemoKeyVizSampler builds the demo's sampler from the shared KeyViz
// and auto-split flags, exactly as the server binary does.
func buildDemoKeyVizSampler() *keyviz.MemSampler {
	return serverwiring.BuildSampler(keyVizFlags, autoSplitFlags)
}

type demoDistributionRuntime struct {
	engine       *distribution.Engine
	catalog      *distribution.CatalogStore
	server       *adapter.DistributionServer
	autoSplitCfg autosplit.SchedulerConfig
	reconciler   *autosplit.RouteReconciler
	sampler      *keyviz.MemSampler
}

func setupDemoDistributionRuntime(
	ctx context.Context,
	st store.MVCCStore,
	coordinator *kv.Coordinate,
	readTracker *kv.ActiveTimestampTracker,
	metricsRegistry *monitoring.Registry,
) (demoDistributionRuntime, error) {
	runtime := demoDistributionRuntime{
		engine:  distribution.NewEngineWithDefaultRoute(),
		catalog: distribution.NewCatalogStore(st),
	}
	if _, err := distribution.EnsureCatalogSnapshot(ctx, runtime.catalog, runtime.engine); err != nil {
		return demoDistributionRuntime{}, errors.WithStack(err)
	}
	runtime.server = adapter.NewDistributionServer(
		runtime.engine,
		runtime.catalog,
		adapter.WithDistributionCoordinator(coordinator),
		adapter.WithDistributionActiveTimestampTracker(readTracker),
	)
	var err error
	runtime.autoSplitCfg, err = autoSplitFlags.SchedulerConfig(coordinator, keyVizFlags)
	if err != nil {
		return demoDistributionRuntime{}, errors.Wrap(err, "configure auto-split")
	}
	if runtime.autoSplitCfg.CrossGroupEnabled {
		return demoDistributionRuntime{}, errors.New("--autoSplitCrossGroup requires the multi-group server")
	}
	runtime.autoSplitCfg.Observer = autosplit.NewPrometheusObserver(metricsRegistry.Registerer())
	runtime.sampler = buildDemoKeyVizSampler()
	serverwiring.SeedRoutes(runtime.sampler, runtime.engine)
	if runtime.sampler != nil {
		runtime.reconciler = autosplit.NewRouteReconciler(runtime.sampler)
		initialSnapshot, snapshotErr := runtime.catalog.Snapshot(ctx)
		if snapshotErr != nil {
			return demoDistributionRuntime{}, errors.Wrap(snapshotErr, "load initial catalog for keyviz reconciliation")
		}
		runtime.reconciler.Reconcile(initialSnapshot.Routes)
		runtime.autoSplitCfg.Reconciler = runtime.reconciler
	}
	coordinator.WithSamplerRouteResolver(runtime.sampler, demoSamplerRouteResolver(runtime.engine))
	return runtime, nil
}

func demoSamplerRouteResolver(engine *distribution.Engine) func([]byte) (uint64, bool) {
	return func(key []byte) (uint64, bool) {
		route, ok := engine.GetRoute(kv.RouteKey(key))
		return route.RouteID, ok && route.State == distribution.RouteStateActive
	}
}

// setupFSMStore creates and returns the MVCCStore for the Raft FSM.
// When raftDataDir is non-empty the store is persisted under that directory;
// otherwise a temporary directory is used and registered for cleanup on exit.
func setupFSMStore(raftDataDir string, cleanup *internalutil.CleanupStack) (store.MVCCStore, error) {
	if raftDataDir != "" {
		if err := os.MkdirAll(raftDataDir, defaultFileMode); err != nil {
			return nil, errors.WithStack(err)
		}
		st, err := store.NewPebbleStore(filepath.Join(raftDataDir, "fsm.db"))
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return st, nil
	}
	fsmDir, err := os.MkdirTemp("", "elastickv-fsm-*")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	cleanup.Add(func() { os.RemoveAll(fsmDir) })
	st, err := store.NewPebbleStore(fsmDir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return st, nil
}

func setupGRPC(ctx context.Context, engine raftengine.Engine, registerTransport func(grpc.ServiceRegistrar), st store.MVCCStore, coordinator *kv.Coordinate, distServer *adapter.DistributionServer, relay *adapter.RedisPubSubRelay, proposalObserver kv.ProposalObserver, capability kv.TTLInlineCapabilityReader) (*grpc.Server, *adapter.GRPCServer) {
	s := grpc.NewServer(internalutil.GRPCServerOptions()...)
	trx := kv.NewTransactionWithProposer(engine, kv.WithProposalObserver(proposalObserver), kv.WithTTLInlineCapabilityAdmission(capability))
	routedStore := kv.NewLeaderRoutedStore(st, coordinator)
	gs := adapter.NewGRPCServer(routedStore, coordinator, adapter.WithCloseStore())
	if registerTransport != nil {
		registerTransport(s)
	}
	pb.RegisterRawKVServer(s, gs)
	pb.RegisterTransactionalKVServer(s, gs)
	// Match the production wiring in main.internalTimestampOptions: the demo
	// auto-split scheduler runs only on the catalog/Raft leader and reads that
	// node's local sampler, so without this a write that entered through a
	// follower and was committed here via Internal.Forward never reaches the
	// evidence the scheduler splits on.
	pb.RegisterInternalServer(s, adapter.NewInternalWithEngine(
		trx, engine, coordinator.Clock(), relay,
		adapter.WithInternalForwardWriteObserver(coordinator.ObserveForwardedRequests),
	))
	pb.RegisterDistributionServer(s, distServer)
	attemptMembers := adapter.NewMigrationMembershipGate(nil, true,
		func(ctx context.Context, address string) error {
			return adapter.ProbeTxnAttemptCapabilityPeerWithDial(ctx, address)
		}, nil)
	internalraftadmin.RegisterOperationalServices(ctx, s, engine, internalraftadmin.OperationalServices{LeaderServices: []string{"RawKV"}, Admin: internalraftadmin.ServerOptions{Membership: attemptMembers}})
	return s, gs
}

func setupRedis(ctx context.Context, lc net.ListenConfig, st store.MVCCStore, coordinator *kv.Coordinate, engine raftengine.Engine, addr, redisAddr, raftRedisMapStr string, relay *adapter.RedisPubSubRelay, readTracker *kv.ActiveTimestampTracker, deltaCompactor *adapter.DeltaCompactor, applyObserver *adapter.RedisApplyObserver) (*adapter.RedisServer, error) {
	leaderRedis := make(map[string]string)
	if raftRedisMapStr != "" {
		parts := strings.SplitSeq(raftRedisMapStr, ",")
		for part := range parts {
			kv := strings.Split(part, "=")
			if len(kv) == kvParts {
				leaderRedis[kv[0]] = kv[1]
			}
		}
	}
	// Ensure self is in map (override if present)
	leaderRedis[addr] = redisAddr

	l, err := lc.Listen(ctx, "tcp", redisAddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	routedStore := kv.NewLeaderRoutedStore(st, coordinator)
	group := &kv.ShardGroup{Engine: engine, Store: st}
	return adapter.NewRedisServer(l, redisAddr, routedStore, coordinator, leaderRedis, relay,
		adapter.WithRedisActiveTimestampTracker(readTracker),
		adapter.WithRedisCompactor(deltaCompactor),
		adapter.WithRedisApplyObserver(applyObserver),
		adapter.WithRedisTxnAttemptCapabilityGate(func(ctx context.Context, _ []byte) error { return group.CheckTxnAttempt(ctx) }),
	), nil
}

func setupS3(
	ctx context.Context,
	lc net.ListenConfig,
	st store.MVCCStore,
	coordinator *kv.Coordinate,
	addr string,
	s3Addr string,
	raftS3MapStr string,
	region string,
	credentialsFile string,
	pathStyleOnly bool,
	readTracker *kv.ActiveTimestampTracker,
) (*adapter.S3Server, error) {
	if !pathStyleOnly {
		return nil, errors.New("virtual-hosted style S3 requests are not implemented")
	}
	if coordinator == nil {
		return nil, errors.New("coordinator must not be nil")
	}
	leaderS3 := make(map[string]string)
	if raftS3MapStr != "" {
		parts := strings.SplitSeq(raftS3MapStr, ",")
		for part := range parts {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			kv := strings.SplitN(part, "=", kvParts)
			if len(kv) != kvParts {
				slog.Warn("ignoring invalid raft-s3 map entry; expected format addr=s3addr", "entry", part)
				continue
			}
			leaderS3[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
		}
	}
	leaderS3[addr] = s3Addr

	l, err := lc.Listen(ctx, "tcp", s3Addr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	staticCreds, err := loadS3StaticCredentials(credentialsFile)
	if err != nil {
		_ = l.Close()
		return nil, err
	}
	routedStore := kv.NewLeaderRoutedStore(st, coordinator)
	return adapter.NewS3Server(
		l,
		s3Addr,
		routedStore,
		coordinator,
		leaderS3,
		adapter.WithS3Region(region),
		adapter.WithS3StaticCredentials(staticCreds),
		adapter.WithS3ActiveTimestampTracker(readTracker),
	), nil
}

func setupDynamo(ctx context.Context, lc net.ListenConfig, st store.MVCCStore, coordinator *kv.Coordinate, addr, dynamoAddr, raftDynamoMapStr string, observer monitoring.DynamoDBRequestObserver) (*adapter.DynamoDBServer, error) {
	leaderDynamo := make(map[string]string)
	if raftDynamoMapStr != "" {
		for part := range strings.SplitSeq(raftDynamoMapStr, ",") {
			pair := strings.SplitN(part, "=", kvParts)
			if len(pair) == kvParts {
				leaderDynamo[pair[0]] = pair[1]
			}
		}
	}
	leaderDynamo[addr] = dynamoAddr
	l, err := lc.Listen(ctx, "tcp", dynamoAddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	routedStore := kv.NewLeaderRoutedStore(st, coordinator)
	return adapter.NewDynamoDBServer(l, routedStore, coordinator,
		adapter.WithDynamoDBRequestObserver(observer),
		adapter.WithDynamoDBLeaderMap(leaderDynamo),
	), nil
}

// openRaftEngine creates the etcd-backed raft engine for a demo node. It
// resolves the data dir (using a temp dir when cfg.raftDataDir is empty),
// refuses to start on top of legacy hashicorp/raft state, and registers
// cleanup callbacks for the data dir, engine and factory resources.
func openRaftEngine(cfg config, fsm raftengine.StateMachine, registry *monitoring.Registry, cleanup *internalutil.CleanupStack) (*raftengine.FactoryResult, error) {
	factory := etcdraftengine.NewFactory(etcdraftengine.FactoryConfig{
		TickInterval:   demoTickInterval,
		HeartbeatTick:  demoHeartbeatTick,
		ElectionTick:   demoElectionTick,
		MaxSizePerMsg:  demoMaxSizePerMsg,
		MaxInflightMsg: demoMaxInflightMsg,
		PhaseObservers: registry.RaftPhases(),
	})

	raftDir := cfg.raftDataDir
	if raftDir == "" {
		tmp, err := os.MkdirTemp("", "elastickv-raft-*")
		if err != nil {
			return nil, errors.WithStack(err)
		}
		cleanup.Add(func() { os.RemoveAll(tmp) })
		raftDir = tmp
	} else if err := os.MkdirAll(raftDir, defaultFileMode); err != nil {
		return nil, errors.WithStack(err)
	}

	// Refuse to start on top of hashicorp/raft artifacts from a previous
	// deployment. The backend has been removed and silently overwriting
	// its state with etcd markers could commit to an incompatible engine
	// over committed data. Fail fast so operators have to migrate
	// explicitly.
	for _, legacy := range []string{"raft.db", "logs.dat", "stable.dat"} {
		if _, err := os.Stat(filepath.Join(raftDir, legacy)); err == nil {
			return nil, errors.WithStack(errors.Newf("legacy hashicorp/raft artifact %q found in %s; hashicorp backend has been removed, manual migration required", legacy, raftDir))
		} else if !os.IsNotExist(err) {
			return nil, errors.WithStack(err)
		}
	}

	result, err := factory.Create(raftengine.FactoryConfig{
		LocalID:      cfg.raftID,
		LocalAddress: cfg.address,
		DataDir:      raftDir,
		Peers:        cfg.raftPeers,
		Bootstrap:    cfg.raftBootstrap,
		StateMachine: fsm,
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	cleanup.Add(func() {
		_ = result.Engine.Close()
		if result.Close != nil {
			_ = result.Close()
		}
	})
	return result, nil
}

func run(ctx context.Context, eg *errgroup.Group, cfg config) error {
	var lc net.ListenConfig
	cleanup := internalutil.CleanupStack{}
	defer cleanup.Run()

	if err := prepareDemoRaftDataDir(cfg.raftDataDir); err != nil {
		return err
	}
	st, err := setupFSMStore(cfg.raftDataDir, &cleanup)
	if err != nil {
		return err
	}
	cleanup.Add(func() { st.Close() })
	hlc := kv.NewHLC()
	redisApplyObserver := adapter.NewRedisApplyObserver()
	fsm := newDemoFSM(st, hlc, redisApplyObserver)
	readTracker := kv.NewActiveTimestampTracker()

	metricsRegistry := monitoring.NewRegistry(cfg.raftID, cfg.address)
	result, err := openRaftEngine(cfg, fsm, metricsRegistry, &cleanup)
	if err != nil {
		return err
	}

	proposalObserver := metricsRegistry.RaftProposalObserver(1)
	engine := result.Engine
	capability, _ := fsm.(kv.TTLInlineCapabilityReader)
	trx := kv.NewTransactionWithProposer(engine, kv.WithProposalObserver(proposalObserver), kv.WithTTLInlineCapabilityAdmission(capability))
	coordinator := kv.NewCoordinatorWithEngine(trx, engine, kv.WithHLC(hlc))
	defer func() {
		// Release the leader-loss callback slot on the engine before
		// the process exits. The engine itself is closed elsewhere in
		// the shutdown path; both orderings are safe, but releasing
		// the closure here matches the symmetric construction order.
		_ = coordinator.Close()
	}()
	distributionRuntime, err := setupDemoDistributionRuntime(ctx, st, coordinator, readTracker, metricsRegistry)
	if err != nil {
		return err
	}
	distEngine := distributionRuntime.engine
	distCatalog := distributionRuntime.catalog
	distServer := distributionRuntime.server
	autoSplitCfg := distributionRuntime.autoSplitCfg
	autoSplitReconciler := distributionRuntime.reconciler
	sampler := distributionRuntime.sampler
	metricsRegistry.RaftObserver().Start(ctx, []monitoring.RaftRuntime{{
		GroupID:      1,
		StatusReader: engine,
		ConfigReader: engine,
	}}, raftObserveInterval)
	compactor := kv.NewFSMCompactor(
		[]kv.FSMCompactRuntime{{
			GroupID:      1,
			StatusReader: engine,
			Store:        st,
		}},
		kv.WithFSMCompactorActiveTimestampTracker(readTracker),
	)
	relay := adapter.NewRedisPubSubRelay()

	s, grpcSvc := setupGRPC(ctx, engine, result.RegisterTransport, st, coordinator, distServer, relay, proposalObserver, capability)

	grpcSock, err := lc.Listen(ctx, "tcp", cfg.address)
	if err != nil {
		return errors.WithStack(err)
	}
	cleanup.Add(func() {
		_ = grpcSock.Close()
	})

	deltaCompactor := adapter.NewDeltaCompactor(st, coordinator)

	rd, err := setupRedis(ctx, lc, st, coordinator, engine, cfg.address, cfg.redisAddress, cfg.raftRedisMap, relay, readTracker, deltaCompactor, redisApplyObserver)
	if err != nil {
		return err
	}
	cleanup.Add(rd.Stop)
	s3s, err := setupS3(ctx, lc, st, coordinator, cfg.address, cfg.s3Address, cfg.raftS3Map, cfg.s3Region, cfg.s3CredsFile, cfg.s3PathStyle, readTracker)
	if err != nil {
		return err
	}
	cleanup.Add(s3s.Stop)
	ds, err := setupDynamo(ctx, lc, st, coordinator, cfg.address, cfg.dynamoAddress, cfg.raftDynamoMap, metricsRegistry.DynamoDBObserver())
	if err != nil {
		return err
	}
	cleanup.Add(ds.Stop)
	metricsL, ms, pprofL, ps, err := setupObservabilityServers(ctx, lc, &cleanup, cfg, metricsRegistry.Handler())
	if err != nil {
		return err
	}

	eg.Go(func() error { coordinator.RunHLCLeaseRenewal(ctx); return nil })
	eg.Go(catalogWatcherTask(ctx, distCatalog, distEngine, func(snapshot distribution.CatalogSnapshot) {
		autoSplitReconciler.Reconcile(snapshot.Routes)
	}))
	serverwiring.StartFlusher(ctx, eg, sampler)
	serverwiring.StartScheduler(ctx, eg, distCatalog, distServer, coordinator, sampler, autoSplitCfg)
	attemptGroup := &kv.ShardGroup{Engine: engine, Store: st}
	eg.Go(func() error {
		return attemptGroup.RunTxnAttemptActivation(ctx, 1, nil, func(ctx context.Context, address string) error {
			return adapter.ProbeTxnAttemptCapabilityPeerWithDial(ctx, address)
		})
	})
	eg.Go(func() error { return compactor.Run(ctx) })
	eg.Go(func() error { return deltaCompactor.Run(ctx) })
	eg.Go(grpcShutdownTask(ctx, s, grpcSock, cfg.address, grpcSvc))
	eg.Go(grpcServeTask(s, grpcSock, cfg.address))
	eg.Go(redisShutdownTask(ctx, rd, cfg.redisAddress))
	eg.Go(redisServeTask(rd, cfg.redisAddress))
	eg.Go(s3ShutdownTask(ctx, s3s, cfg.s3Address))
	eg.Go(s3ServeTask(s3s, cfg.s3Address))
	eg.Go(dynamoShutdownTask(ctx, ds, cfg.dynamoAddress))
	eg.Go(dynamoServeTask(ds, cfg.dynamoAddress))
	eg.Go(monitoring.MetricsShutdownTask(ctx, ms, cfg.metricsAddress))
	eg.Go(monitoring.MetricsServeTask(ms, metricsL, cfg.metricsAddress))
	eg.Go(monitoring.PprofShutdownTask(ctx, ps, cfg.pprofAddress))
	eg.Go(monitoring.PprofServeTask(ps, pprofL, cfg.pprofAddress))

	cleanup.Release()
	return nil
}

func newDemoFSM(st store.MVCCStore, hlc *kv.HLC, observer kv.ApplyObserver) kv.FSM {
	// The direct single-group factory has no downgrade fence. Older binaries
	// may ignore its Raft-engine marker, so it must never activate M1b.
	return kv.NewKvFSMWithHLC(st, hlc, kv.WithApplyObserver(observer), kv.WithTTLInlineCapabilityDisabled())
}

func prepareDemoRaftDataDir(dir string) error {
	if dir == "" {
		return nil
	}
	return errors.Wrap(noderuntime.PrepareFreshRaftEngineMarkerFence(dir), "prepare fresh raft directory")
}

func setupObservabilityServers(ctx context.Context, lc net.ListenConfig, cleanup *internalutil.CleanupStack, cfg config, metricsHandler http.Handler) (metricsL net.Listener, ms *http.Server, pprofL net.Listener, ps *http.Server, err error) {
	ms, metricsL, _, err = serverwiring.PrepareMetricsServer(ctx, &lc, cfg.metricsAddress, cfg.metricsToken, metricsHandler)
	if err != nil {
		return
	}
	if metricsL != nil {
		cleanup.Add(func() { _ = metricsL.Close() })
	}
	ps, pprofL, _, err = serverwiring.PreparePprofServer(ctx, &lc, cfg.pprofAddress, cfg.pprofToken)
	if err != nil {
		return
	}
	if pprofL != nil {
		cleanup.Add(func() { _ = pprofL.Close() })
	}
	return
}

func catalogWatcherTask(
	ctx context.Context,
	distCatalog *distribution.CatalogStore,
	distEngine *distribution.Engine,
	observers ...distribution.CatalogSnapshotObserver,
) func() error {
	return func() error {
		var opts []distribution.CatalogWatcherOption
		if len(observers) > 0 {
			opts = append(opts, distribution.WithCatalogWatcherSnapshotObserver(func(snapshot distribution.CatalogSnapshot) {
				for _, observer := range observers {
					if observer != nil {
						observer(snapshot)
					}
				}
			}))
		}
		if err := distribution.RunCatalogWatcher(ctx, distCatalog, distEngine, slog.Default(), opts...); err != nil {
			return errors.Wrapf(err, "catalog watcher failed")
		}
		return nil
	}
}

func grpcShutdownTask(ctx context.Context, server *grpc.Server, listener net.Listener, address string, closer io.Closer) func() error {
	return func() error {
		<-ctx.Done()
		slog.Info("Shutting down gRPC server", "address", address, "reason", ctx.Err())
		server.GracefulStop()
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			slog.Error("Failed to close gRPC listener", "address", address, "err", err)
		}
		if closer != nil {
			if err := closer.Close(); err != nil {
				slog.Error("Failed to close gRPC service", "address", address, "err", err)
			}
		}
		return nil
	}
}

func grpcServeTask(server *grpc.Server, listener net.Listener, address string) func() error {
	return func() error {
		slog.Info("Starting gRPC server", "address", address)
		err := server.Serve(listener)
		if err == nil || errors.Is(err, grpc.ErrServerStopped) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	}
}

func redisShutdownTask(ctx context.Context, redisServer *adapter.RedisServer, address string) func() error {
	return func() error {
		<-ctx.Done()
		slog.Info("Shutting down Redis server", "address", address, "reason", ctx.Err())
		redisServer.Stop()
		return nil
	}
}

func redisServeTask(redisServer *adapter.RedisServer, address string) func() error {
	return func() error {
		slog.Info("Starting Redis server", "address", address)
		err := redisServer.Run()
		if err == nil || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	}
}

func dynamoShutdownTask(ctx context.Context, dynamoServer *adapter.DynamoDBServer, address string) func() error {
	return func() error {
		<-ctx.Done()
		slog.Info("Shutting down DynamoDB server", "address", address, "reason", ctx.Err())
		dynamoServer.Stop()
		return nil
	}
}

func dynamoServeTask(dynamoServer *adapter.DynamoDBServer, address string) func() error {
	return func() error {
		slog.Info("Starting DynamoDB server", "address", address)
		err := dynamoServer.Run()
		if err == nil || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	}
}

func s3ShutdownTask(ctx context.Context, s3Server *adapter.S3Server, address string) func() error {
	return func() error {
		<-ctx.Done()
		slog.Info("Shutting down S3 server", "address", address, "reason", ctx.Err())
		s3Server.Stop()
		return nil
	}
}

func s3ServeTask(s3Server *adapter.S3Server, address string) func() error {
	return func() error {
		slog.Info("Starting S3 server", "address", address)
		err := s3Server.Run()
		if err == nil || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	}
}

func loadS3StaticCredentials(path string) (map[string]string, error) {
	creds, err := serverwiring.LoadSigV4StaticCredentials(path, "s3")
	return creds, errors.WithStack(err)
}
