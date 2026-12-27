package server

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

// listenerFlags configures the client-facing protocol listeners (Redis,
// DynamoDB, S3, SQS) and the metrics and pprof endpoints. The node's own
// gRPC/Raft address (--address) belongs to the Raft topology, not here.
type listenerFlags struct {
	storageOnly           bool
	compute               computeFlags
	redisAddress          string
	redisLuaMaxIdleStates int
	dynamoAddress         string
	s3Address             string
	s3Region              string
	s3CredentialsFile     string
	s3PathStyleOnly       bool
	sqsAddress            string
	sqsPublicEndpoint     string
	sqsRegion             string
	sqsCredentialsFile    string
	metricsAddress        string
	metricsToken          string
	pprofAddress          string
	pprofToken            string
}

func (f *listenerFlags) register(fs *flag.FlagSet) {
	f.compute.register(fs)
	fs.BoolVar(&f.storageOnly, "storageOnly", false, "Serve KV over gRPC without Redis, DynamoDB, S3, SQS listeners or a FUSE mount")
	fs.StringVar(&f.redisAddress, redisAddressFlag, "localhost:6379", "TCP host+port for redis")
	fs.IntVar(&f.redisLuaMaxIdleStates, "redisLuaMaxIdleStates", adapter.DefaultLuaPoolMaxIdle, "Maximum number of idle *lua.LState instances retained by the Redis Lua VM pool. Each state holds ~200 KiB; lower values reduce steady-state memory at the cost of more allocations under burst, higher values absorb bursts at the cost of memory floor. Non-positive values clamp to the default.")
	fs.StringVar(&f.dynamoAddress, dynamoAddressFlag, "localhost:8000", "TCP host+port for DynamoDB-compatible API")
	fs.StringVar(&f.s3Address, "s3Address", "", "TCP host+port for S3-compatible API; empty to disable")
	fs.StringVar(&f.s3Region, "s3Region", "us-east-1", "S3 signing region")
	fs.StringVar(&f.s3CredentialsFile, "s3CredentialsFile", "", "Path to a JSON file containing static S3 credentials")
	fs.BoolVar(&f.s3PathStyleOnly, "s3PathStyleOnly", true, "Only accept path-style S3 requests")
	fs.StringVar(&f.sqsAddress, "sqsAddress", "", "TCP host+port for SQS-compatible API; empty to disable")
	fs.StringVar(&f.sqsPublicEndpoint, "sqsPublicEndpoint", "", "Public HTTP(S) origin used in SQS queue URLs behind a proxy; empty derives URLs from the request")
	fs.StringVar(&f.sqsRegion, "sqsRegion", "us-east-1", "SQS signing region")
	fs.StringVar(&f.sqsCredentialsFile, "sqsCredentialsFile", "", "Path to a JSON file containing static SQS credentials")
	fs.StringVar(&f.metricsAddress, "metricsAddress", "localhost:9090", "TCP host+port for Prometheus metrics")
	fs.StringVar(&f.metricsToken, "metricsToken", "", "Bearer token for Prometheus metrics; required for non-loopback metricsAddress")
	fs.StringVar(&f.pprofAddress, "pprofAddress", "", "Opt-in TCP host+port for pprof debug endpoints; disabled by default")
	fs.StringVar(&f.pprofToken, "pprofToken", "", "Bearer token for pprof; required for non-loopback pprofAddress")
}

func prepareRedisServer(ctx context.Context, lc *net.ListenConfig, redisAddr string, shardStore *kv.ShardStore, coordinate kv.Coordinator, leaderRedis map[string]string, relay *adapter.RedisPubSubRelay, metricsRegistry *monitoring.Registry, readTracker *kv.ActiveTimestampTracker, redisApplyObserver *adapter.RedisApplyObserver, luaPoolMaxIdle int, attemptGate func(context.Context, []byte) error, deltaCompactor *adapter.DeltaCompactor) (*adapter.RedisServer, net.Listener, error) {
	redisL, err := lc.Listen(ctx, "tcp", redisAddr)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to listen on %s", redisAddr)
	}
	redisOpts := []adapter.RedisServerOption{
		adapter.WithRedisRequestAdmission(clusterbootstrap.BootstrapRequestAdmissionForCoordinator(coordinate)),
		adapter.WithRedisActiveTimestampTracker(readTracker),
		adapter.WithRedisRequestObserver(metricsRegistry.RedisObserver()),
		adapter.WithLuaObserver(metricsRegistry.LuaObserver()),
		adapter.WithLuaFastPathObserver(metricsRegistry.LuaFastPathObserver()),
		adapter.WithLuaPoolMaxIdle(luaPoolMaxIdle),
		adapter.WithRedisApplyObserver(redisApplyObserver),
		adapter.WithRedisTxnAttemptCapabilityGate(attemptGate),
	}
	if deltaCompactor != nil {
		redisOpts = append(redisOpts, adapter.WithRedisCompactor(deltaCompactor))
	}
	if redisKeyIndexEnabled() {
		redisOpts = append(redisOpts, adapter.WithRedisKeyIndex())
	}
	redisServer := adapter.NewRedisServer(redisL, redisAddr, shardStore, coordinate, leaderRedis, relay, redisOpts...)
	if dialOptions := shardStore.InternalGRPCDialOptions(); dialOptions != nil {
		if err := redisServer.SetInternalGRPCDialOptions(dialOptions); err != nil {
			redisServer.Stop()
			_ = redisL.Close()
			return nil, nil, errors.WithStack(err)
		}
	}
	// Wire the bounded Lua VM pool into Prometheus. The metrics
	// (hits/misses/drops/idle/max_idle) are read at scrape time via
	// CounterFunc / GaugeFunc, so the EVAL hot path stays
	// observability-free. A registration error degrades observability
	// only — keep running and surface via slog so the operator can
	// notice on the next dashboard load rather than seeing a crash
	// loop here.
	if err := redisServer.RegisterLuaPoolMetrics(metricsRegistry.Registerer()); err != nil {
		slog.Warn("failed to register lua pool metrics; pool counters will be invisible in Prometheus", "err", err)
	}
	return redisServer, redisL, nil
}

func redisKeyIndexEnabled() bool {
	setting, present := os.LookupEnv("ELASTICKV_REDIS_KEY_INDEX")
	if !present {
		return true
	}
	enabled, _ := strconv.ParseBool(setting)
	return enabled
}

// The compactor owns background work on storage-only nodes too.
func runRedisServices(ctx context.Context, eg *errgroup.Group, redisServer *adapter.RedisServer, compactor *adapter.DeltaCompactor) {
	if compactor != nil {
		eg.Go(func() error { return compactor.Run(ctx) })
	}
	if redisServer == nil {
		return
	}
	eg.Go(func() error {
		defer redisServer.Stop()
		stop := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				redisServer.Stop()
			case <-stop:
			}
		}()
		err := redisServer.Run()
		close(stop)
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	})
}

func newDynamoDBServer(shardStore *kv.ShardStore, coordinate kv.Coordinator, leaderDynamo map[string]string, metricsRegistry *monitoring.Registry, readTracker *kv.ActiveTimestampTracker, attemptGate func(context.Context, []byte) error) *adapter.DynamoDBServer {
	return adapter.NewDynamoDBServer(
		nil,
		shardStore,
		coordinate,
		adapter.WithDynamoDBActiveTimestampTracker(readTracker),
		adapter.WithDynamoDBRequestObserver(metricsRegistry.DynamoDBObserver()),
		adapter.WithDynamoDBLeaderMap(leaderDynamo),
		adapter.WithDynamoDBRequestAdmission(clusterbootstrap.BootstrapRequestAdmissionForCoordinator(coordinate)),
		adapter.WithDynamoTxnAttemptCapabilityGate(attemptGate),
	)
}

func bindDynamoDBServer(ctx context.Context, lc *net.ListenConfig, dynamoAddr string, dynamoServer *adapter.DynamoDBServer) (net.Listener, error) {
	if dynamoServer == nil {
		return nil, errors.New("dynamodb server is not prepared")
	}
	dynamoL, err := lc.Listen(ctx, "tcp", dynamoAddr)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to listen on %s", dynamoAddr)
	}
	dynamoServer.SetListener(dynamoL)
	return dynamoL, nil
}

func runDynamoDBServer(ctx context.Context, eg *errgroup.Group, dynamoServer *adapter.DynamoDBServer) {
	eg.Go(func() error {
		defer dynamoServer.Stop()
		stop := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				dynamoServer.Stop()
			case <-stop:
			}
		}()
		err := dynamoServer.Run()
		close(stop)
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	})
}

func runPreparedPprofServer(ctx context.Context, eg *errgroup.Group, pprofServer *http.Server, pprofL net.Listener, pprofAddr string) {
	if pprofServer == nil || pprofL == nil {
		return
	}
	eg.Go(monitoring.PprofShutdownTask(ctx, pprofServer, pprofAddr))
	eg.Go(monitoring.PprofServeTask(pprofServer, pprofL, pprofAddr))
}

func runPreparedMetricsServer(ctx context.Context, eg *errgroup.Group, metricsServer *http.Server, metricsL net.Listener, metricsAddr string) {
	if metricsServer == nil || metricsL == nil {
		return
	}
	eg.Go(monitoring.MetricsShutdownTask(ctx, metricsServer, metricsAddr))
	eg.Go(monitoring.MetricsServeTask(metricsServer, metricsL, metricsAddr))
}
