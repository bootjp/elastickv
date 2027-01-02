package server

import (
	"bytes"
	"context"
	"flag"
	"io"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func parseStorageFlags(t *testing.T, args ...string) *Flags {
	t.Helper()
	fs := flag.NewFlagSet("storage", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlags(fs)
	require.NoError(t, fs.Parse(append([]string{"--raftId=n1"}, args...)))
	f.RecordExplicitFlags(fs)
	return f
}

func TestStorageOnlyFlags(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"--storageOnly"},
		{"--redisAddress=", "--storageOnly=true", "--dynamoAddress=", "--s3Address=", "--sqsAddress="},
	} {
		f := parseStorageFlags(t, append(args, "--sqsFifoPartitionMap=q.fifo:1=1", "--healthAddress=127.0.0.1:8081")...)
		cfg, _, _, _, err := resolveValidatedRuntimeInputs(f)
		require.NoError(t, err)
		require.Empty(t, f.listeners.redisAddress)
		require.Empty(t, f.listeners.dynamoAddress)
		require.Empty(t, cfg.LeaderRedis)
		require.Empty(t, cfg.LeaderDynamo)
		require.Empty(t, cfg.LeaderS3)
		require.Empty(t, cfg.LeaderSQS)
		require.Contains(t, cfg.SQSFifoPartitionMap, "q.fifo")
		require.Equal(t, "127.0.0.1:8081", f.healthAddress)
		require.Equal(t, "localhost:9090", f.listeners.metricsAddress)
	}
	combined := parseStorageFlags(t, "--storageOnly=false")
	require.Equal(t, defaultFlags[listenerFlags](), combined.listeners)
	cfg, _, _, _, err := resolveValidatedRuntimeInputs(combined)
	require.NoError(t, err)
	require.Equal(t, "localhost:6379", cfg.LeaderRedis[combined.raft.address])
}

func TestStorageOnlyRejectsConflictingFlags(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, value string }{
		{"redisAddress", "localhost:6379"},
		{"dynamoAddress", "localhost:8000"},
		{"s3Address", "127.0.0.1:0"},
		{"sqsAddress", "127.0.0.1:0"},
		{"sqsPublicEndpoint", "https://example.com"},
		{"raftRedisMap", "a=b"},
		{"raftDynamoMap", "a=b"},
		{"raftS3Map", "a=b"},
		{"raftSqsMap", "a=b"},
		{"filesystemMount", "/mnt/fs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := parseStorageFlags(t, "--"+tc.name+"="+tc.value, "--storageOnly")
			_, _, _, _, err := resolveValidatedRuntimeInputs(f)
			require.ErrorContains(t, err, "--storageOnly")
			require.ErrorContains(t, err, "--"+tc.name)
		})
	}
}

// ListenConfig.Control catches accidental binds to ephemeral ports as well as
// the configured ports. Metrics and pprof are disabled for this assertion.
func TestStorageOnlyMaintenanceWithoutListeners(t *testing.T) {
	t.Setenv(redisDeltaCompactorEnabledEnvVar, "true")
	ctx, cancel := context.WithCancel(t.Context())
	eg, ctx := errgroup.WithContext(ctx)
	t.Cleanup(func() { cancel(); require.NoError(t, eg.Wait()) })
	gate := &clusterbootstrap.StartupPublicKVGate{Domain: &clusterbootstrap.BootstrapDomain{}}
	runner := runtimeServerRunner{
		storageOnly: true, ctx: ctx, cancel: cancel, eg: eg,
		lc: &net.ListenConfig{Control: func(network, address string, _ syscall.RawConn) error {
			t.Errorf("unexpected listen on %s %s", network, address)
			return syscall.EINVAL
		}},
		metricsRegistry: monitoring.NewRegistry("n1", "127.0.0.1:0"),
		adminServer:     &adapter.AdminServer{},
		coordinate:      clusterbootstrap.NewStartupGatedCoordinator(&stubStartupCoordinator{clock: kv.NewHLC()}, gate),
	}
	require.NoError(t, runner.prepareAdminForwardServers())
	require.NoError(t, runner.preparePublicServices())
	t.Cleanup(runner.closePreparedExternalListeners)
	t.Cleanup(runner.sqsServer.Stop)
	require.NoError(t, runner.checkPreparedServices())
	require.Nil(t, runner.redisServer)
	require.NotNil(t, runner.dynamoServer)
	require.NotNil(t, runner.sqsServer)
	require.Nil(t, runner.redisListener)
	require.Nil(t, runner.dynamoListener)
	require.Nil(t, runner.s3Listener)
	require.Nil(t, runner.sqsListener)
	require.NotNil(t, runner.redisCompactor)
	err := runner.redisCompactor.SyncOnce(ctx)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "protected runtime admission is closed")
	_, err = runner.adminServer.GetRedisLegacyMetadataPasses(ctx, &pb.GetRedisLegacyMetadataPassesRequest{GroupId: 1})
	// A registered source with no completed pass differs from an absent source.
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	checked := make(chan struct{}, 1)
	gate.BlockRuntime = func() bool {
		select {
		case checked <- struct{}{}:
		default:
		}
		return true
	}
	gate.MarkReady()
	runRedisServices(ctx, eg, runner.redisServer, runner.redisCompactor)
	select {
	case <-checked:
	case <-time.After(bootstrapE2ERPCRequestTimeout):
		t.Fatal("delta compactor did not attempt its initial pass")
	}
}

func TestStorageOnlyDrainsAdminCleanupOnStartupFailure(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	eg, ctx := errgroup.WithContext(ctx)
	runner := runtimeServerRunner{
		storageOnly: true, ctx: ctx, cancel: cancel, eg: eg,
		metricsRegistry: monitoring.NewRegistry("n1", "127.0.0.1:0"),
		coordinate:      &stubStartupCoordinator{clock: kv.NewHLC()},
	}
	require.NoError(t, runner.prepareAdminForwardServers())
	require.ErrorIs(t, runner.startupFailure(syscall.EADDRINUSE), syscall.EADDRINUSE)
	// The admin source outlives listener preparation, but cannot start
	// another table cleanup after the server has drained.
	err := runner.dynamoServer.AdminDeleteTable(t.Context(), adapter.AdminPrincipal{Role: adapter.AdminRoleFull}, "orders")
	require.ErrorIs(t, err, adapter.ErrDynamoServerStopping)
}

func TestStorageOnlyRejectsConflictBeforeBootstrap(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	data := filepath.Join(base, "db")
	_, exited, logPath := startServerTestProcess(t, base, "--raftId=n1", "--raftBootstrap", "--raftDataDir="+data,
		"--storageOnly", "--redisAddress=localhost:6379")
	select {
	case err := <-exited:
		require.Error(t, err)
	case <-time.After(bootstrapE2EWaitTimeout):
		t.Fatal("conflicting flags did not stop startup")
	}
	output, err := os.ReadFile(logPath)
	require.NoError(t, err)
	require.Contains(t, string(output), "--storageOnly conflicts with --redisAddress")
	require.NoDirExists(t, data)
}

func TestStorageOnlyRestart(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	listener := testutil.Listen(t)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())
	key, value := []byte("storage-only"), []byte("persisted")
	args := []string{"--storageOnly", "--raftId=n1", "--address=" + addr,
		"--raftDataDir=" + filepath.Join(base, "db"), "--metricsAddress="}
	for _, bootstrap := range []bool{true, false} {
		launch := args
		if bootstrap {
			launch = append(launch, "--raftBootstrap")
		}
		process, exited, _ := startServerTestProcess(t, base, launch...)
		conn := grpctest.Dial(t, addr)
		client := pb.NewRawKVClient(conn)
		if bootstrap {
			require.Eventually(t, func() bool {
				return rawPutWithTimeout(client, key, value) == nil
			}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		}
		require.Eventually(t, func() bool {
			resp, err := rawGetWithTimeout(client, key, bootstrapE2ERPCRequestTimeout)
			return err == nil && resp.GetExists() && bytes.Equal(value, resp.GetValue())
		}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		require.NoError(t, process.Signal(syscall.SIGTERM))
		select {
		case err := <-exited:
			require.NoError(t, err)
		case <-time.After(bootstrapE2EWaitTimeout):
			t.Fatal("storage-only process did not exit after SIGTERM")
		}
	}
}
