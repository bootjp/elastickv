package server

import (
	"context"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func computeArgs(t *testing.T, ca *testutil.ComputeCA, address string) []string {
	t.Helper()
	cert, key := ca.Issue(t, "storage.example", x509.ExtKeyUsageServerAuth)
	return []string{"--computeAddress=" + address, "--computeTLSCert=" + cert, "--computeTLSKey=" + key,
		"--computeClientCA=" + ca.Path, "--computeClientName=compute.example", "--computeRedisPrefix=cache:"}
}

func TestComputeDataFlags(t *testing.T) {
	t.Parallel()
	ca := testutil.NewComputeCA(t)
	args := computeArgs(t, ca, "127.0.0.1:0")
	validate := func(args ...string) error {
		_, _, _, _, err := resolveValidatedRuntimeInputs(parseStorageFlags(t, args...))
		return err
	}
	require.ErrorContains(t, validate(args...), "--storageOnly")
	full := append([]string{"--storageOnly"}, args...)
	require.NoError(t, validate(full...))
	require.Error(t, validate("--storageOnly", "--computeRedisWrites"))
	require.Error(t, validate(append(args, "--computeRedisWrites")...))
	require.NoError(t, validate(append(full, "--computeRedisWrites")...))
	for i := range args {
		partial := append([]string{"--storageOnly"}, args[:i]...)
		partial = append(partial, args[i+1:]...)
		require.Error(t, validate(partial...), "missing %s", args[i])
	}
	for _, invalid := range []string{"--computeRedisPrefix=!dist|", "--computeClientName=*.example", "--computeTLSKey=missing",
		"--computeClientCA=missing", "--computeAddress=no-port"} {
		require.Error(t, validate(append(full, invalid)...))
	}
}

func dialComputeTest(t *testing.T, ca *testutil.ComputeCA, addr, name string) *grpc.ClientConn {
	t.Helper()
	cert, key := ca.Issue(t, name, x509.ExtKeyUsageClientAuth)
	cfg, err := (internal.ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}).ClientTLS()
	require.NoError(t, err)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func computeTestAddresses(t *testing.T) (string, string) {
	t.Helper()
	node, data := testutil.Listen(t), testutil.Listen(t)
	defer node.Close()
	defer data.Close()
	return node.Addr().String(), data.Addr().String()
}

func computeTestGET(t *testing.T, client pb.ComputeReadClient, key []byte) string {
	t.Helper()
	return string(adapter.RedisComputeCommand(t.Context(), client, [][]byte{[]byte("GET"), key}))
}

func requireComputeGET(t *testing.T, client pb.ComputeReadClient, key []byte, want string) {
	t.Helper()
	// Each GET takes a new snapshot. Retry only explicit transient failures
	// so a later read cannot hide a wrong value or an unexpected error.
	var reply string
	require.Eventually(t, func() bool {
		reply = computeTestGET(t, client, key)
		return !strings.HasPrefix(reply, "-TRYAGAIN ")
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval, "compute GET for %q kept returning TRYAGAIN", key)
	require.Equal(t, want, reply, "key %q", key)
}

func TestStorageOnlyComputeEndpoint(t *testing.T) {
	t.Parallel()
	ca := testutil.NewComputeCA(t)
	node, addr := computeTestAddresses(t)
	base := t.TempDir()
	args := []string{"--storageOnly", "--raftBootstrap", "--raftId=n1", "--address=" + node,
		"--raftDataDir=" + filepath.Join(base, "db"), "--metricsAddress="}
	process, exited, _ := startServerTestProcess(t, base, append(args, computeArgs(t, ca, addr)...)...)
	peer := grpctest.Dial(t, node)
	raw := pb.NewRawKVClient(peer)
	key := []byte("cache:key")
	require.Eventually(t, func() bool {
		return rawPutWithTimeout(raw, key, []byte("value")) == nil
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)

	conn := dialComputeTest(t, ca, addr, "compute.example")
	client := pb.NewComputeReadClient(conn)
	requireComputeGET(t, client, key, "$5\r\nvalue\r\n")
	requireComputeGET(t, client, []byte("cache:none"), "$-1\r\n")
	require.Contains(t, computeTestGET(t, client, []byte("else:key")), "-NOPERM")
	writer := adapter.RedisComputeClient{Read: client, Write: pb.NewComputeWriteClient(conn)}
	result, closeSession := writer.Command(t.Context(), [][]byte{[]byte("DEL"), key})
	require.False(t, closeSession)
	require.Contains(t, string(result), "-ERR incompatible storage endpoint")
	requireComputeGET(t, client, key, "$5\r\nvalue\r\n")

	// No public KV or privileged method can be reached with this channel.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, method := range []string{pb.RawKV_RawGet_FullMethodName, pb.RawKV_RawPut_FullMethodName,
		pb.Internal_Forward_FullMethodName, pb.RaftAdmin_Status_FullMethodName, pb.Distribution_SplitRange_FullMethodName} {
		err := conn.Invoke(ctx, method, &pb.RawGetRequest{}, &pb.RawGetResponse{})
		require.Equal(t, codes.Unimplemented, status.Code(err), method)
	}
	_, err := pb.NewComputeReadClient(peer).Project(ctx, &pb.ComputeReadRequest{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	wrong := dialComputeTest(t, ca, addr, "other.example")
	_, err = pb.NewComputeReadClient(wrong).Project(ctx, &pb.ComputeReadRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err))
	pending, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	defer pending.Close()
	require.NoError(t, pending.SetReadDeadline(time.Now().Add(bootstrapE2EWaitTimeout)))
	require.NoError(t, process.Signal(syscall.SIGTERM))
	select {
	case err = <-exited:
		require.NoError(t, err)
	case <-time.After(bootstrapE2EWaitTimeout):
		t.Fatal("storage failed to drain with a live compute connection")
	}
	_, err = pending.Read(make([]byte, 1))
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Contains(t, computeTestGET(t, client, key), "-TRYAGAIN")
	var lc net.ListenConfig
	again, err := lc.Listen(t.Context(), "tcp", addr)
	require.NoError(t, err)
	require.NoError(t, again.Close())
}

func TestStorageOnlyComputeWriter(t *testing.T) {
	t.Parallel()
	ca := testutil.NewComputeCA(t)
	node, addr := computeTestAddresses(t)
	base := t.TempDir()
	args := []string{"--storageOnly", "--computeRedisWrites", "--raftBootstrap", "--raftId=n1", "--address=" + node,
		"--raftDataDir=" + filepath.Join(base, "db"), "--metricsAddress="}
	process, exited, _ := startServerTestProcess(t, base, append(args, computeArgs(t, ca, addr)...)...)
	conn := dialComputeTest(t, ca, addr, "compute.example")
	client := adapter.RedisComputeClient{Read: pb.NewComputeReadClient(conn), Write: pb.NewComputeWriteClient(conn)}
	key := []byte("cache:counter")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"SET", "41"}, "+OK\r\n"},
		{[]string{"INCR"}, ":42\r\n"},
		{[]string{"GET"}, "$2\r\n42\r\n"},
		{[]string{"GETDEL"}, "$2\r\n42\r\n"},
		{[]string{"GET"}, "$-1\r\n"},
	} {
		cmd := tc.args[0]
		args := [][]byte{[]byte(cmd), key}
		for _, arg := range tc.args[1:] {
			args = append(args, []byte(arg))
		}
		// A GET takes a new snapshot. Only replay mutations explicitly
		// rejected before application, never an unknown write outcome.
		var reply []byte
		var closeSession bool
		require.Eventually(t, func() bool {
			reply, closeSession = client.Command(t.Context(), args)
			if closeSession {
				return true
			}
			if cmd == "GET" {
				return !strings.HasPrefix(string(reply), "-TRYAGAIN ")
			}
			return string(reply) != "-TRYAGAIN write not applied\r\n"
		}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval, "%s kept returning TRYAGAIN", cmd)
		require.False(t, closeSession, "%s: %q", cmd, reply)
		require.Equal(t, tc.want, string(reply), cmd)
	}
	result, closeSession := client.Command(t.Context(), [][]byte{[]byte("INCR"), []byte("else:key")})
	require.Contains(t, string(result), "-NOPERM")
	require.False(t, closeSession)
	require.NoError(t, process.Signal(syscall.SIGTERM))
	select {
	case err := <-exited:
		require.NoError(t, err)
	case <-time.After(bootstrapE2EWaitTimeout):
		t.Fatal("storage failed to drain")
	}
}

func TestComputeReadyRechecksGate(t *testing.T) {
	t.Parallel()
	gate := &clusterbootstrap.StartupPublicKVGate{}
	check := computeReady(gate)
	calls := 0
	handler := func(context.Context, any) (any, error) {
		calls++
		gate.BlockRuntime = func() bool { return true }
		return "must not publish", nil
	}
	reply, err := check(t.Context(), nil, nil, handler)
	require.Nil(t, reply)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Zero(t, calls)
	gate.MarkReady()
	reply, err = check(t.Context(), nil, nil, handler)
	require.Nil(t, reply)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, 1, calls)
}
