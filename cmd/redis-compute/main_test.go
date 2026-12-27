package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"pgregory.net/rapid"
)

func TestRESPFrameBoundaries(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{
		"GET x\r\n", "*1\n$3\r\nGET\r\n", "*1\r\n$-1\r\n", "*-1\r\n", "*999999999999999999\r\n",
		"*1000\r\n", "*1\r\n$99999999999999\r\n", "*1\r\n$5\r\nGET\r\n", "*1\r\n$3\r\nGET\n\n",
		"*1\r\n$9999\r\n", "*1\r\n$Q\r\n", "*2\r\n$3\r\nGET\r\n+key\r\n",
	} {
		_, err := readCommand(bufio.NewReader(strings.NewReader(bad)), maxPayload)
		require.Error(t, err, bad)
	}
	stream := bufio.NewReader(strings.NewReader("*2\r\n$3\r\nget\r\n$4\r\n\x00\xff\r\n\r\n*2\r\n$3\r\nget\r\n$0\r\n\r\n"))
	args, err := readCommand(stream, maxPayload)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("get"), {0, 255, 13, 10}}, args)
	args, err = readCommand(stream, maxPayload)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("get"), {}}, args)
}

func TestRESPFramePipeline(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		arg := rapid.SliceOfN(rapid.Byte(), 0, maxPayload/maxArguments)
		frame := rapid.SliceOfN(arg, 1, maxArguments)
		commands := rapid.SliceOfN(frame, 2, 6).Draw(t, "pipeline")
		var wire []byte
		for _, args := range commands {
			wire = redcon.AppendArray(wire, len(args))
			for _, payload := range args {
				wire = redcon.AppendBulk(wire, payload)
			}
		}
		// Each bulk fits, but the sum exceeds the remaining frame budget.
		first := rapid.IntRange(1, maxPayload).Draw(t, "first")
		wire = redcon.AppendArray(wire, 2)
		wire = redcon.AppendBulk(wire, make([]byte, first))
		wire = redcon.AppendBulk(wire, make([]byte, maxPayload-first+1))
		reader := bufio.NewReaderSize(bytes.NewReader(wire), 32)
		for _, want := range commands {
			got, err := readCommand(reader, maxPayload)
			require.NoError(t, err)
			require.Len(t, got, len(want))
			for i := range want {
				require.True(t, bytes.Equal(want[i], got[i]))
			}
		}
		_, err := readCommand(reader, maxPayload)
		require.ErrorIs(t, err, errInvalidFrame)
	})
}

type testStorage struct {
	pb.UnimplementedComputeReadServer
}

func (testStorage) Project(_ context.Context, req *pb.ComputeReadRequest) (*pb.ComputeReadResponse, error) {
	return &pb.ComputeReadResponse{Version: req.Version, UnixMillis: 1000, Results: []*pb.ComputeResult{{}, {Found: true, Values: [][]byte{req.Owner}}}}, nil
}

func serveTestStorage(t *testing.T, ca *testutil.ComputeCA, addr string, writers ...pb.ComputeWriteServer) (string, func()) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", addr)
	require.NoError(t, err)
	cert, key := ca.Issue(t, "storage.example", x509.ExtKeyUsageServerAuth)
	cfg, err := (internal.ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}).ServerTLS("compute.example")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	pb.RegisterComputeReadServer(srv, testStorage{})
	for _, writer := range writers {
		pb.RegisterComputeWriteServer(srv, writer)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener); close(done) }()
	stop := func() { srv.Stop(); require.NoError(t, <-done) }
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func runTestCompute(t *testing.T, args []string) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, args); close(done) }()
	stop := func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("compute did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

func dialTestRedis(t *testing.T, addr string, files internal.ComputeTLSFiles) net.Conn {
	t.Helper()
	cfg, err := files.ClientTLS()
	require.NoError(t, err)
	var conn net.Conn
	require.Eventually(t, func() bool {
		d := &tls.Dialer{NetDialer: &net.Dialer{Timeout: time.Second}, Config: cfg}
		c, err := d.DialContext(t.Context(), "tcp", addr)
		if err != nil {
			return false
		}
		conn = c
		return true
	}, 10*time.Second, 20*time.Millisecond)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))
	return conn
}

func TestComputeProcessBoundary(t *testing.T) {
	t.Parallel()
	backend := testutil.NewComputeCA(t)
	storage, stopStorage := serveTestStorage(t, backend, "127.0.0.1:0")
	addr, files, args := testComputeOptions(t, backend, storage)
	stopCompute := runTestCompute(t, args)
	conn := dialTestRedis(t, addr, files)
	const get = "*2\r\n$3\r\nGET\r\n$7\r\ncache:k\r\n"
	const reply = "$7\r\ncache:k\r\n"
	_, err := io.WriteString(conn, get+"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"+get)
	require.NoError(t, err)
	r := bufio.NewReader(conn)
	readBulk := func(r *bufio.Reader) {
		buf := make([]byte, len(reply))
		_, err := io.ReadFull(r, buf)
		require.NoError(t, err)
		require.Equal(t, reply, string(buf))
	}
	readBulk(r)
	line, err := r.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, line, "-ERR only GET")
	readBulk(r)
	stopStorage()
	_, err = io.WriteString(conn, get)
	require.NoError(t, err)
	line, err = r.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, line, "-TRYAGAIN")
	serveTestStorage(t, backend, storage)
	require.Eventually(t, func() bool {
		if _, err := io.WriteString(conn, get); err != nil {
			return false
		}
		header, err := r.ReadString('\n')
		return err == nil && header == "$7\r\n"
	}, 15*time.Second, 100*time.Millisecond)
	line, err = r.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "cache:k\r\n", line)
	pending, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	defer pending.Close()
	require.NoError(t, pending.SetReadDeadline(time.Now().Add(10*time.Second)))
	stopCompute()
	_, err = pending.Read(make([]byte, 1))
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
	_, err = r.ReadByte()
	require.Error(t, err)

	runTestCompute(t, args)
	replacement := dialTestRedis(t, addr, files)
	_, err = io.WriteString(replacement, get)
	require.NoError(t, err)
	readBulk(bufio.NewReader(replacement))
}

func TestComputeRejectsMissingOptions(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{nil, {"--storageAddress=127.0.0.1:50051"}, {"--storageAddress=dns:///bad"}, {"--raftId=n1"}} {
		require.Error(t, run(t.Context(), args))
	}
}

func testComputeOptions(t *testing.T, backend *testutil.ComputeCA, storage string) (string, internal.ComputeTLSFiles, []string) {
	t.Helper()
	computeCert, computeKey := backend.Issue(t, "compute.example", x509.ExtKeyUsageClientAuth)
	frontend := testutil.NewComputeCA(t)
	serverCert, serverKey := frontend.Issue(t, "redis.example", x509.ExtKeyUsageServerAuth)
	clientCert, clientKey := frontend.Issue(t, "app.example", x509.ExtKeyUsageClientAuth)
	files := internal.ComputeTLSFiles{CA: frontend.Path, Cert: clientCert, Key: clientKey}
	temp := testutil.Listen(t)
	addr := temp.Addr().String()
	require.NoError(t, temp.Close())
	args := []string{"--listen=" + addr, "--storageAddress=" + storage, "--storageCA=" + backend.Path,
		"--computeTLSCert=" + computeCert, "--computeTLSKey=" + computeKey,
		"--redisTLSCert=" + serverCert, "--redisTLSKey=" + serverKey,
		"--redisClientCA=" + frontend.Path, "--redisClientName=app.example"}
	return addr, files, args
}

type lostWriteStatus struct {
	pb.UnimplementedComputeWriteServer
	decisions atomic.Int32
}

func (s *lostWriteStatus) Mutate(stream pb.ComputeWrite_MutateServer) error {
	req, err := stream.Recv()
	if err != nil {
		return errors.WithStack(err)
	}
	data, err := (testStorage{}).Project(stream.Context(), req.GetProject())
	if err != nil {
		return err
	}
	if err := stream.Send(&pb.ComputeWriteResponse{Frame: &pb.ComputeWriteResponse_Projection{Projection: data}}); err != nil {
		return errors.WithStack(err)
	}
	frame, err := stream.Recv()
	if err != nil {
		return errors.WithStack(err)
	}
	if frame.GetDecision().GetKind() != pb.ComputeDecision_REPLACE {
		return errors.New("expected a replacement")
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		return errors.New("expected a half-close")
	}
	s.decisions.Add(1)
	if err := stream.Send(&pb.ComputeWriteResponse{Frame: &pb.ComputeWriteResponse_Outcome_{Outcome: pb.ComputeWriteResponse_COMMITTED}}); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(status.Error(codes.Unavailable, "internal storage detail"))
}

func TestComputeWriteSession(t *testing.T) {
	t.Parallel()
	backend := testutil.NewComputeCA(t)
	writer := &lostWriteStatus{}
	storage, _ := serveTestStorage(t, backend, "127.0.0.1:0", writer)
	addr, files, args := testComputeOptions(t, backend, storage)
	args = append(args, "--enableWrites")
	var opts options
	require.NoError(t, opts.parse(args))
	runTestCompute(t, args)
	conn := dialTestRedis(t, addr, files)
	wire := redcon.AppendArray(nil, 3)
	for _, part := range [][]byte{[]byte("SET"), []byte("cache:k"), bytes.Repeat([]byte{0xff}, adapter.ComputeMaxValueBytes)} {
		wire = redcon.AppendBulk(wire, part)
	}
	_, err := readCommand(bufio.NewReader(bytes.NewReader(wire)), maxPayload)
	require.ErrorIs(t, err, errInvalidFrame, "the read-only frame limit stays unchanged")
	_, err = conn.Write(append(wire, wire...))
	require.NoError(t, err)
	reader := bufio.NewReader(conn)
	reply, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(reply, "-UNKNOWN "), reply)
	require.NotContains(t, reply, "internal storage detail")
	_, err = reader.ReadByte()
	require.ErrorIs(t, err, io.EOF)
	require.EqualValues(t, 1, writer.decisions.Load())
}
