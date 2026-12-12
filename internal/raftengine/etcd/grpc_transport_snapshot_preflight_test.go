package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func plaintextSnapshotClient(t *testing.T, tr *GRPCTransport) pb.EtcdRaftClient {
	t.Helper()
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	tr.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///snapshot", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewEtcdRaftClient(conn)
}

func waitSnapshotReaders(t *testing.T, tr *GRPCTransport, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		tr.mu.RLock()
		defer tr.mu.RUnlock()
		return len(tr.snapshotHandlers) == count && len(tr.snapshotHeaderSlots) == count
	}, time.Second, time.Millisecond)
}

func TestSnapshotPreflightGRPCAbsoluteTimeout(t *testing.T) {
	t.Parallel()
	tr := NewGRPCTransport(nil)
	client := plaintextSnapshotClient(t, tr)
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 1, 1, f.before, nil)
	payload := []byte("voter snapshot")
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1),
		Snapshot: &raftpb.Snapshot{Metadata: testSnapshotMetadata(2, 1, f.before.Voters)}}
	wire, err := f.auth[2].sign(msg, mvccPeerParticipation{}, sha256.Sum256(payload))
	require.NoError(t, err)
	header, err := snapshotMessageHeader(wire)
	require.NoError(t, err)
	var verified atomic.Int32
	tr.SetSnapshotPreflight(func(ctx context.Context, m raftpb.Message) error {
		_, err := receiver.verifyMVCCPeerContext(ctx, m)
		if err == nil {
			verified.Add(1)
		}
		return err
	})
	tr.SetHandler(func(_ context.Context, m raftpb.Message) error {
		if !bytes.Equal(m.GetSnapshot().GetData(), payload) {
			return os.ErrInvalid
		}
		return nil
	})
	sendVoter := func() error {
		stream := sendReceivedChunk(t, t.Context(), client, &pb.EtcdRaftSnapshotChunk{Metadata: header, Chunk: payload, Final: true})
		_, err := stream.CloseAndRecv()
		return err
	}

	silent, err := client.SendSnapshot(t.Context())
	require.NoError(t, err)
	waitSnapshotReaders(t, tr, 1)
	require.NoError(t, sendVoter())
	tr.snapshotReceiveSem <- struct{}{}
	require.Equal(t, codes.ResourceExhausted, status.Code(sendVoter()))
	<-tr.snapshotReceiveSem
	require.EqualValues(t, 2, verified.Load())

	empty, err := client.SendSnapshot(t.Context())
	require.NoError(t, err)
	waitSnapshotReaders(t, tr, 2)
	// Keep sending empty non-final chunks while receiving the status without
	// half-closing either request stream or setting a client deadline.
	sent := make(chan int, 1)
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for n := 0; ; n++ {
			if err := empty.Send(&pb.EtcdRaftSnapshotChunk{}); err != nil {
				sent <- n
				return
			}
			<-ticker.C
		}
	}()
	statuses := make(chan error, 2)
	for _, stream := range []pb.EtcdRaft_SendSnapshotClient{silent, empty} {
		go func() { statuses <- stream.RecvMsg(&pb.EtcdRaftAck{}) }()
	}
	limit := time.After(snapshotHeaderTimeout + 2*time.Second)
	for range 2 {
		select {
		case err := <-statuses:
			require.Equal(t, codes.DeadlineExceeded, status.Code(err))
		case <-limit:
			t.Fatal("server did not enforce the absolute header deadline")
		}
	}
	require.Greater(t, testutil.Recv(t, sent, time.Second, "empty sender stopped"), 1)
	waitSnapshotReaders(t, tr, 0)
	require.NoError(t, sendVoter())
}

func TestSnapshotPreflightAbandonment(t *testing.T) {
	for _, cause := range []string{"timeout", "shutdown"} {
		t.Run(cause, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := NewGRPCTransport(nil)
				dir := t.TempDir()
				tr.SetFSMSnapDir(dir)
				block, entered, release := ownershipBarrier()
				defer release()
				tr.SetSnapshotPreflight(func(context.Context, raftpb.Message) error { block(); return nil })
				var prepared atomic.Bool
				tr.SetFSMSnapshotPrepare(func(uint64) error { prepared.Store(true); return nil })
				var delivered atomic.Bool
				tr.SetHandler(func(context.Context, raftpb.Message) error { delivered.Store(true); return nil })
				stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{receivedChunk(t, 10, []byte("late"))}}
				rpc := make(chan error, 1)
				go func() { rpc <- tr.SendSnapshot(stream) }()
				<-entered
				closed := make(chan error, 1)
				if cause == "timeout" {
					time.Sleep(snapshotHeaderTimeout)
					require.Equal(t, codes.DeadlineExceeded, status.Code(<-rpc))
					go func() { closed <- tr.Close() }()
				} else {
					go func() { closed <- tr.Close() }()
					require.ErrorIs(t, <-rpc, errClosed)
				}
				synctest.Wait()
				require.Empty(t, closed)
				release()
				require.NoError(t, <-closed)
				require.False(t, prepared.Load())
				require.False(t, delivered.Load())
				require.Empty(t, tr.snapshotReceiveSem)
				files, err := os.ReadDir(dir)
				require.NoError(t, err)
				require.Empty(t, files)
			})
		})
	}
}

func TestSnapshotPreflightProtectedTimeoutKeepsSession(t *testing.T) {
	t.Parallel()
	e, _, client := leaseQueueFixture(t)
	stream, err := client.SendSnapshot(t.Context())
	require.NoError(t, err)
	waitSnapshotReaders(t, e.transport, 1)
	result := make(chan error, 1)
	go func() { result <- stream.RecvMsg(&pb.EtcdRaftAck{}) }()
	err = testutil.Recv(t, result, snapshotHeaderTimeout+2*time.Second, "protected header timed out")
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	waitSnapshotReaders(t, e.transport, 0)
	requireLeaseDirectoryEmpty(t, e)
	// Reuse the authenticated session after the idle stream terminates.
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: peerDecoderWire(t, raftpb.MsgHeartbeat, 2, 1)})
	require.NoError(t, err)
}

func TestSnapshotPayloadOutlivesHeaderDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := NewGRPCTransport(nil)
		block, entered, release := ownershipBarrier()
		defer release()
		tr.SetHandler(func(ctx context.Context, _ raftpb.Message) error { block(); return ctx.Err() })
		stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{receivedChunk(t, 10, []byte("on time"))}}
		rpc := make(chan error, 1)
		go func() { rpc <- tr.SendSnapshot(stream) }()
		<-entered
		time.Sleep(2 * snapshotHeaderTimeout)
		require.Len(t, tr.snapshotReceiveSem, 1)
		require.Empty(t, tr.snapshotHeaderSlots)
		require.Empty(t, rpc)
		release()
		require.NoError(t, <-rpc)
		require.Empty(t, tr.snapshotHandlers)
		require.Empty(t, tr.snapshotReceiveSem)
	})
}

func TestSnapshotPreflightProtectedShutdownJoinsVerifier(t *testing.T) {
	e, _, client := leaseQueueFixture(t)
	block, entered, release := ownershipBarrier()
	defer release()
	e.transport.SetSnapshotPreflight(func(context.Context, raftpb.Message) error { block(); return nil })
	stream := sendReceivedChunk(t, t.Context(), client, receivedChunk(t, 10, []byte("late")))
	testutil.Closed(t, entered, time.Second, "protected header reached verifier")
	closed := make(chan error, 1)
	go func() { closed <- e.transport.Close() }()
	result := make(chan error, 1)
	go func() { result <- stream.RecvMsg(&pb.EtcdRaftAck{}) }()
	require.Error(t, testutil.Recv(t, result, time.Second, "protected connection aborted"))
	require.Empty(t, closed)
	waitSnapshotReaders(t, e.transport, 1)
	release()
	require.NoError(t, testutil.Recv(t, closed, time.Second, "protected verifier joined"))
	require.Empty(t, e.protectedPriorityStepCh)
	requireLeaseDirectoryEmpty(t, e)
	waitSnapshotReaders(t, e.transport, 0)
}
