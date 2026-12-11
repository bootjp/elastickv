package etcd

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

type slowCatchUpSnapshot struct {
	writing chan struct{}
	result  chan error
}

func (s *slowCatchUpSnapshot) WriteTo(w io.Writer) (int64, error) {
	// Exhaust the real catch-up writer's burst. The second write needs
	// worker cancellation to finish within the test budget.
	writer, ok := w.(*snapshotRateWriter)
	if !ok {
		return 0, fmt.Errorf("expected rate-limited catch-up writer, got %T", w)
	}
	writer.limit.SetLimit(1)
	block := make([]byte, snapshotIOBurst)
	n, err := w.Write(block)
	if err != nil {
		return int64(n), err
	}
	close(s.writing)
	m, err := w.Write(block)
	s.result <- err
	return int64(n + m), err
}

func (*slowCatchUpSnapshot) Close() error { return nil }

func TestPlaintextCloseRetiresConcurrentRedial(t *testing.T) {
	lis := testutil.Listen(t)
	address := lis.Addr().String()
	receiver := NewGRPCTransport(nil)
	receiver.SetHandler(func(context.Context, raftpb.Message) error { return nil })
	server := grpc.NewServer()
	receiver.Register(server)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	sender := NewGRPCTransport([]Peer{{NodeID: 2, Address: address}})
	t.Cleanup(func() { require.NoError(t, sender.Close()) })
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(1), To: uint64Ptr(2)}
	require.NoError(t, sender.Dispatch(t.Context(), msg))
	original := sender.conns[address]
	require.NotNil(t, original)

	pause, tearingDown, release := ownershipBarrier()
	defer release()
	cancel := sender.lifecycleCancel
	sender.lifecycleCancel = sync.OnceFunc(func() { cancel(); pause() })
	first := make(chan error, 1)
	go func() { first <- sender.Close() }()
	testutil.Closed(t, tearingDown, time.Second, "first Close detached its cache")
	require.NoError(t, sender.Dispatch(t.Context(), msg))
	replacement := sender.conns[address]
	require.NotNil(t, replacement)
	require.NotSame(t, original, replacement)

	started, second := make(chan struct{}), make(chan error, 1)
	go func() {
		close(started)
		second <- sender.Close()
	}()
	<-started
	testutil.NoRecv(t, second, 50*time.Millisecond, "second Close must join the first teardown")
	release()
	require.NoError(t, testutil.Recv(t, first, time.Second, "first Close"))
	require.NoError(t, testutil.Recv(t, second, time.Second, "second Close"))
	require.Equal(t, connectivity.Shutdown, original.GetState())
	require.Equal(t, connectivity.Shutdown, replacement.GetState(), "second Close left the redial open")
	require.Empty(t, sender.conns)
	require.Empty(t, sender.clients)
	require.Empty(t, sender.streams)
}

func TestReceivedLeaseCloseCancelsCatchUpExport(t *testing.T) {
	e, _, client := leaseQueueFixture(t)
	e.startedCh = make(chan struct{})
	e.tickInterval = time.Hour
	e.snapshotReqCh = make(chan snapshotRequest, 1)
	e.snapshotStopCh = make(chan struct{})
	e.startSnapshotWorker()
	go e.run()
	t.Cleanup(func() {
		// Permit cleanup of the deliberately stuck worker if the assertion fails.
		e.snapshotCancel()
		require.NoError(t, e.Close())
	})
	testutil.Closed(t, e.startedCh, time.Second, "owner started")

	chunk := receivedChunk(t, 10, []byte("partial"))
	chunk.Final = false
	stream := sendReceivedChunk(t, t.Context(), client, chunk)
	require.Eventually(t, func() bool { return receivePinCount(e, 10) == 1 }, time.Second, time.Millisecond)

	s := &slowCatchUpSnapshot{writing: make(chan struct{}), result: make(chan error, 1)}
	e.snapshotReqCh <- snapshotRequest{index: 2, forNewMember: true, snapshot: s}
	testutil.Closed(t, s.writing, time.Second, "export holds snapshotMu")
	// Truncate the admitted stream. Its handler needs snapshotMu to
	// discard its pin before transport Close can join it.
	require.NoError(t, stream.CloseSend())
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	require.ErrorIs(t, testutil.Recv(t, s.result, 2*time.Second, "catch-up write cancellation"), context.Canceled)
	require.NoError(t, testutil.Recv(t, closed, 2*time.Second, "engine joined worker and receiver"))
	_, err := stream.CloseAndRecv()
	require.Error(t, err)
	require.Empty(t, e.transport.snapshotHandlers)
	requireLeaseDirectoryEmpty(t, e)
}
