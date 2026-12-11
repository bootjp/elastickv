package etcd

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestPlaintextTransportRebindWaitsForOwnerAndOrphanCleanup(t *testing.T) {
	dir := t.TempDir()
	tr := NewGRPCTransport(nil)
	defer tr.Close()
	old := &Engine{fsmSnapDir: dir, doneCh: make(chan struct{})}
	next := &Engine{fsmSnapDir: dir, doneCh: make(chan struct{})}
	require.NoError(t, tr.bindEngine(old, dir))
	previous := tr.lifecycleCtx
	pause, delivering, release := ownershipBarrier()
	defer release()
	tr.SetFSMSnapshotPrepare(nil)
	tr.SetFSMSnapshotProtection(nil, nil)
	tr.SetHandler(func(context.Context, raftpb.Message) error {
		pause()
		return io.ErrClosedPipe
	})
	send := func(value string) error {
		return tr.SendSnapshot(&testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{
			receivedChunk(t, 10, []byte(value)),
		}})
	}
	result := make(chan error, 1)
	go func() { result <- send("old") }()
	testutil.Closed(t, delivering, time.Second, "old handler owns the published file")
	closed := make(chan error, 1)
	go func() { closed <- tr.Close() }()
	require.ErrorIs(t, testutil.Recv(t, result, time.Second, "old RPC returned"), errClosed)
	require.Error(t, tr.bindEngine(next, dir))
	path := fsmSnapPath(dir, 10)
	require.FileExists(t, path)
	release()
	require.NoError(t, testutil.Recv(t, closed, time.Second, "orphan cleanup joined"))
	require.NoFileExists(t, path)
	require.Error(t, tr.bindEngine(next, dir), "transport Close alone cannot release the engine")
	require.ErrorIs(t, send("late"), errClosed)
	close(old.doneCh)
	require.NoError(t, tr.bindEngine(next, dir))
	require.ErrorIs(t, previous.Err(), context.Canceled)
	require.NoError(t, tr.lifecycleCtx.Err())
	tr.SetFSMSnapshotPrepare(nil)
	tr.SetFSMSnapshotProtection(nil, nil)
	tr.SetHandler(func(context.Context, raftpb.Message) error { return nil })
	require.NoError(t, send("new"))
	content, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, "new", string(content))
}

func TestClosedProtectedTransportRejectsReplacementEngine(t *testing.T) {
	tr := NewGRPCTransport(nil)
	tr.peerSession = &peerSessionTransport{}
	old := &Engine{doneCh: make(chan struct{})}
	require.NoError(t, tr.bindEngine(old, ""))
	require.NoError(t, tr.Close())
	close(old.doneCh)
	require.ErrorIs(t, tr.bindEngine(&Engine{doneCh: make(chan struct{})}, ""), errClosed)
	require.ErrorIs(t, tr.lifecycleCtx.Err(), context.Canceled)
	require.Same(t, old, tr.syncSnapshotReceiver)
}
