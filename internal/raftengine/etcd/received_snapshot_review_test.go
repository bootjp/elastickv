package etcd

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestReceivedPreopenRejectsSnapshotPreallocationAlias(t *testing.T) {
	smallReceivedWAL(t)
	dir := t.TempDir()
	id := identityFixture()
	id.PreparationDigest[0] = 3 // Exact preflight identity needs no metadata hint.
	cfg := OpenConfig{DataDir: dir, NativeIdentity: id, GroupID: id.Identity.Group, NodeID: id.NodeID, LocalID: "n7", LocalAddress: "local"}
	state := persistedState{Snapshot: raftTestSnapshot(1, 1, []uint64{id.NodeID}, nil)}
	state.HardState.Term, state.HardState.Commit = uint64Ptr(1), uint64Ptr(1)
	wdir, sdir := filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName)
	disk, err := persistBootState(zap.NewNop(), wdir, sdir, filepath.Join(dir, fsmSnapDirName), nil, state, id)
	require.NoError(t, err)
	require.NoError(t, disk.Persist.Close())
	stageUnsafeNamespacePreallocation(t, dir, "snapshot-alias")
	path := filepath.Join(sdir, "0000000000000001-0000000000000001.snap")
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotEmpty(t, before)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(cfg)
		require.ErrorIs(t, err, ErrOfflineBaseline)
		require.Nil(t, p)
		after, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, before, after)
		tmp, err := os.Stat(filepath.Join(wdir, "0.tmp"))
		require.NoError(t, err)
		snap, err := os.Stat(path)
		require.NoError(t, err)
		require.True(t, os.SameFile(snap, tmp))
	}
}

func TestReceivedPendingRepairsTornHardState(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	rec, _ := f.stage(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	f.stop(t)
	dir := filepath.Join(f.cfg.DataDir, walDirName)
	segment := lastWALFile(t, dir)
	truncateInsideLastRecord(t, segment)
	torn, err := os.ReadFile(segment)
	require.NoError(t, err)
	_, err = readRuntimeNamespaceWAL(dir)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	for range 2 {
		p, err := PrepareReceivedSnapshotOpen(f.cfg)
		require.NoError(t, err)
		require.Equal(t, rec.Before.Index, p.SnapshotIndex())
		require.Equal(t, rec.BeforeCommit, p.CommitIndex())
		require.NoError(t, p.Close())
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, snapDirName, rec.Descriptor))
		require.FileExists(t, filepath.Join(f.cfg.DataDir, rec.Sibling+".descriptor"))
		retained, err := filepath.Glob(filepath.Join(f.cfg.DataDir, rec.Sibling+"-*.retained", filepath.Base(segment)+".broken"))
		require.NoError(t, err)
		require.Len(t, retained, 1)
		backup, err := os.ReadFile(retained[0])
		require.NoError(t, err)
		require.Equal(t, torn, backup)
	}
}

func TestReceivedPredecessorRequiresPersistedPeers(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stage(t)
	f.stop(t)
	path := peersFilePath(f.cfg.DataDir)
	require.NoError(t, os.Remove(path))
	f.cfg.Peers[1].Address = "different-remote"
	pending := filepath.Join(f.cfg.DataDir, receivedPendingName)
	before, err := os.ReadFile(pending)
	require.NoError(t, err)
	for range 2 {
		engine, err := Open(t.Context(), f.cfg)
		require.ErrorContains(t, err, "missing received predecessor peer inventory")
		require.Nil(t, engine)
		require.NoFileExists(t, path)
		after, err := os.ReadFile(pending)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
}

type receivedReadOnlyMarker struct {
	testStateMachine
	have uint64
}

func (f *receivedReadOnlyMarker) LastAppliedIndex() (uint64, bool, error) { return f.have, true, nil }

func TestReceivedPendingWithReaderOnlyMarker(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	sm := &receivedReadOnlyMarker{have: 11}
	f.cfg.StateMachine = sm
	node, err := Open(t.Context(), f.cfg)
	require.Nil(t, node)
	require.ErrorContains(t, err, "exceeds recovered commit 10")
	require.Empty(t, sm.Applied())
	require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	sm.have = 9
	for range 2 {
		node, err = Open(t.Context(), f.cfg)
		require.NoError(t, err)
		require.EqualValues(t, 10, node.AppliedIndex())
		require.EqualValues(t, 9, sm.have)
		require.Equal(t, [][]byte{[]byte("received value")}, sm.Applied())
		require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		require.NoError(t, node.Close())
	}
}

type stalledPlaintextSnapshot struct {
	grpc.ServerStream
	receiving  chan struct{}
	holdReturn func()
}

func (s *stalledPlaintextSnapshot) RecvMsg(m any) error {
	close(s.receiving)
	err := s.ServerStream.RecvMsg(m)
	s.holdReturn()
	return err
}

func TestReceivedPlaintextCloseJoinsHandlerBeforeReopen(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stop(t)
	tr := NewGRPCTransport(nil)
	f.cfg.Transport = tr
	f.cfg.TickInterval = time.Hour
	node, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	receiving := make(chan struct{})
	block, canceled, release := ownershipBarrier()
	defer release()
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer(grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handle grpc.StreamHandler) error {
		return handle(srv, &stalledPlaintextSnapshot{stream, receiving, block})
	}))
	tr.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///snapshot", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	stream, err := pb.NewEtcdRaftClient(conn).SendSnapshot(t.Context())
	require.NoError(t, err)
	testutil.Closed(t, receiving, time.Second, "handler waiting for first metadata")
	closed := make(chan error, 1)
	go func() { closed <- node.Close() }()
	testutil.Closed(t, canceled, time.Second, "shutdown canceled the idle RPC")
	ack, err := stream.CloseAndRecv()
	require.Error(t, err)
	require.Nil(t, ack)
	// Delay the transport's Recv return even after RPC cancellation.
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.Error(t, err)
	require.Nil(t, p)
	release()
	require.NoError(t, testutil.Recv(t, closed, time.Second, "join delivery"))
	p, err = PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	path := fsmSnapPath(node.fsmSnapDir, 10)
	require.NoError(t, os.WriteFile(path, []byte("next owner"), 0600))
	late := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{receivedChunk(t, 10, []byte("old stream"))}}
	require.ErrorIs(t, tr.SendSnapshot(late), errClosed)
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "next owner", string(content))
}

func TestReceivedDirectOpenPublishesBeforeResponse(t *testing.T) {
	smallReceivedWAL(t)
	_, fsm := openReceivedPebble(t, t.TempDir(), false)
	require.NoError(t, fsm.RecordAppliedNamespaceConfiguration(1, []uint64{1, 2, 3}))
	id := identityFixture()
	id.NodeID = 1
	id.Identity.Group = 1
	peers := []Peer{{NodeID: 1, ID: "one", Address: "one"}, {NodeID: 2, ID: "two", Address: "two"}, {NodeID: 3, ID: "three", Address: "three"}}
	tr := NewGRPCTransport(peers)
	tr.SetSendStreamEnabled(false)
	responses := make(chan *raftpb.Message, 1)
	tr.clients["two"] = probeUnaryClient{send: func(_ context.Context, req *pb.EtcdRaftMessage, _ ...grpc.CallOption) (*pb.EtcdRaftAck, error) {
		msg := &raftpb.Message{}
		if err := proto.Unmarshal(req.Message, msg); err != nil {
			return nil, err
		}
		responses <- msg
		return nil, nil
	}}
	cfg := OpenConfig{DataDir: t.TempDir(), Bootstrap: true, NodeID: 1, LocalID: "one", LocalAddress: "one",
		Peers: peers, TickInterval: time.Hour, StateMachine: fsm, NativeAdmission: fixtureNativeAdmission{},
		GroupID: id.Identity.Group, NativeIdentity: id, Transport: tr}
	pending := filepath.Join(cfg.DataDir, receivedPendingName)
	cfg.ValidateReceivedSnapshot = func(_ []Peer, cut SnapshotCut, _ io.Reader) error {
		if cut != (SnapshotCut{Index: 10, Term: 2}) {
			return os.ErrInvalid
		}
		return nil
	}
	cfg.ValidateRecovered = func(s RecoveredState) error {
		if s.AppliedIndex() != 10 {
			return os.ErrInvalid
		}
		_, err := os.Stat(pending)
		return err
	}
	block, publishing, release := ownershipBarrier()
	cfg.RecoveredAdmission = func(s RecoveredState) error {
		if s.AppliedIndex() == 10 {
			if _, err := os.Stat(pending); !os.IsNotExist(err) {
				return os.ErrInvalid
			}
			block()
		}
		return nil
	}
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close()) }()
	defer release()
	ingress, _, client := protectedQueueFixture(t)
	ingress.transport.SetHandler(node.handleTransportMessage)
	snap := raftTestSnapshot(10, 2, []uint64{1, 2, 3}, receivedPebblePayload(t, false, 9))
	raw, err := proto.Marshal(&raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(2), Snapshot: &snap})
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
	require.NoError(t, err)
	select {
	case <-publishing:
	case msg := <-responses:
		t.Fatalf("dispatched %s before publication", msg)
	case <-node.doneCh:
		t.Fatalf("owner stopped: %v", node.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("installed cut never reached recovered admission")
	}
	require.Empty(t, responses)
	release()
	msg := testutil.Recv(t, responses, time.Second, "Raft snapshot response")
	require.Equal(t, raftpb.MsgAppResp, msg.GetType())
	require.EqualValues(t, 10, msg.GetIndex())
	require.False(t, msg.GetReject())
}
