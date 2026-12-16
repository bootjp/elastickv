package etcd

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type finalizationRegistrar struct{ transport *GRPCTransport }

func (r *finalizationRegistrar) RegisterService(_ *grpc.ServiceDesc, impl any) {
	if transport, ok := impl.(*GRPCTransport); ok {
		r.transport = transport
	}
}

func TestFinalizationFactorySelectedRoutes(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stop(t)
	f.cfg.DataDir = t.TempDir()
	for i := range f.cfg.Peers {
		peer := &f.cfg.Peers[i]
		peer.NodeID = DeriveNodeID(peer.ID)
		f.e.peers[peer.NodeID] = *peer
	}
	f.cfg.NodeID = DeriveNodeID(f.cfg.LocalID)
	f.e.nodeID = f.cfg.NodeID
	f.e.dataDir = f.cfg.DataDir
	f.e.fsmSnapDir = filepath.Join(f.cfg.DataDir, fsmSnapDirName)
	boot, err := prepareOpenState(f.cfg)
	require.NoError(t, err)
	f.e.persist, f.e.storage = boot.disk.Persist, boot.disk.Storage
	f.snapshot.Metadata.ConfState.Voters = []uint64{f.cfg.NodeID, DeriveNodeID("3")}
	payload, err := pinReceivedPayload(f.e.fsmSnapDir, f.snapshot)
	require.NoError(t, err)
	defer payload.close()
	selected, err := f.e.receivedInstallPeers(f.snapshot.Metadata.ConfState)
	require.NoError(t, err)
	r, img, err := f.e.prepareReceivedRecord(f.snapshot, f.state, payload, selected)
	require.NoError(t, err)
	require.NoError(t, f.e.persistReceivedCut(r, img, f.snapshot, f.state))
	f.stop(t)
	result, err := NewFactory(FactoryConfig{TickInterval: time.Hour}).Create(raftengine.FactoryConfig{
		LocalID: f.cfg.LocalID, LocalAddress: f.cfg.LocalAddress, DataDir: f.cfg.DataDir, StateMachine: &testStateMachine{},
	})
	require.NoError(t, err)
	e, ok := result.Engine.(*Engine)
	require.True(t, ok)
	defer e.Close()
	defer result.Close()
	registrar := &finalizationRegistrar{}
	result.RegisterTransport(registrar)
	require.Same(t, e.transport, registrar.transport)
	_, err = e.transport.peerFor(DeriveNodeID("3"))
	require.NoError(t, err)
	_, err = e.transport.peerFor(DeriveNodeID("2"))
	require.Error(t, err)
}

func TestFinalizationSnapshotDiscardsPendingChange(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	e := f.e
	tail := nativeReceivedEntries(2, 12, 1)
	tail[10].Type = raftpb.EntryConfChange.Enum()
	require.NoError(t, e.persist.Save(nil, tail))
	require.NoError(t, e.applyReadyEntries(tail))
	require.True(t, e.hasPendingConfChange())
	require.NoError(t, e.persistReady(isolatedReceivedReady(f.snapshot)))
	require.False(t, e.hasPendingConfChange())
}

func TestFinalizationLatePlaintextCleanup(t *testing.T) {
	smallReceivedWAL(t)
	for _, stage := range []string{"handler", "unlink"} {
		t.Run(stage, func(t *testing.T) { testFinalizationPlaintextCleanup(t, stage) })
	}
}

func testFinalizationPlaintextCleanup(t *testing.T, stage string) {
	t.Helper()
	f := newReceivedCutFixture(t)
	e := f.e
	tr := e.transport
	require.NoError(t, tr.bindEngine(e, e.dataDir))
	path := fsmSnapPath(e.fsmSnapDir, 10)
	tail := nativeReceivedEntries(2, 10, 2)
	require.NoError(t, e.persist.Save(f.state, tail))
	require.NoError(t, e.storage.Append(tail))
	require.NoError(t, e.storage.SetHardState(f.state))
	installCheckpoint := func() {
		e.snapshotMu.Lock()
		defer e.snapshotMu.Unlock()
		require.NoError(t, os.Rename(path, path+".old"))
		crc, _ := writeFSMFileForTest(t, e.fsmSnapDir, 10, f.snapshot.Data)
		require.NoError(t, e.persistLocalSnapshotPayloadLocked(10, encodeSnapshotToken(10, crc), f.snapshot.Metadata.ConfState))
	}
	if stage == "unlink" {
		spool, err := newSnapshotSpool(e.fsmSnapDir)
		require.NoError(t, err)
		defer spool.Close()
		var pin plaintextSnapshotPin
		pin.owner = e
		require.NoError(t, pin.open(&snapshotReceive{fsmSnapDir: e.fsmSnapDir}, spool))
		defer pin.file.Close()
		spool.pin = &pin
		err = spool.publishLink(path, 10, func(string) error { installCheckpoint(); return io.ErrClosedPipe })
		require.ErrorIs(t, err, io.ErrClosedPipe)
	} else {
		pause, entered, release := ownershipBarrier()
		defer release()
		tr.SetHandler(func(context.Context, raftpb.Message) error { pause(); return io.ErrClosedPipe })
		result := make(chan error, 1)
		stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{receivedChunk(t, 10, []byte("obsolete"))}}
		go func() { result <- tr.SendSnapshot(stream) }()
		testutil.Closed(t, entered, time.Second, "receive published its file")
		installCheckpoint()
		release()
		require.ErrorIs(t, testutil.Recv(t, result, time.Second, "late receive cleanup"), io.ErrClosedPipe)
	}
	require.FileExists(t, path)
	f.stop(t)
	for range 2 {
		fsm := &testStateMachine{}
		f.cfg.StateMachine = fsm
		node, err := Open(t.Context(), f.cfg)
		require.NoError(t, err)
		require.NoError(t, node.Close())
		require.Equal(t, [][]byte{[]byte("received value")}, fsm.Applied())
	}
}

func TestFinalizationLeaderTermAndVoters(t *testing.T) {
	e := identityElectionEngine(t, 1)
	require.NoError(t, e.rawNode.Campaign())
	for _, kind := range []raftpb.MessageType{raftpb.MsgPreVoteResp, raftpb.MsgVoteResp} {
		require.NoError(t, e.drainReady())
		require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: kind.Enum(), Term: proto.Uint64(2), From: proto.Uint64(2)}))
	}
	require.Equal(t, etcdraft.StateLeader, e.rawNode.BasicStatus().RaftState)
	e.refreshStatus()
	e.peers[4] = Peer{NodeID: 4, ID: "4"}
	for _, cc := range []*raftpb.ConfChange{
		{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(3)},
		{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(4)},
	} {
		conf, err := e.applyNativeConfChange(cc, 2)
		require.NoError(t, err)
		e.refreshVoterCache(*conf)
	}
	for _, tc := range []struct {
		from, term uint64
		valid      bool
	}{{3, 2, false}, {4, 2, false}, {2, 1, false}, {2, 0, false}, {2, 2, true}} {
		e.ackTracker.reset()
		e.recordQuorumAck(raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(), From: proto.Uint64(tc.from), Term: proto.Uint64(tc.term)})
		require.True(t, e.LastQuorumAck().IsZero(), "delayed receipt cannot authorize a new read")
		require.Zero(t, e.LeaseDuration())
		require.Equal(t, tc.valid, !e.ackTracker.load().IsZero(), "from %d term %d", tc.from, tc.term)
	}
}

func TestFinalizationLeaseDuringConfigurationSync(t *testing.T) {
	e := identityElectionEngine(t, 1)
	e.dataDir = t.TempDir()
	e.peerDispatchers[2].cancel = func() {}
	e.isLeader.Store(true)
	e.ackTracker.recordAck(2, 1)
	require.False(t, e.ackTracker.load().IsZero())
	pause, entered, release := ownershipBarrier()
	defer release()
	e.persist = &commitTestStorage{&asyncAppendRecordingStorage{}, func() error { pause(); return io.ErrClosedPipe }}
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(2)})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		done <- e.applyConfChangeCommitted(raftpb.Entry{Index: proto.Uint64(2), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: change})
	}()
	testutil.Closed(t, entered, time.Second, "post-transition persistence")
	require.True(t, e.LastQuorumAck().IsZero())
	require.Zero(t, e.LeaseDuration())
	release()
	require.ErrorIs(t, testutil.Recv(t, done, time.Second, "failed persistence"), io.ErrClosedPipe)
}

func TestFinalizationReplyToRemovedLeader(t *testing.T) {
	nodes, peers := newTransportTestNodes(t, 2)
	startTransportTestServers(nodes, peers)
	defer cleanupTransportTestNodes(t, nodes)
	got := make(chan *raftpb.Message, 2)
	nodes[1].transport.SetHandler(func(_ context.Context, m raftpb.Message) error { got <- proto.CloneOf(&m); return nil })
	e := identityElectionEngine(t, 1)
	e.dataDir = t.TempDir()
	e.recoveredIdentity = nil
	e.raftCutoverIndex = orInertCutover(nil)
	e.peers[2] = peers[1]
	e.transport.UpsertPeer(peers[1])
	e.peerDispatchers[2].cancel = func() {}
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(2)})
	require.NoError(t, err)
	entry := nativeReceivedEntries(2, 2, 2)[0]
	entry.Type, entry.Data = raftpb.EntryConfChange.Enum(), change
	require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 1, 1, 1, entry)))
	require.NoError(t, e.drainReady())
	require.NoError(t, (<-e.peerDispatchers[2].normal).Close())
	require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 2, 2, 2)))
	rd := e.rawNode.Ready()
	require.Len(t, rd.Messages, 1)
	dispatch := e.holdSyncCommitReplies(rd)
	require.NoError(t, e.persistReady(rd))
	require.NoError(t, e.applyAndDispatchReady(dispatch))
	require.False(t, e.hasPeer(2))
	_, err = e.transport.peerFor(2)
	require.Error(t, err)
	e.dispatchWG.Wait()
	reply := testutil.Recv(t, got, time.Second, "commit-only removal reply")
	require.True(t, proto.Equal(rd.Messages[0], reply))
	require.Empty(t, got)
}

func TestFinalizationPagedReplyToRemovedLeader(t *testing.T) {
	nodes, peers := newTransportTestNodes(t, 2)
	startTransportTestServers(nodes, peers)
	defer cleanupTransportTestNodes(t, nodes)
	got := make(chan *raftpb.Message, 2)
	nodes[1].transport.SetHandler(func(_ context.Context, msg raftpb.Message) error { got <- proto.CloneOf(&msg); return nil })
	e := identityElectionEngine(t, 1)
	cfg := &etcdraft.Config{ID: 1, Storage: e.storage, ElectionTick: 10, HeartbeatTick: 1, MaxSizePerMsg: 1024, MaxInflightMsgs: 4, MaxCommittedSizePerReady: 1}
	var err error
	e.rawNode, err = etcdraft.NewRawNode(cfg)
	require.NoError(t, err)
	witness, err := etcdraft.NewRawNode(cfg)
	require.NoError(t, err)
	e.dataDir = t.TempDir()
	e.recoveredIdentity = nil
	e.raftCutoverIndex = orInertCutover(nil)
	e.peers[2] = peers[1]
	e.transport.UpsertPeer(peers[1])
	queue := e.peerDispatchers[2]
	queue.cancel = func() {}
	entries := nativeReceivedEntries(2, 4, 2)
	entries[0].Data = encodeProposalEnvelope(0, []byte("first"))
	entries[1].Type = raftpb.EntryConfChange.Enum()
	entries[1].Data, err = proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(2)})
	require.NoError(t, err)
	entries[2].Data = encodeProposalEnvelope(0, []byte("last"))
	e.fsm = &commitReplyFSM{onApply: func() any { require.Empty(t, queue.normal); require.Empty(t, got); return nil }}
	msg := commitTestAppend(2, 1, 1, 1, 12, entries...)
	require.NoError(t, witness.Step(proto.CloneOf(msg)))
	rd := witness.Ready()
	require.Len(t, rd.CommittedEntries, 1)
	require.Len(t, rd.Messages, 1)
	e.handleStep(*msg)
	require.EqualValues(t, 4, e.rawNode.BasicStatus().GetCommit())
	require.NoError(t, e.drainReady())
	require.EqualValues(t, 4, e.applied)
	require.False(t, e.hasPeer(2))
	e.dispatchWG.Wait()
	require.True(t, proto.Equal(rd.Messages[0], testutil.Recv(t, got, time.Second, "paged removal reply")))
	require.Empty(t, got)
}

func TestFinalizationAsyncStartupSignals(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	p := e.storagePipeline
	e.startedCh, e.leaderReady = make(chan struct{}), make(chan struct{})
	e.storage = etcdraft.NewMemoryStorage()
	s := raftTestSnapshot(1, 1, []uint64{e.nodeID}, nil)
	require.NoError(t, e.storage.ApplySnapshot(&s))
	hs := testHardState(1, 1)
	require.NoError(t, e.storage.SetHardState(&hs))
	cfg := rawNodeTestConfig()
	cfg.NodeID = e.nodeID
	var err error
	e.rawNode, err = newStorageRawNode(cfg, e.storage, 1)
	require.NoError(t, err)
	require.NoError(t, e.rawNode.Campaign())
	// Pump the real local vote and leader no-op. Its stable append response
	// generates the commit-only HardState for the new leader.
	require.NoError(t, e.foldPipelineReady())
	for e.rawNode.BasicStatus().RaftState != etcdraft.StateLeader {
		require.NoError(t, p.flush())
		require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	}
	blocked, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	signalBlocked := sync.OnceFunc(func() { close(blocked) })
	p.persist = &commitTestStorage{e.persist, func() error {
		signalBlocked()
		<-release
		return e.persist.Sync()
	}}
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	require.NoError(t, p.flush())
	testutil.Closed(t, blocked, time.Second, "startup commit sync")
	e.refreshStatus()
	require.False(t, e.ReadinessState().Started)
	select {
	case <-e.leaderReady:
		t.Fatal("leader readiness before startup persistence and apply")
	default:
	}
	unblock()
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	// The fixture campaigned explicitly. Run the startup route check before
	// asking the owner to queue the startup apply task.
	require.NoError(t, e.preparePipelineCampaign())
	require.NoError(t, e.startupPipeline())
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	require.NoError(t, e.startupPipeline())
	require.True(t, e.ReadinessState().Started)
	testutil.Closed(t, e.leaderReady, time.Second, "startup published after sync and apply")
}

func TestFinalizationProtectedAsyncIngressRefusesUnownedQueue(t *testing.T) {
	e, _, client := protectedQueueFixture(t)
	raw, err := proto.Marshal(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)})
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
	require.NoError(t, err)
	consumeProtectedTestStep(t, e, raftpb.MsgHeartbeat)
	require.EqualValues(t, 2, e.lastLeaderContactFrom)
	e.storagePipeline = &engineStoragePipeline{}
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
	require.Error(t, err)
	require.Empty(t, e.protectedPriorityStepCh)
}

func TestFinalizationDeferredProtectedReplyRechecksSession(t *testing.T) {
	receiver, owner, client := protectedQueueFixture(t)
	heartbeat, err := proto.Marshal(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)})
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: heartbeat})
	require.NoError(t, err)
	consumeProtectedTestStep(t, receiver, raftpb.MsgHeartbeat)
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	p := e.storagePipeline
	entry := nativeReceivedEntries(2, 2, 2)[0]
	entry.Data = encodeProposalEnvelope(0, []byte("tail"))
	require.NoError(t, e.rawNode.Step(commitTestAppend(1, 2, 1, 1, 1, entry)))
	require.NoError(t, e.foldPipelineReady())
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	peer := Peer{NodeID: 1, ID: "1", Address: "local:9000"}
	e.transport = NewGRPCTransport([]Peer{peer})
	defer e.transport.Close()
	e.transport.peerSession = &peerSessionTransport{}
	e.transport.clients[peer.Address] = client
	e.transport.SetSendStreamEnabled(false)
	queue := commitResponseQueues()
	e.peerDispatchers = map[uint64]*peerQueues{1: queue}
	msg := commitTestAppend(1, 2, 2, 2, 2)
	want := nativeCommitResponse(t, e, msg)
	checkCommitResponseQueues(t, queue)
	owner.SuspendGroup(1)
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	checkCommitResponseQueues(t, queue)
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	req := testutil.Recv(t, queue.normal, time.Second, "protected native reply")
	defer req.Close()
	require.True(t, proto.Equal(want, &req.msg))
	require.Error(t, e.dispatchTransport(t.Context(), req))
	require.Empty(t, receiver.protectedStepCh)
}

func TestFinalizationPlaintextReplacementWithoutDescriptor(t *testing.T) {
	tr := NewGRPCTransport(nil)
	defer tr.Close()
	dir := t.TempDir()
	e := &Engine{fsmSnapDir: dir}
	require.NoError(t, tr.bindEngine(e, dir))
	tr.SetFSMSnapshotProtection(nil, nil)
	tr.SetFSMSnapshotPrepare(nil)
	path := fsmSnapPath(dir, 10)
	tr.SetHandler(func(_ context.Context, _ raftpb.Message) error {
		e.snapshotMu.Lock()
		defer e.snapshotMu.Unlock()
		require.NoError(t, os.Remove(path))
		_, _ = writeFSMFileForTest(t, dir, 10, []byte("identical"))
		return io.ErrClosedPipe
	})
	require.ErrorIs(t, tr.SendSnapshot(&testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{receivedChunk(t, 10, []byte("identical"))}}), io.ErrClosedPipe)
	require.FileExists(t, path)
}

func TestFinalizationSnapshotReplyToRemovedLeader(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	e := f.e
	nodes, peers := newTransportTestNodes(t, 2)
	startTransportTestServers(nodes, peers)
	defer cleanupTransportTestNodes(t, nodes)
	got := make(chan *raftpb.Message, 2)
	nodes[1].transport.SetHandler(func(_ context.Context, m raftpb.Message) error { got <- proto.CloneOf(&m); return nil })
	e.transport.UpsertPeer(peers[1])
	e.peerDispatchers[2].cancel = func() {}
	e.rawNode = mustRawNode(t, e.storage, 1)
	e.raftCutoverIndex = orInertCutover(nil)
	f.snapshot.Metadata.ConfState.Voters = []uint64{1, 3}
	message := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Snapshot: f.snapshot}
	// A separate native follower yields the full expected response to this Step.
	witness := mustRawNode(t, e.storage, 1)
	require.NoError(t, witness.Step(proto.CloneOf(message)))
	replies := witness.Ready().Messages
	require.Len(t, replies, 1)
	e.handleStep(*message)
	require.NoError(t, e.Err())
	require.EqualValues(t, 10, e.applied)
	_, err := e.transport.peerFor(2)
	require.Error(t, err)
	require.False(t, e.hasPeer(2))
	e.dispatchWG.Wait()
	reply := testutil.Recv(t, got, time.Second, "snapshot reply to original sender")
	require.True(t, proto.Equal(replies[0], reply))
	require.Empty(t, got)
}

func TestFinalizationSessionOnlyRemovalCannotDialPlaintext(t *testing.T) {
	nodes, peers := newTransportTestNodes(t, 2)
	startTransportTestServers(nodes, peers)
	defer cleanupTransportTestNodes(t, nodes)
	delivered := make(chan struct{}, 1)
	nodes[1].transport.SetHandler(func(context.Context, raftpb.Message) error { delivered <- struct{}{}; return nil })
	e := identityElectionEngine(t, 1)
	e.dataDir = t.TempDir()
	e.peerDispatchers[2].cancel = func() {}
	e.transport.UpsertPeer(peers[1])
	e.transport.peerSession = &peerSessionTransport{}
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(2)})
	require.NoError(t, err)
	rd := etcdraft.Ready{CommittedEntries: []*raftpb.Entry{{Index: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: change}}, Messages: []*raftpb.Message{commitTestAppend(1, 2, 2, 2, 2)}}
	err = e.applyAndDispatchReady(rd)
	e.dispatchWG.Wait()
	require.Empty(t, delivered)
	require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
}

func TestFinalizationOnlyOriginalReplyUsesRetiredAsyncRoute(t *testing.T) {
	nodes, peers := newTransportTestNodes(t, 2)
	startTransportTestServers(nodes, peers)
	defer cleanupTransportTestNodes(t, nodes)
	got := make(chan *raftpb.Message, 4)
	nodes[0].transport.SetHandler(func(_ context.Context, m raftpb.Message) error { got <- proto.CloneOf(&m); return nil })
	e := newOwnedPipelineApplyWitness(t, &testStateMachine{})
	e.transport = NewGRPCTransport(peers)
	defer e.transport.Close()
	queue := commitResponseQueues()
	queue.cancel = func() {}
	e.peerDispatchers = map[uint64]*peerQueues{1: queue}
	entry := nativeReceivedEntries(2, 2, 2)[0]
	entry.Data = encodeProposalEnvelope(0, []byte("before removal"))
	original := nativeCommitResponse(t, e, commitTestAppend(1, 2, 1, 1, 2, entry))
	p := e.storagePipeline
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	nativeCommitResponse(t, e, &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(2), Commit: proto.Uint64(2), Context: []byte("later read")})
	require.Len(t, p.commitReplies, 2)
	e.nativeConfigurationIndex = 2
	e.removePeer(1)
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	e.dispatchWG.Wait()
	require.Len(t, got, 1)
	require.True(t, proto.Equal(original, <-got))
}
