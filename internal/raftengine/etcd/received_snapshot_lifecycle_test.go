package etcd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func leaseQueueFixture(t *testing.T) (*Engine, *peersession.Owner, pb.EtcdRaftClient) {
	t.Helper()
	e, owner, client := protectedQueueFixture(t)
	e.localID, e.localAddress = e.peers[e.nodeID].ID, e.peers[e.nodeID].Address
	e.closeCh, e.doneCh = make(chan struct{}), make(chan struct{})
	e.dataDir = t.TempDir()
	e.transport.mu.Lock()
	e.transport.syncSnapshotReceiver = e
	e.transport.mu.Unlock()
	e.transport.SetFSMSnapshotPrepare(e.prepareFSMSnapshotWriteLocked)
	return e, owner, client
}

func sendReceivedChunk(t *testing.T, ctx context.Context, client pb.EtcdRaftClient, chunk *pb.EtcdRaftSnapshotChunk) pb.EtcdRaft_SendSnapshotClient {
	t.Helper()
	stream, err := client.SendSnapshot(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(chunk))
	return stream
}

func requireLeaseDirectoryEmpty(t *testing.T, e *Engine) {
	t.Helper()
	require.Zero(t, receivePinCount(e, 10))
	entries, err := os.ReadDir(e.fsmSnapDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestReceivedLeaseStreamFailures(t *testing.T) {
	for _, mode := range []string{"cancel", "truncate", "deny", "reply"} {
		t.Run(mode, func(t *testing.T) {
			e, owner, client := leaseQueueFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "deny" {
				e.transport.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
					owner.SuspendGroup(1)
					return e.handleTransportMessage(ctx, msg)
				})
			}
			if mode == "reply" {
				e.transport.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
					err := e.handleTransportMessage(ctx, msg)
					owner.SuspendGroup(1)
					return err
				})
			}
			chunk := receivedChunk(t, 10, []byte("payload"))
			chunk.Final = mode == "deny" || mode == "reply"
			stream := sendReceivedChunk(t, ctx, client, chunk)
			if !chunk.Final {
				require.Eventually(t, func() bool { return receivePinCount(e, 10) == 1 }, time.Second, time.Millisecond)
			}
			if mode == "cancel" {
				cancel()
			}
			_, err := stream.CloseAndRecv()
			require.Error(t, err)
			// Client failure can precede server cleanup. Join via production Close.
			require.NoError(t, e.transport.Close())
			if mode == "reply" {
				require.Len(t, e.protectedPriorityStepCh, 1)
				require.Equal(t, 1, receivePinCount(e, 10))
				require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
				e.handleProtectedStep(<-e.protectedPriorityStepCh)
			}
			require.Empty(t, e.protectedPriorityStepCh)
			requireLeaseDirectoryEmpty(t, e)
		})
	}
}

func TestReceivedLeaseClose(t *testing.T) {
	for _, mode := range []string{"receiving", "queued", "full-queue"} {
		t.Run(mode, func(t *testing.T) {
			e, _, client := leaseQueueFixture(t)
			e.startedCh = make(chan struct{})
			e.tickInterval = time.Hour
			parked := make(chan struct{})
			e.syncObserver = &syncRaftObserver{beforeStep: func(_ uint64, kind raftpb.MessageType, _ uint64, _ bool) func() {
				if kind == raftpb.MsgHeartbeat {
					close(parked)
					<-e.closeCh
				}
				return nil
			}, appendBytes: func(uint64, uint64, uint64, int, bool) {}}
			go e.run()
			t.Cleanup(func() { require.NoError(t, e.Close()) })
			testutil.Closed(t, e.startedCh, time.Second, "owner started")
			_, err := client.Send(t.Context(), &pb.EtcdRaftMessage{Message: peerDecoderWire(t, raftpb.MsgHeartbeat, 2, 1)})
			require.NoError(t, err)
			testutil.Closed(t, parked, time.Second, "owner held before next selection")
			if mode == "full-queue" {
				for range cap(e.protectedPriorityStepCh) {
					e.protectedPriorityStepCh <- protectedStep{}
				}
			}
			chunk := receivedChunk(t, 10, []byte("received"))
			chunk.Final = mode != "receiving"
			stream := sendReceivedChunk(t, t.Context(), client, chunk)
			if mode == "queued" {
				_, err = stream.CloseAndRecv()
				require.NoError(t, err)
				require.Len(t, e.protectedPriorityStepCh, 1)
			}
			require.Eventually(t, func() bool { return receivePinCount(e, 10) == 1 }, time.Second, time.Millisecond)
			if mode == "full-queue" {
				require.Eventually(t, func() bool { return e.stepQueueFullCount.Load() > 0 }, time.Second, time.Millisecond)
			}
			closed := make(chan error, 2)
			for range 2 {
				go func() { closed <- e.Close() }()
			}
			for range 2 {
				require.NoError(t, testutil.Recv(t, closed, 3*time.Second, "Close joined handler and drained queue"))
			}
			if mode != "queued" {
				_, err = stream.CloseAndRecv()
				require.Error(t, err)
			}
			require.Empty(t, e.protectedPriorityStepCh)
			require.Empty(t, e.transport.snapshotHandlers)
			require.Empty(t, e.transport.snapshotReceiveSem)
			requireLeaseDirectoryEmpty(t, e)
			_, path := writeFSMFileForTest(t, e.fsmSnapDir, 10, []byte("reused"))
			require.NoError(t, e.transport.Close())
			data, err := readFSMSnapshotPayload(path)
			require.NoError(t, err)
			require.Equal(t, "reused", string(data))
		})
	}
}

func TestReceivedLeaseConcurrentTransportClose(t *testing.T) {
	e, _, client := leaseQueueFixture(t)
	chunk := receivedChunk(t, 10, []byte("held"))
	chunk.Final = false
	stream := sendReceivedChunk(t, t.Context(), client, chunk)
	require.Eventually(t, func() bool { return receivePinCount(e, 10) == 1 }, time.Second, time.Millisecond)
	// The connection abort must reach the client's pending receive while
	// both Close callers still wait for server-side terminal cleanup.
	e.snapshotMu.Lock()
	closed := make(chan error, 2)
	for range 2 {
		go func() { closed <- e.transport.Close() }()
	}
	rpc := make(chan error, 1)
	go func() { rpc <- stream.RecvMsg(&pb.EtcdRaftAck{}) }()
	func() {
		defer e.snapshotMu.Unlock()
		require.Error(t, testutil.Recv(t, rpc, 2*time.Second, "physical receive abort"))
		require.Empty(t, closed)
	}()
	for range 2 {
		require.NoError(t, testutil.Recv(t, closed, time.Second, "shared transport close"))
	}
	requireLeaseDirectoryEmpty(t, e)
}

func TestReceivedLeaseAbandonedSelections(t *testing.T) {
	e, _, _ := leaseQueueFixture(t)
	request := func(index uint64) protectedStep {
		r, msg, err := readLeasedChunk(t, e, receivedChunk(t, index, []byte("owned")))
		require.NoError(t, err)
		return protectedStep{message: msg, lease: r.lease}
	}
	e.protectedStepCh <- request(7)
	e.protectedPriorityStepCh <- request(8)
	pending := request(9)
	e.pendingProtectedStep = &pending
	e.steppedLease = request(10).lease
	e.shutdown()
	for _, index := range []uint64{7, 8, 9} {
		require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, index))
	}
	require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
	require.Empty(t, e.protectedReceivedFSMSnaps)
	require.Empty(t, e.receivedLeases)
	require.Nil(t, e.steppedLease)
	require.Nil(t, e.pendingProtectedStep)
}

type receiveBoundaryFSM struct {
	testStateMachine
	visit func(string) error
}

func (f *receiveBoundaryFSM) Restore(r io.Reader) error {
	if err := f.visit("restore"); err != nil {
		return err
	}
	return f.testStateMachine.Restore(r)
}

func (f *receiveBoundaryFSM) SetDurableAppliedIndex(uint64) error { return f.visit("durable") }

type receiveBoundaryStorage struct {
	etcdstorage.Storage
	visit    func(string) error
	selected bool
}

func (s *receiveBoundaryStorage) Sync() error {
	stage := "preflight"
	if s.selected {
		stage = "sync"
	}
	if err := s.visit(stage); err != nil {
		return err
	}
	return s.Storage.Sync()
}

func (s *receiveBoundaryStorage) SaveSnap(snap *raftpb.Snapshot) error {
	if err := s.visit("save-snapshot"); err != nil {
		return err
	}
	return s.Storage.SaveSnap(snap)
}

func (s *receiveBoundaryStorage) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	if err := s.visit("wal"); err != nil {
		return err
	}
	s.selected = true
	return s.Storage.Save(hs, entries)
}

func TestReceivedLeaseReadyReopen(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"memory", "disk", "restore", "save-snapshot", "wal", "durable"} {
		t.Run(mode, func(t *testing.T) { testReceivedLeaseReadyReopen(t, mode) })
	}
}

func receivedValuePayload(t *testing.T) []byte {
	t.Helper()
	source := &testStateMachine{}
	source.Apply([]byte("received value"))
	s, err := source.Snapshot()
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = s.WriteTo(&buf)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	return buf.Bytes()
}

func TestReceivedLeaseUnaryProvenance(t *testing.T) {
	for _, format := range []string{"inline", "token"} {
		t.Run(format, func(t *testing.T) {
			e, _, client := leaseQueueFixture(t)
			payload := receivedValuePayload(t)
			stream := sendReceivedChunk(t, t.Context(), client, receivedChunk(t, 10, payload))
			_, err := stream.CloseAndRecv()
			require.NoError(t, err)
			queued := <-e.protectedPriorityStepCh
			msg := proto.CloneOf(&queued.message)
			if format == "inline" {
				msg.Snapshot.Data = payload
			}
			raw, err := proto.Marshal(msg)
			require.NoError(t, err)
			_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
			require.NoError(t, err)
			unary := <-e.protectedPriorityStepCh
			require.Nil(t, unary.lease)
			require.True(t, e.handleProtectedStep(unary))
			require.NoError(t, e.drainReady())
			current, err := e.storage.Snapshot()
			require.NoError(t, err)
			require.True(t, proto.Equal(current, msg.Snapshot), "stored %v, sent %v", current, msg.Snapshot)
			require.Equal(t, 1, receivePinCount(e, 10))
			require.True(t, e.handleProtectedStep(queued))
			require.NoError(t, e.drainReady())
			require.Zero(t, receivePinCount(e, 10))
			require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
		})
	}
}

func TestReceivedLeaseIgnoredStep(t *testing.T) {
	for _, mode := range []string{"no-ready", "omitted", "missing-peer", "fatal"} {
		t.Run(mode, func(t *testing.T) {
			e, _, client := leaseQueueFixture(t)
			chunk := receivedChunk(t, 10, []byte("ignored"))
			var msg raftpb.Message
			require.NoError(t, proto.Unmarshal(chunk.Metadata, &msg))
			if mode == "no-ready" {
				require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: msg.From, To: msg.To, Term: proto.Uint64(3)}))
			}
			if mode == "omitted" {
				msg.Snapshot.Metadata.ConfState.Voters = []uint64{2, 3}
				var err error
				chunk.Metadata, err = proto.Marshal(&msg)
				require.NoError(t, err)
			}
			require.NoError(t, e.drainReady())
			stream := sendReceivedChunk(t, t.Context(), client, chunk)
			_, err := stream.CloseAndRecv()
			require.NoError(t, err)
			r := <-e.protectedPriorityStepCh
			switch mode {
			case "no-ready", "omitted":
				require.True(t, e.handleProtectedStep(r))
				require.False(t, e.rawNode.HasReady())
				require.Zero(t, receivePinCount(e, 10))
				require.NoError(t, e.drainReady())
			default:
				failure := etcdraft.ErrStepPeerNotFound
				if mode == "fatal" {
					failure = io.ErrClosedPipe
				}
				require.False(t, e.stepWithReceivedLease(r.message, r.lease, &raftengine.NativeRequest{}, func(func() error) error { return failure }))
			}
			require.Zero(t, receivePinCount(e, 10))
			if mode == "fatal" {
				require.ErrorIs(t, e.Err(), io.ErrClosedPipe)
				require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
			} else {
				requireLeaseDirectoryEmpty(t, e)
			}
		})
	}
}

func testReceivedLeaseReadyReopen(t *testing.T, mode string) {
	t.Helper()
	e, _, client := leaseQueueFixture(t)
	failure := errors.New("injected " + mode)
	var events []string
	visit := func(stage string) error {
		snapshotDiskRequireLocked(t, e)
		require.Same(t, e.steppedLease, e.receivedLeases[10])
		require.Equal(t, 1, e.protectedReceivedFSMSnaps[10])
		events = append(events, stage)
		if stage == mode {
			return failure
		}
		return nil
	}
	fsm := &receiveBoundaryFSM{visit: visit}
	e.fsm = fsm
	cfg := OpenConfig{DataDir: e.dataDir, NodeID: e.nodeID, LocalID: e.localID, LocalAddress: e.localAddress, Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}, Bootstrap: true, StateMachine: &testStateMachine{}}
	if mode != "memory" {
		prepared, err := prepareOpenState(cfg)
		require.NoError(t, err)
		disk := prepared.disk
		e.recoveredIdentity = disk.VerifiedIdentity
		e.storage, e.persist = disk.Storage, &receiveBoundaryStorage{Storage: disk.Persist, visit: visit}
		e.rawNode = mustRawNode(t, disk.Storage, 1)
		e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
		e.transport.SetFSMSnapDir(e.fsmSnapDir)
	}
	wantValues := [][]byte{[]byte("received value")}
	stream := sendReceivedChunk(t, t.Context(), client, receivedChunk(t, 10, receivedValuePayload(t)))
	_, err := stream.CloseAndRecv()
	require.NoError(t, err)
	request := <-e.protectedPriorityStepCh
	ok := e.handleProtectedStep(request)
	err = e.Err()
	require.Equal(t, mode == "memory" || mode == "disk", ok, "%v", err)
	wantEvents := []string{"preflight", "save-snapshot", "wal", "sync", "restore", "durable"}
	if mode == "memory" {
		wantEvents = []string{"restore"}
	}
	for i, stage := range wantEvents {
		if stage == mode {
			wantEvents = wantEvents[:i+1]
			break
		}
	}
	require.Equal(t, wantEvents, events)
	if mode == "memory" || mode == "disk" {
		require.NoError(t, err)
		require.Empty(t, e.receivedLeases)
		require.Equal(t, wantValues, fsm.Applied())
		e.shutdown()
	} else {
		require.ErrorIs(t, err, failure)
		require.Nil(t, e.steppedLease)
		require.ErrorIs(t, e.Err(), failure)
	}
	require.Empty(t, e.receivedLeases)
	require.Zero(t, receivePinCount(e, 10))
	require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
	if mode == "memory" {
		return
	}
	requireReceivedLeaseRecovery(t, cfg, mode, wantValues)
}

func requireReceivedLeaseRecovery(t *testing.T, cfg OpenConfig, mode string, wantValues [][]byte) {
	t.Helper()
	if mode == "wal" {
		// SaveSnap succeeded before the WAL hard-state write failed.
		require.FileExists(t, filepath.Join(cfg.DataDir, snapDirName, "0000000000000002-000000000000000a.snap"))
	}
	recovered := &testStateMachine{}
	cfg.Bootstrap, cfg.StateMachine = false, recovered
	engine, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	// Stop the owner before inspecting its recovered MemoryStorage directly.
	require.NoError(t, engine.Close())
	want := uint64(1)
	if mode == "disk" || mode == "durable" || mode == "restore" {
		want = 10
		require.Equal(t, wantValues, recovered.Applied())
	} else {
		require.Empty(t, recovered.Applied())
	}
	s, err := engine.storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, want, snapshotIndex(s))
	hs, _, err := engine.storage.InitialState()
	require.NoError(t, err)
	require.Equal(t, want, hs.GetCommit())
}
