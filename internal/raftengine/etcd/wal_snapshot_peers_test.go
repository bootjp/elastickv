package etcd

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotPeersCrashDir = "ELASTICKV_TEST_WAL_SNAPSHOT_PEERS_CRASH_DIR"
	snapshotPeersCrashCut = "ELASTICKV_TEST_WAL_SNAPSHOT_PEERS_CRASH_CUT"
	snapshotPeersCommit   = 2
)

func TestWALSnapshotPeerInventoryCrashRecovery(t *testing.T) {
	for _, scenario := range []string{"before-commit", "after-sync", "token-after-sync", "missing-peer-file", "newer-peer-file",
		"same-index-conflict", "local-address-override", "digest-mismatch", "async-marker", "async-exchanged"} {
		t.Run(scenario, func(t *testing.T) {
			checkWALSnapshotPeerRecovery(t, scenario)
		})
	}
}

func walSnapshotPeerFixtures() (*raftpb.Snapshot, []Peer) {
	return &raftpb.Snapshot{
		Data: []byte{0, 0, 0, 0},
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(snapshotPeersCommit), Term: proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{3}}},
	}, []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageLearner},
	}
}

func TestPlainSnapshotPublicationRejectsReplacedDescriptor(t *testing.T) {
	dir := t.TempDir()
	snapshot, peers := walSnapshotPeerFixtures()
	local := peers[0]
	cfg := OpenConfig{DataDir: dir, NodeID: local.NodeID, LocalID: local.ID, LocalAddress: local.Address,
		StateMachine: &testStateMachine{}, Peers: []Peer{local}, Bootstrap: true}
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	before := snapshotIndex(&prepared.disk.LocalSnap)
	native := testutil.RequireType[*nativeRaftStorage](t, prepared.disk.Persist)
	native.snapshotPublicationHook = func(point string) {
		if point != "staged" {
			return
		}
		path := filepath.Join(native.snapDir, raftSnapshotFileName(snapshot))
		body, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, os.Rename(path, path+".original"))
		require.NoError(t, os.WriteFile(path, body, 0600))
	}
	err = persistReadyWithSnapshotPeers(native, etcdraft.Ready{Snapshot: snapshot,
		HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index}}, peers)
	require.ErrorContains(t, err, "destination changed")
	require.NoError(t, native.Close())
	cfg.Bootstrap = false
	reopened, err := prepareOpenState(cfg)
	require.NoError(t, err)
	require.Equal(t, before, snapshotIndex(&reopened.disk.LocalSnap))
	require.NoError(t, closePersist(reopened.disk.Persist))
}

func checkWALSnapshotPeerRecovery(t *testing.T, scenario string) {
	t.Helper()
	dir := t.TempDir()
	snapshot, received := walSnapshotPeerFixtures()
	old := []Peer{received[0], {NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter}}
	cfg := OpenConfig{DataDir: dir, NodeID: 1, LocalID: old[0].ID, LocalAddress: old[0].Address,
		StateMachine: &testStateMachine{}, Peers: old, Bootstrap: true, BootstrapSeed: old}
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	oldIndex := snapshotIndex(&prepared.disk.LocalSnap)
	require.Equal(t, uint64(1), oldIndex)
	require.NoError(t, closePersist(prepared.disk.Persist))

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWALSnapshotPeerInventoryCrashChild$")
	cmd.Env = append(os.Environ(), snapshotPeersCrashDir+"="+dir, snapshotPeersCrashCut+"="+scenario)
	output, err := cmd.CombinedOutput()
	var stopped *exec.ExitError
	require.ErrorAs(t, err, &stopped, "%s", output)
	require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, stopped.Sys()).Signal(), "%s", output)
	// The child never writes the peer file. Its old contents alone cannot
	// resolve member 3 if the new snapshot has become the WAL recovery base.
	live, found, err := loadPersistedPeersState(dir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, old, live.Peers)
	cfg.Bootstrap = false
	cfg.Peers = nil

	want, wantIndex := received, uint64(snapshotPeersCommit)
	selectedIndex := uint64(snapshotPeersCommit)
	switch scenario {
	case "async-marker":
		want, wantIndex, selectedIndex = old, live.Index, oldIndex
	case "before-commit":
		// saveSnapshotWithPeers alone does not create a pending owner.
		// Ordinary startup must not select or rewrite this ambiguous cut.
		checkUnownedWALSnapshotRecovery(t, cfg, live)
		return
	case "missing-peer-file":
		require.NoError(t, os.Remove(peersFilePath(dir)))
	case "newer-peer-file":
		want, wantIndex = old, snapshotPeersCommit+1
		require.NoError(t, savePersistedPeers(dir, wantIndex, want))
	case "same-index-conflict":
		conflict := append([]Peer(nil), received...)
		conflict[1].Address = "127.0.0.1:7993"
		require.NoError(t, savePersistedPeers(dir, snapshotPeersCommit, conflict))
		_, err := prepareOpenState(cfg)
		require.ErrorContains(t, err, "peer file differs from WAL snapshot peer inventory at the same index")
		return
	case "local-address-override":
		require.NoError(t, savePersistedPeers(dir, snapshotPeersCommit, received))
		want = append([]Peer(nil), received...)
		want[0].Address = "127.0.0.1:7991"
		cfg.LocalAddress = want[0].Address
	case "digest-mismatch":
		snapshot.Data = append(snapshot.Data, 0)
		require.NoError(t, snap.New(zap.NewNop(), filepath.Join(dir, snapDirName)).SaveSnap(snapshot))
		_, err := prepareOpenState(cfg)
		require.ErrorContains(t, err, "WAL snapshot peer inventory digest does not match selected snapshot")
		return
	}

	for range 2 {
		prepared, err := prepareOpenState(cfg)
		require.NoError(t, err)
		require.Equal(t, selectedIndex, snapshotIndex(&prepared.disk.LocalSnap))
		if scenario == "async-exchanged" {
			state, _, err := prepared.disk.Storage.InitialState()
			require.NoError(t, err)
			require.Equal(t, uint64(snapshotPeersCommit+1), state.GetCommit())
		}
		require.Equal(t, want, prepared.peers)
		require.Equal(t, wantIndex, prepared.peersIndex)
		require.NoError(t, closePersist(prepared.disk.Persist))
		live, found, err := loadPersistedPeersState(dir)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, wantIndex, live.Index)
		require.Equal(t, want, live.Peers)
		require.Equal(t, old, live.BootstrapSeed)
	}
}

func checkUnownedWALSnapshotRecovery(t *testing.T, cfg OpenConfig, live persistedPeers) {
	t.Helper()
	for range 2 {
		_, err := prepareOpenState(cfg)
		require.ErrorContains(t, err, "unowned WAL snapshot 2 above commit 1")
		unchanged, found, err := loadPersistedPeersState(cfg.DataDir)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, live, unchanged)
	}
}

func TestFactoryDispatchesToPeerRecoveredFromWALSnapshot(t *testing.T) {
	for _, scenario := range []string{"single-peer-file", "stale-multi-peer-file", "missing-peer-file", "wal-tail-learner", "wal-tail-voter"} {
		t.Run(scenario, func(t *testing.T) {
			checkDispatchToWALSnapshotPeer(t, scenario, false)
		})
	}
}

func TestOpenDispatchesToPeerRecoveredFromWALSnapshot(t *testing.T) {
	checkDispatchToWALSnapshotPeer(t, "stale-multi-peer-file", true)
}

func checkDispatchToWALSnapshotPeer(t *testing.T, scenario string, direct bool) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	remote := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, remote.Close()) })
	got := make(chan raftpb.Message, 1)
	remote.SetHandler(func(_ context.Context, msg raftpb.Message) error {
		select {
		case got <- msg:
		default:
		}
		return nil
	})
	server := grpc.NewServer()
	remote.Register(server)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	dir := t.TempDir()
	local := Peer{NodeID: DeriveNodeID("local"), ID: "local", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	learner := Peer{NodeID: DeriveNodeID("learner"), ID: "learner", Address: listener.Addr().String(), Suffrage: SuffrageLearner}
	removed := Peer{NodeID: DeriveNodeID("removed"), ID: "removed", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter}
	old := []Peer{local}
	if scenario == "stale-multi-peer-file" {
		old = append(old, removed)
	}
	prepared, err := prepareOpenState(OpenConfig{DataDir: dir, LocalID: local.ID, LocalAddress: local.Address,
		StateMachine: &testStateMachine{}, Peers: old, Bootstrap: true})
	require.NoError(t, err)
	switch scenario {
	case "wal-tail-learner", "wal-tail-voter":
		persistSnapshotPeerTestWALTail(t, prepared, learner, scenario == "wal-tail-voter")
	default:
		snapshot := raftTestSnapshot(snapshotPeersCommit, 2, []uint64{local.NodeID}, []byte{0, 0, 0, 0})
		snapshot.Metadata.ConfState.Learners = []uint64{learner.NodeID}
		ready := etcdraft.Ready{Snapshot: &snapshot, HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index}}
		require.NoError(t, persistReadyWithSnapshotPeers(prepared.disk.Persist, ready, []Peer{local, learner}))
	}
	require.NoError(t, closePersist(prepared.disk.Persist))
	if scenario == "missing-peer-file" {
		require.NoError(t, os.Remove(peersFilePath(dir)))
	}

	engine := openWALSnapshotPeerTestEngine(t, dir, local, old, direct)
	_, err = engine.transport.peerFor(removed.NodeID)
	require.ErrorIs(t, err, errTransportPeerUnknown)
	msg := testutil.Recv(t, got, 5*time.Second, "live dispatch to peer recovered from the WAL")
	require.Equal(t, local.NodeID, msg.GetFrom())
	require.Equal(t, learner.NodeID, msg.GetTo())
}

func openWALSnapshotPeerTestEngine(t *testing.T, dir string, local Peer, old []Peer, direct bool) *Engine {
	t.Helper()
	if direct {
		transport := NewGRPCTransport(old)
		t.Cleanup(func() { require.NoError(t, transport.Close()) })
		engine, err := Open(t.Context(), OpenConfig{
			DataDir: dir, LocalID: local.ID, LocalAddress: local.Address, StateMachine: &testStateMachine{},
			TickInterval: 10 * time.Millisecond, Transport: transport,
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
		return engine
	}

	type factoryOpenResult struct {
		result *raftengine.FactoryResult
		err    error
	}
	opened := make(chan factoryOpenResult, 1)
	go func() {
		result, err := NewFactory(FactoryConfig{TickInterval: 10 * time.Millisecond}).Create(raftengine.FactoryConfig{
			DataDir: dir, LocalID: local.ID, LocalAddress: local.Address, StateMachine: &testStateMachine{},
		})
		opened <- factoryOpenResult{result, err}
	}()
	open := testutil.Recv(t, opened, 5*time.Second, "factory startup before a remote voter responds")
	require.NoError(t, open.err)
	result := open.result
	require.NotNil(t, result.Close)
	t.Cleanup(func() {
		require.NoError(t, result.Engine.Close())
		require.NoError(t, result.Close())
	})
	require.NotNil(t, result.RegisterTransport)
	return testutil.RequireType[*Engine](t, result.Engine)
}

func persistSnapshotPeerTestWALTail(t *testing.T, prepared preparedOpenState, peer Peer, voter bool) {
	t.Helper()
	changeType := raftpb.ConfChangeAddLearnerNode
	if voter {
		changeType, peer.Suffrage = raftpb.ConfChangeAddNode, SuffrageVoter
	}
	ctx, err := encodeConfChangeContext(1, peer)
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChange{Type: changeType.Enum(), NodeId: proto.Uint64(peer.NodeID), Context: ctx})
	require.NoError(t, err)
	index := prepared.disk.LocalSnap.GetMetadata().GetIndex() + 1
	term := prepared.disk.LocalSnap.GetMetadata().GetTerm() + 1
	require.NoError(t, persistReadyToWAL(prepared.disk.Persist, etcdraft.Ready{
		HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(index)},
		Entries:   []*raftpb.Entry{{Index: proto.Uint64(index), Term: proto.Uint64(term), Type: raftpb.EntryConfChange.Enum(), Data: data}},
	}))
	require.NoError(t, prepared.disk.Persist.Sync())
	peers, found, err := LoadPersistedPeers(prepared.cfg.DataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, peers, 1)
}

func TestWALSnapshotPeerInventoryCrashChild(t *testing.T) {
	dir := os.Getenv(snapshotPeersCrashDir)
	if dir == "" {
		t.Skip("subprocess fixture")
	}
	logger := zap.NewNop()
	snapDir := filepath.Join(dir, snapDirName)
	selected, err := readWALRestoreState(logger, filepath.Join(dir, walDirName), snapDir)
	require.NoError(t, err)
	native, err := newNativeRaftStorage(logger, selected.w, snapDir)
	require.NoError(t, err)
	snapshot, received := walSnapshotPeerFixtures()
	cut := os.Getenv(snapshotPeersCrashCut)
	if point, ok := strings.CutPrefix(cut, "async-"); ok {
		native.snapshotPublicationHook = func(phase string) {
			if phase == point {
				stopSnapshotCrashProcess()
			}
		}
		entry := &raftpb.Entry{Term: snapshot.Metadata.Term, Index: proto.Uint64(snapshotPeersCommit + 1)}
		require.NoError(t, persistAsyncStorageAppendWithSnapshotPeers(native, &raftpb.Message{
			Type: raftpb.MsgStorageAppend.Enum(), To: proto.Uint64(etcdraft.LocalAppendThread),
			Snapshot: snapshot, Term: entry.Term, Commit: entry.Index, Entries: []*raftpb.Entry{entry},
		}, received))
		t.Fatal("async append missed requested crash boundary")
	}
	if cut == "token-after-sync" {
		handle, err := (&testStateMachine{}).Snapshot()
		require.NoError(t, err)
		crc, err := writeFSMSnapshotFile(handle, filepath.Join(dir, fsmSnapDirName), snapshotPeersCommit)
		require.NoError(t, err)
		require.NoError(t, handle.Close())
		snapshot.Data = encodeSnapshotToken(snapshotPeersCommit, crc)
	}
	if cut == "before-commit" {
		require.NoError(t, native.saveSnapshotWithPeers(snapshot, received))
	} else {
		ready := etcdraft.Ready{Snapshot: snapshot,
			HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index}}
		if cut == "newer-peer-file" {
			ready.Commit = proto.Uint64(snapshotPeersCommit + 1)
			ready.Entries = []*raftpb.Entry{{Index: ready.Commit, Term: ready.Term}}
		}
		require.NoError(t, persistReadyWithSnapshotPeers(native, ready, received))
		require.NoError(t, native.Sync())
	}
	stopSnapshotCrashProcess()
}
