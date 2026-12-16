package etcd

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMVCCRetainedSnapshotCatchesUpVoterAfterLearnerRemoval(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "retained"
		if restart {
			name = "restart_requires_fresh_checkpoint"
		}
		t.Run(name, func(t *testing.T) { checkMVCCRetainedSnapshotCatchUp(t, restart) })
	}
}

func checkMVCCRetainedSnapshotCatchUp(t *testing.T, restart bool) {
	t.Helper()
	t.Setenv(snapshotEveryEnvVar, "4")
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 4)
	for i, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
		peers[i].Suffrage = SuffrageVoter
	}
	peers[3].Suffrage = SuffrageLearner
	for _, node := range nodes[:3] {
		seedRetainedSnapshotNode(t, node, peers)
	}

	gate := &retainedSnapshotReplicationGate{snapshots: make(chan raftpb.Message, 2)}
	gate.paused.Store(true)
	lagging, _ := openRetainedSnapshotNode(t, nodes[1], f.auth[2], gate)
	a, stopA := openRetainedSnapshotNode(t, nodes[0], f.auth[1], nil)
	c, stopC := openRetainedSnapshotNode(t, nodes[2], f.auth[3], nil)
	leader := snapshotRouteTestLeader(t, []*Engine{a, c})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, peers[1].Address, f.auth[2]))

	const checkpoint = uint64(5)
	for leader.AppliedIndex() < checkpoint {
		_, err := leader.Propose(ctx, []byte("before removal"))
		require.NoError(t, err)
	}
	for _, engine := range []*Engine{a, c} {
		require.Eventually(t, func() bool { return engine.Status().LastSnapshotIndex == checkpoint }, 4*time.Second, 10*time.Millisecond)
	}
	first, err := leader.storage.FirstIndex()
	require.NoError(t, err)
	require.Greater(t, first, lagging.AppliedIndex()+1)
	retained, err := leader.storage.Snapshot()
	require.NoError(t, err)
	require.Contains(t, retained.GetMetadata().GetConfState().GetLearners(), peers[3].NodeID)
	removed, err := leader.RemoveServer(ctx, peers[3].ID, 0)
	require.NoError(t, err)
	require.Greater(t, removed, checkpoint)
	require.Equal(t, checkpoint, leader.Status().LastSnapshotIndex)

	if restart {
		for _, engine := range []*Engine{a, c} {
			require.Eventually(t, func() bool { return engine.AppliedIndex() >= removed }, 4*time.Second, 10*time.Millisecond)
		}
		stopA()
		stopC()
		a = reopenRetainedSnapshotNode(t, nodes[0], f.auth[1])
		c = reopenRetainedSnapshotNode(t, nodes[2], f.auth[3])
		leader = snapshotRouteTestLeader(t, []*Engine{a, c})
		require.Equal(t, checkpoint, leader.Status().LastSnapshotIndex)
	}

	gate.paused.Store(false)
	for range 2 {
		msg := testutil.Recv(t, gate.snapshots, 5*time.Second, "signed snapshot after learner removal")
		frame, err := f.auth[2].verify(msg)
		require.NoError(t, err)
		wantPeers := peers
		if restart {
			require.GreaterOrEqual(t, snapshotIndex(msg.GetSnapshot()), removed)
			wantPeers = peers[:3]
		} else {
			require.Equal(t, checkpoint, snapshotIndex(msg.GetSnapshot()))
		}
		require.ElementsMatch(t, wantPeers, frame.SnapshotPeers)
		require.NoError(t, validateSnapshotPeerMembership(msg.GetSnapshot().GetMetadata().GetConfState(), frame.SnapshotPeers))
	}
	require.Eventually(t, func() bool { return lagging.AppliedIndex() >= removed }, 4*time.Second, 10*time.Millisecond)
	require.Len(t, lagging.currentConfiguration().Servers, 3)
}

func seedRetainedSnapshotNode(t *testing.T, node *transportTestNode, peers []Peer) {
	t.Helper()
	base := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
	base.Metadata.ConfState.Learners = []uint64{peers[3].NodeID}
	require.NoError(t, saveMetadataFile(metadataFilePath(node.dir), testHardState(1, 1), base))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(node.dir), mustEncodeSnapshotData(t, nil)))
	require.NoError(t, savePersistedPeers(node.dir, 1, peers))
}

type retainedSnapshotReplicationGate struct {
	paused    atomic.Bool
	attempts  atomic.Uint64
	snapshots chan raftpb.Message
}

func (g *retainedSnapshotReplicationGate) wrap(handler MessageHandler) MessageHandler {
	return func(ctx context.Context, msg raftpb.Message) error {
		if g.paused.Load() {
			// Drop Raft messages while keeping the capability RPC's connection usable.
			return nil
		}
		if msg.GetType() == raftpb.MsgSnap {
			select {
			case g.snapshots <- *proto.CloneOf(&msg):
			case <-ctx.Done():
				return ctx.Err()
			}
			if g.attempts.Add(1) == 1 {
				return status.Error(codes.Unavailable, "retry the first snapshot")
			}
		}
		return handler(ctx, msg)
	}
}

func openRetainedSnapshotNode(t *testing.T, node *transportTestNode, auth *MVCCPeerAuthentication, gate *retainedSnapshotReplicationGate) (*Engine, func()) {
	t.Helper()
	cfg := snapshotRouteStartupConfig(node, nil, auth)
	cfg.Bootstrap = false
	cfg.ElectionTick, cfg.HeartbeatTick = 30, 1
	if gate != nil {
		cfg.ElectionTick = 3000
	}
	engine, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	if gate != nil {
		engine.transport.SetHandler(gate.wrap(engine.handleTransportMessage))
	}
	server := grpc.NewServer()
	engine.transport.Register(server)
	go func(listener net.Listener) { _ = server.Serve(listener) }(node.lis)
	stop := sync.OnceFunc(func() {
		server.Stop()
		require.NoError(t, engine.Close())
	})
	t.Cleanup(stop)
	return engine, stop
}

func reopenRetainedSnapshotNode(t *testing.T, node *transportTestNode, auth *MVCCPeerAuthentication) *Engine {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", node.peer.Address)
	require.NoError(t, err)
	node.lis = listener
	engine, _ := openRetainedSnapshotNode(t, node, auth, nil)
	return engine
}

func TestMVCCAsyncCheckpointRetainsRosterCapturedBeforeRemoval(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	const checkpoint = uint64(3)
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 4, ID: "n4", Address: "127.0.0.1:7004", Suffrage: SuffrageLearner},
	}
	storage := etcdraft.NewMemoryStorage()
	base := raftTestSnapshot(checkpoint-1, 1, []uint64{1, 2}, nil)
	base.Metadata.ConfState.Learners = []uint64{4}
	require.NoError(t, storage.ApplySnapshot(&base))
	require.NoError(t, storage.Append([]*raftpb.Entry{{Index: proto.Uint64(checkpoint), Term: proto.Uint64(1)}}))
	p := &engineStoragePipeline{
		snapshotBudget: newStorageWorkBudget(1<<20, 2), diskBulk: newStorageWorkBudget(1<<20, 2),
		snapshotPins: make(map[*pipelineSnapshotPlan]uint64),
	}
	e := &Engine{
		nodeID: 1, localID: peers[0].ID, localAddress: peers[0].Address, peerMVCCAuth: f.auth[1],
		peers: makeSnapshotPeerMap(peers), storage: storage, storagePipeline: p,
	}
	plan := &pipelineSnapshotPlan{files: &pipelineSnapshotFiles{}}
	require.NoError(t, e.capturePipelineSnapshotTuple(plan, checkpoint))
	delete(e.peers, 4)
	e.setConfigIndex(checkpoint + 1)
	e.mvccPeerConf.Store(&raftpb.ConfState{Voters: []uint64{1, 2}})
	require.NoError(t, e.publishPipelineCheckpoint(plan))
	p.diskDeferred[0].retire()
	plan.files.unpin(checkpoint)
	for _, permit := range plan.permits {
		permit.Release()
	}

	published, err := storage.Snapshot()
	require.NoError(t, err)
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Snapshot: published}
	require.False(t, e.deferSnapshotForNewMember(msg))
	req := dispatchRequest{msg: msg}
	require.NoError(t, e.captureMVCCSenderRoute(&req))
	require.ElementsMatch(t, peers, req.senderRoute.Peers)

	e.rememberSnapshotRoster(published, nil)
	require.True(t, e.deferSnapshotForNewMember(msg))
	require.True(t, e.hasSnapshotDemand(checkpoint))
}
