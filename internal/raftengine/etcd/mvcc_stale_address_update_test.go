package etcd

import (
	"context"
	"crypto/sha256"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMVCCLateVoterAddressUpdatePreservesNewLeaderRoute(t *testing.T) {
	t.Run("sync", func(t *testing.T) { checkMVCCLateVoterAddressUpdate(t, false, "", "") })
	t.Run("async", func(t *testing.T) { checkMVCCLateVoterAddressUpdate(t, true, "", "") })
}

const lateAddressCrashDir = "ELASTICKV_TEST_LATE_ADDRESS_CRASH_DIR"
const lateAddressCrashState = "late-address-crash.json"

type lateAddressRestartState struct {
	ADir, BDir, NewAddress, OldAddress string
	Peers                              []Peer
	Receipt                            mvccWALRecoveryReceipt
	Index, Term                        uint64
}

func TestMVCCLateVoterAddressUpdateReelectsAfterRestart(t *testing.T) {
	for _, boundary := range []string{"wal-tail", "checkpoint"} {
		t.Run(boundary, func(t *testing.T) {
			for _, mode := range []string{"sync", "async"} {
				t.Run(mode, func(t *testing.T) { restartAfterLateAddressCrash(t, boundary, mode) })
			}
		})
	}
}

func TestMVCCLateVoterAddressUpdateCrashChild(t *testing.T) {
	dir := os.Getenv(lateAddressCrashDir)
	if dir == "" {
		t.Skip("requires the late address crash fixture")
	}
	checkMVCCLateVoterAddressUpdate(t, os.Getenv("ELASTICKV_TEST_LATE_ADDRESS_MODE") == "async",
		os.Getenv("ELASTICKV_TEST_LATE_ADDRESS_BOUNDARY"), dir)
}

func restartAfterLateAddressCrash(t *testing.T, boundary, mode string) {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCLateVoterAddressUpdateCrashChild$")
	cmd.Env = append(os.Environ(), "TMPDIR="+dir, lateAddressCrashDir+"="+dir,
		"ELASTICKV_TEST_LATE_ADDRESS_BOUNDARY="+boundary, "ELASTICKV_TEST_LATE_ADDRESS_MODE="+mode)
	out, err := cmd.CombinedOutput()
	var killed *exec.ExitError
	require.ErrorAs(t, err, &killed, "%s", out)
	status, ok := killed.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, status.Signal(), "%s", out)

	var crashed lateAddressRestartState
	require.NoError(t, readMVCCWALJournalRecord(dir, lateAddressCrashState, &crashed))
	var durable mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(crashed.BDir, mvccWALCommitFile, &durable))
	require.GreaterOrEqual(t, durable.Boundary.Commit, crashed.Index)
	if boundary == "checkpoint" {
		require.GreaterOrEqual(t, durable.Boundary.SnapshotIndex, crashed.Index)
	} else {
		require.Less(t, durable.Boundary.SnapshotIndex, crashed.Index)
	}
	f := newMVCCPromotionTestFixture(t)
	for _, auth := range f.auth[1:] {
		auth.group, auth.lineage = crashed.Receipt.Binding.Group, crashed.Receipt.Binding.Lineage
	}
	bPeer, aPeer := crashed.Peers[0], crashed.Peers[1]
	b := openLateAddressNode(t, crashed.BDir, bPeer.Address, f.auth[1],
		mvccSnapshotCrashJournal(crashed.BDir, crashed.Receipt), mode == "async", time.Minute, listenLateAddressUpdate(t, bPeer.Address))
	require.GreaterOrEqual(t, b.AppliedIndex(), crashed.Index)
	recovered, err := b.Configuration(t.Context())
	require.NoError(t, err)
	require.Contains(t, recovered.Servers, raftengine.Server{ID: aPeer.ID, Address: crashed.OldAddress, Suffrage: string(SuffrageVoter)})
	// A delayed advertisement from the restored route's own term cannot
	// displace it before A campaigns.
	replay := b.transport.rememberVerifiedRoute(verifiedPeerRoute{
		peer: Peer{NodeID: aPeer.NodeID, ID: aPeer.ID, Address: crashed.OldAddress},
		term: crashed.Term + 1,
	})

	aConfig := snapshotRouteStartupConfig(&transportTestNode{peer: aPeer, dir: crashed.ADir}, crashed.Peers, f.auth[2])
	aConfig.GroupID, aConfig.Bootstrap, aConfig.LocalAddress = f.auth[2].group, false, crashed.NewAddress
	a := openSnapshotRouteStartupNode(t, aConfig, listenLateAddressUpdate(t, crashed.NewAddress))
	// A is the only node campaigning. As a bootstrap voter it does not
	// advertise A-new on votes. B must route the reply to the new listener.
	require.Eventually(t, func() bool { return a.State() == raftengine.StateLeader }, 5*time.Second, 10*time.Millisecond,
		"A-new could not win an election with B after restart (A-old was %s)", crashed.OldAddress)
	require.False(t, replay, "the recovered term must reject a same-term address replay")
	require.Greater(t, a.Status().Term, crashed.Term+1)
	require.Equal(t, crashed.NewAddress, a.localAddress)
	checkLateAddressQuorum(t, a, b)
}

func checkMVCCLateVoterAddressUpdate(t *testing.T, async bool, boundary, crashDir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	nodes, peers := newTransportTestNodes(t, 3)
	for i, node := range nodes {
		peers[i].Suffrage = SuffrageVoter
		t.Cleanup(func() { _ = node.lis.Close() })
	}

	// B uses the authenticated WAL in both modes. Only B's apply mode varies.
	f := newMVCCPromotionTestFixture(t)
	b, base, receipt := openLateAddressUpdateFollower(t, nodes[0], peers, f, async, boundary, time.Minute)
	t.Setenv(snapshotEveryEnvVar, strconv.Itoa(defaultSnapshotEvery))
	var allowAppend atomic.Bool
	allowAppend.Store(true)
	b.transport.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
		if msg.GetType() == raftpb.MsgApp && !allowAppend.Load() {
			return status.Error(codes.Unavailable, "test partition of B's append stream")
		}
		return b.handleTransportMessage(ctx, msg)
	})

	aNode, cNode := nodes[1], nodes[2]
	aConfig := lateAddressUpdateSourceConfig(t, aNode, peers, f, base)
	aConfig.TickInterval = time.Minute
	a := openSnapshotRouteStartupNode(t, aConfig, aNode.lis)
	c := openSnapshotRouteStartupNode(t, lateAddressUpdateSourceConfig(t, cNode, peers, f, base), cNode.lis)
	require.Same(t, c, snapshotRouteTestLeader(t, []*Engine{a, c}))

	if boundary == "wal-tail" {
		// A real backup pin defers the async owner's configuration checkpoint.
		pin, err := c.ProposeAdmin(ctx, kv.EncodeBackupPinEntry(kv.BackupPinEntry{
			PinID: kv.BackupPinID{1}, ReadTS: 1, Deadline: time.Now().Add(time.Minute),
		}))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return b.AppliedIndex() >= pin.CommitIndex }, 5*time.Second, 10*time.Millisecond)
	}

	// Commit a real address update for A with A and C while B still serves probes.
	allowAppend.Store(false)
	oldListener := listenLateAddressUpdate(t, "127.0.0.1:0")
	oldAddress := oldListener.Addr().String()
	oldServer := serveLateAddressUpdate(t, oldListener, a.transport)
	index, err := c.AddVoter(ctx, a.localID, oldAddress, 0)
	require.NoError(t, err)
	term, err := c.storage.Term(index)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return a.AppliedIndex() >= index }, 5*time.Second, 10*time.Millisecond)
	require.Less(t, b.AppliedIndex(), index)

	// Keep A-old reachable through the election after A restarts at A-new.
	oldServer.Stop()
	require.NoError(t, a.Close())
	oldListener = listenLateAddressUpdate(t, oldAddress)
	newListener := listenLateAddressUpdate(t, "127.0.0.1:0")
	newAddress := newListener.Addr().String()
	aConfig.LocalAddress, aConfig.TickInterval = newAddress, 20*time.Millisecond
	restarted := openSnapshotRouteStartupNode(t, aConfig, newListener)
	oldServer = serveLateAddressUpdate(t, oldListener, restarted.transport)
	require.NoError(t, c.TransferLeadershipToServer(ctx, restarted.localID, oldAddress))
	require.Equal(t, term+1, restarted.Status().Term)
	require.Eventually(t, func() bool {
		b.transport.mu.RLock()
		route := b.transport.verifiedRoutes[restarted.nodeID]
		b.transport.mu.RUnlock()
		return route.term == term+1 && route.peer.Address == newAddress
	}, 5*time.Second, 10*time.Millisecond, "B must verify A-new before applying A-old")
	require.Less(t, b.AppliedIndex(), index)

	oldServer.Stop()
	allowAppend.Store(true)
	require.Eventually(t, func() bool { return b.AppliedIndex() >= index || b.currentError() != nil }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, b.currentError())
	configuration, err := b.Configuration(ctx)
	require.NoError(t, err)
	require.Contains(t, configuration.Servers, raftengine.Server{ID: restarted.localID, Address: oldAddress, Suffrage: string(SuffrageVoter)})
	route, err := b.transport.peerFor(restarted.nodeID)
	require.NoError(t, err)
	require.Equal(t, newAddress, route.Address, "the term-T update must preserve the verified term-(T+1) route")

	// With C offline, the proposal can only commit if B's ACK reaches A-new.
	require.NoError(t, c.Close())
	require.NoError(t, cNode.lis.Close())
	if boundary != "" {
		if boundary == "checkpoint" {
			require.Eventually(t, func() bool { return b.Status().LastSnapshotIndex >= index }, 5*time.Second, 10*time.Millisecond)
		} else {
			require.Less(t, b.Status().LastSnapshotIndex, index)
		}
		require.NoError(t, writeMVCCWALJournalRecord(crashDir, lateAddressCrashState, lateAddressRestartState{
			ADir: aNode.dir, BDir: nodes[0].dir, NewAddress: newAddress, OldAddress: oldAddress,
			Peers: peers, Receipt: receipt, Index: index, Term: term,
		}))
		stopSnapshotCrashProcess()
	}
	checkLateAddressQuorum(t, restarted, b)
}

func checkLateAddressQuorum(t *testing.T, leader, follower *Engine) {
	t.Helper()
	checkAddressRouteQuorum(t, t.Context(), leader, follower, "quorum after delayed update")
}

func checkAddressRouteQuorum(t *testing.T, ctx context.Context, leader, follower *Engine, value string) {
	t.Helper()
	require.NotEqual(t, leader.nodeID, follower.nodeID, "verify application on a distinct follower")
	data, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 3,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	proposalCtx, cancelProposal := context.WithTimeout(ctx, 3*time.Second)
	defer cancelProposal()
	result, err := proposeAfterStorageAdmission(proposalCtx, leader, data)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Positive(t, result.CommitIndex)
	require.Eventually(t, func() bool { return follower.AppliedIndex() >= result.CommitIndex }, 5*time.Second, 10*time.Millisecond)
}

func openLateAddressUpdateFollower(t *testing.T, node *transportTestNode, peers []Peer,
	f mvccPromotionTestFixture, async bool, boundary string, tick time.Duration,
) (*Engine, *raftpb.Snapshot, mvccWALRecoveryReceipt) {
	t.Helper()
	t.Setenv(snapshotEveryEnvVar, strconv.Itoa(defaultSnapshotEvery))
	activation, initial := seedMVCCStartupReceipt(t, node.dir)
	if boundary == "checkpoint" {
		t.Setenv(snapshotEveryEnvVar, "1")
	}
	for _, auth := range f.auth[1:] {
		auth.group, auth.lineage = initial.Binding.Group, initial.Binding.Lineage
	}
	journal := mvccSnapshotCrashJournal(node.dir, initial)
	require.NoError(t, journal.initialize(t.Context()))
	b := openLateAddressNode(t, node.dir, node.peer.Address, f.auth[1], journal, async, tick, node.lis)

	term := b.Status().Term + 1
	base := makeMVCCInstallSnapshot(t, node.dir, activation, term)
	payload, err := openBaselineSnapshotPayload(node.dir, base)
	require.NoError(t, err)
	base.Data, err = io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	base.Metadata.ConfState.Voters = []uint64{1, 2, 3}
	proof := snapshotRoutesPromotionProof(t, f.auth[1], f.receipt, snapshotCrashIndex-2, snapshotCrashIndex-1)
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1), Term: proto.Uint64(term), Snapshot: base}
	wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
		Payload: sha256.Sum256(base.Data), SenderID: peers[2].ID, SenderAddress: peers[2].Address, SnapshotPeers: peers,
	})
	require.NoError(t, err)
	require.NoError(t, b.handleTransportMessage(t.Context(), wire))
	require.Eventually(t, func() bool { return b.AppliedIndex() == snapshotCrashIndex && !b.ReadinessState().Restoring }, mvccLearnerTestWait, 10*time.Millisecond)
	return b, base, initial
}

func openLateAddressNode(t *testing.T, dir, addr string, auth *MVCCPeerAuthentication,
	journal *mvccWALJournal, async bool, tick time.Duration, listener net.Listener,
) *Engine {
	t.Helper()
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	tracker := kv.NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, journal, kv.WithActiveTimestampTracker(tracker))
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	cfg.LocalAddress, cfg.peerMVCCAuth, cfg.asyncMVCCStorage = addr, auth, async
	cfg.Transport, cfg.factoryTransport, cfg.TickInterval = NewGRPCTransport(nil), true, tick
	ctx, cancel := context.WithTimeout(t.Context(), mvccLearnerTestWait)
	defer cancel()
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	serveSnapshotUpgradeListener(t, listener, engine.transport.Register)
	require.Equal(t, async, engine.storagePipeline != nil)
	return engine
}

func lateAddressUpdateSourceConfig(t *testing.T, node *transportTestNode, peers []Peer,
	f mvccPromotionTestFixture, base *raftpb.Snapshot,
) OpenConfig {
	t.Helper()
	baseIndex := snapshotIndex(base)
	require.NoError(t, saveMetadataFile(metadataFilePath(node.dir), testHardState(base.Metadata.GetTerm(), baseIndex), *base))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(node.dir), mustEncodeSnapshotData(t, nil)))
	require.NoError(t, savePersistedPeers(node.dir, baseIndex, peers))
	auth := f.auth[node.peer.NodeID]
	cfg := snapshotRouteStartupConfig(node, peers, auth)
	cfg.GroupID, cfg.Bootstrap = auth.group, false
	return cfg
}

func listenLateAddressUpdate(t *testing.T, address string) net.Listener {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func serveLateAddressUpdate(t *testing.T, listener net.Listener, transport *GRPCTransport) *grpc.Server {
	t.Helper()
	server := grpc.NewServer()
	transport.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return server
}
