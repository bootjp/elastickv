package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestMVCCSnapshotRoutesBoundLegacyIDsAndWALInventory(t *testing.T) {
	maxID := strings.Repeat("x", int(maxPersistedPeerStr))
	address := "127.0.0.1:7001"
	sender := Peer{NodeID: 1, ID: maxID, Address: address, Suffrage: SuffrageVoter}
	route := mvccSenderRoute{ID: sender.ID, Address: sender.Address, Peers: []Peer{sender}}
	payload, err := encodeMVCCSenderRoute(raftpb.MsgSnap, route)
	require.NoError(t, err)
	decoded, err := decodeMVCCBinarySenderRoute(payload[1:])
	require.NoError(t, err)
	require.Equal(t, route, decoded)

	route.ID += "x"
	_, err = encodeMVCCSenderRoute(raftpb.MsgSnap, route)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	route.ID = sender.ID
	for id := uint64(2); id <= 4; id++ {
		peer := Peer{NodeID: id, ID: maxID[:len(maxID)-1] + strconv.FormatUint(id, 10), Address: address, Suffrage: SuffrageVoter}
		route.Peers = append(route.Peers, peer)
	}
	_, err = encodeMVCCSenderRoute(raftpb.MsgSnap, route)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	_, err = readMVCCSnapshotRoutePeers(bytes.NewReader(make([]byte, maxMVCCSnapshotInventoryBytes+1)))
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}

func TestMVCCPersistedLongPeerIDCanSendSnapshot(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	sender := f.node(t, 1, 3, f.after, &f.receipt)
	peers := []Peer{
		{NodeID: 1, ID: strings.Repeat("x", 257), Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter},
	}
	require.NoError(t, savePersistedPeers(sender.dataDir, 2, peers))
	persisted, found, err := LoadPersistedPeers(sender.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	sender.peers = makeSnapshotPeerMap(persisted)
	sender.localID, sender.localAddress = persisted[0].ID, persisted[0].Address
	receiver, address := serveMVCCSnapshotUpgradeReceiver(t, f, peers)
	sender.transport = NewGRPCTransport([]Peer{{NodeID: 2, ID: "n2", Address: address}})
	sender.transport.setSnapshotRoutesRequired(true)
	t.Cleanup(func() { require.NoError(t, sender.transport.Close()) })

	snapshot := raftTestSnapshot(3, 2, f.after.Voters, []byte{0, 0, 0, 0})
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
		Term: proto.Uint64(2), Snapshot: &snapshot}
	queue := make(chan dispatchRequest, 1)
	require.NoError(t, sender.queueOwnedDispatchRequest(queue, message, snapshotDispatchAttempt{}))
	request := testutil.Recv(t, queue, time.Second, "snapshot dispatch")
	defer func() { require.NoError(t, request.Close()) }()
	require.NoError(t, sender.dispatchTransport(t.Context(), request))
	queued := testutil.Recv(t, receiver.stepCh, time.Second, "snapshot from legacy peer ID")
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
	require.NoError(t, receiver.drainReady())
	require.Equal(t, uint64(3), receiver.AppliedIndex())
	require.Equal(t, peers[0], receiver.peers[1])
}

func TestMVCCSnapshotUpgradeGateAndLargeInventory(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	state, peers := largeSnapshotRoster(t, f.after.Voters)
	sender := f.node(t, 3, 2, f.after, &f.receipt)
	sender.peers = makeSnapshotPeerMap(peers)
	sender.localID, sender.localAddress = peers[2].ID, peers[2].Address
	snapshot := raftTestSnapshot(3, 2, state.Voters, []byte{0, 0, 0, 0})
	snapshot.Metadata.ConfState = state
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), Snapshot: &snapshot}
	req := dispatchRequest{msg: message}
	require.NoError(t, sender.captureMVCCSenderRoute(&req))
	require.Equal(t, peers, req.senderRoute.Peers)
	digest := sha256.Sum256(snapshot.Data)
	wire := signedSnapshotRoutes(t, f.auth[3], message, f.request.Participation, nil, req.senderRoute.Peers, digest)
	legacySnapshot := raftTestSnapshot(3, 2, f.after.Voters, snapshot.Data)
	legacyMessage := proto.CloneOf(&message)
	legacyMessage.Snapshot = &legacySnapshot
	legacyWire, err := f.auth[3].sign(*legacyMessage, mvccPeerParticipation{From: f.request.Participation}, digest)
	require.NoError(t, err)

	receiver, address := serveMVCCSnapshotUpgradeReceiver(t, f, peers[:3])
	require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, address, f.auth[2]))
	checkLegacySnapshotEndpoints(t, address, legacyWire)
	require.Empty(t, receiver.stepCh)
	require.Equal(t, uint64(2), receiver.rawNode.BasicStatus().GetCommit())

	outbound := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, outbound.Close()) })
	outbound.setSnapshotRoutesRequired(true)
	legacyAddress := serveLegacySnapshotReceiver(t, f.auth[2], wire)
	require.Equal(t, codes.Unimplemented, snapshotRouteCapabilityStatus(t, legacyAddress, f.auth[2]))
	outbound.UpsertPeer(Peer{NodeID: 2, ID: "n2", Address: legacyAddress})
	require.Equal(t, codes.Unimplemented, grpcStatusCode(outbound.Dispatch(t.Context(), wire)))

	outbound.UpsertPeer(Peer{NodeID: 2, ID: "n2", Address: address})
	require.NoError(t, outbound.Dispatch(t.Context(), wire))
	queued := testutil.Recv(t, receiver.stepCh, time.Second, "snapshot with signed inventory")
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
	require.NoError(t, receiver.drainReady())
	require.Equal(t, uint64(3), receiver.AppliedIndex())
	require.Equal(t, makeSnapshotPeerMap(peers), receiver.peers)
}

func TestMVCCSnapshotRouteCapabilityRequiresEnabledValidatedRoster(t *testing.T) {
	auth := newMVCCPromotionTestFixture(t).auth[1]
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	address := serveSnapshotUpgradeRPC(t, transport.Register)
	require.Equal(t, codes.FailedPrecondition, snapshotRouteCapabilityStatus(t, address, auth))
	transport.setStartupIngressBlocked(true)
	transport.setSnapshotRoutesRequired(true)
	require.Equal(t, codes.Unavailable, snapshotRouteCapabilityStatus(t, address, auth))
	transport.markSnapshotRouteCapabilityReady(auth, nil)
	require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, address, auth))
	_, err := snapshotRouteTestClient(t, address).CheckSnapshotRoutes(t.Context(), &pb.EtcdRaftSnapshotRouteProbe{})
	require.Equal(t, codes.InvalidArgument, grpcStatusCode(err))
	require.Equal(t, codes.Unavailable, snapshotRouteIngressStatus(t, address))
}

type blockingSnapshotRouteFSM struct{ *blockingApplyStateMachine }

func (*blockingSnapshotRouteFSM) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return nil, nil
}

func TestMVCCSnapshotRouteCapabilityAcrossTransportReuse(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	pinOfflineSnapshotLearner(t, &f, "new-learner")
	nodes, peers := newTransportTestNodes(t, 2)
	var engines []*Engine
	for _, node := range nodes {
		node.transport = NewGRPCTransport(peers)
		cfg := snapshotRouteAdmissionConfig(node, peers, f.auth[node.peer.NodeID])
		cfg.Transport = node.transport
		engines = append(engines, openSnapshotRouteStartupNode(t, cfg, node.lis))
	}
	leader := snapshotRouteTestLeader(t, engines)
	node := nodes[1]
	follower := engines[1]
	if follower == leader {
		node, follower = nodes[0], engines[0]
	}
	auth := f.auth[node.peer.NodeID]
	address := node.peer.Address
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	open := func(fsm StateMachine) *Engine {
		t.Helper()
		cfg := snapshotRouteStartupConfig(node, nil, auth)
		cfg.Bootstrap, cfg.Transport, cfg.StateMachine = false, node.transport, fsm
		e, err := Open(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, e.Close()) })
		require.NoError(t, e.WaitStarted(ctx))
		return e
	}
	require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, address, auth))
	require.NoError(t, follower.Close())
	require.Equal(t, codes.Unavailable, snapshotRouteCapabilityStatus(t, address, auth))

	fsm := &blockingSnapshotRouteFSM{&blockingApplyStateMachine{started: make(chan struct{}), release: make(chan struct{})}}
	follower = open(fsm)
	assert.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, address, auth), "rebound engine must publish capability")
	release := sync.OnceFunc(func() { close(fsm.release) })
	t.Cleanup(release)
	_, err := leader.Propose(ctx, []byte("block follower apply"))
	require.NoError(t, err)
	select {
	case <-fsm.started:
	case <-ctx.Done():
		t.Fatal("follower did not enter Apply")
	}
	closed := make(chan error, 1)
	go func() { closed <- follower.Close() }()
	select {
	case <-follower.closeCh:
	case <-ctx.Done():
		t.Fatal("follower did not receive the close request")
	}
	assert.Equal(t, codes.Unavailable, snapshotRouteCapabilityStatus(t, address, auth), "closing engine must stop signing before teardown")
	release()
	require.NoError(t, testutil.Recv(t, closed, 3*time.Second, "follower shutdown"))

	open(newSnapshotRouteAdmissionFSM())
	assert.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, address, auth))
	activateSnapshotRouteAdmission(t, leader, f.request)
	index, err := leader.AddLearner(ctx, "new-learner", "127.0.0.1:7009", 0)
	require.NoError(t, err, "AddLearner must be able to probe the reopened follower")
	require.Positive(t, index)
	require.True(t, mvccPeerIsLearner(leader.mvccPeerConf.Load(), DeriveNodeID("new-learner")))
}

func TestMVCCSnapshotRouteProbeRejectsWrongListener(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	outbound := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, outbound.Close()) })
	wrongGroup := *f.auth[2]
	wrongGroup.group++
	wrongLineage := *f.auth[2]
	wrongLineage.lineage[0]++
	for _, tc := range []struct {
		name string
		auth *MVCCPeerAuthentication
		code codes.Code
	}{
		{"right listener", f.auth[2], codes.OK},
		{"wrong group", &wrongGroup, codes.FailedPrecondition},
		{"wrong member", f.auth[3], codes.FailedPrecondition},
		{"wrong lineage", &wrongLineage, codes.Unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := NewGRPCTransport(nil)
			t.Cleanup(func() { require.NoError(t, remote.Close()) })
			remote.setSnapshotRoutesRequired(true)
			remote.markSnapshotRouteCapabilityReady(tc.auth, nil)
			address := serveSnapshotUpgradeRPC(t, remote.Register)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := outbound.probeSnapshotRouteCapability(ctx, f.auth[1], Peer{NodeID: 2, ID: "n2", Address: address})
			require.Equal(t, tc.code, grpcStatusCode(err))
			if tc.code == codes.Unknown {
				require.ErrorIs(t, err, errSnapshotRouteCapability)
			}
		})
	}
}

func TestMVCCSnapshotRouteAdmissionRejectsOldVoter(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	pinOfflineSnapshotLearner(t, &f, "new-learner")
	nodes, peers := newTransportTestNodes(t, 3)
	for _, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	legacy := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, legacy.Close()) })
	serveSnapshotUpgradeListener(t, nodes[2].lis, func(registrar grpc.ServiceRegistrar) {
		registerLegacySnapshotTransport(registrar, legacy)
	})
	require.Equal(t, codes.Unimplemented, snapshotRouteCapabilityStatus(t, peers[2].Address, f.auth[3]))
	var engines []*Engine
	for _, node := range nodes[:2] {
		cfg := snapshotRouteAdmissionConfig(node, peers, f.auth[node.peer.NodeID])
		engine := openSnapshotRouteStartupNode(t, cfg, node.lis)
		engines = append(engines, engine)
		require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, cfg.LocalAddress, f.auth[node.peer.NodeID]))
		require.Equal(t, codes.Unknown, snapshotRouteIngressStatus(t, cfg.LocalAddress))
	}
	leader := snapshotRouteTestLeader(t, engines)
	activateSnapshotRouteAdmission(t, leader, f.request)
	_, err := leader.AddLearner(t.Context(), "new-learner", "127.0.0.1:7009", 0)
	require.ErrorIs(t, err, errSnapshotRouteCapability)
	require.False(t, leader.hasPendingConfChange())
	_, err = leader.RemoveServer(t.Context(), peers[2].ID, 0)
	require.NoError(t, err, "the removed voter does not need to answer")
}

func TestMVCCSnapshotRouteAdmissionRequiresContinuingLearners(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	pinOfflineSnapshotLearner(t, &f, "new-learner")
	nodes, peers := newTransportTestNodes(t, 4)
	peers[3].Suffrage = SuffrageLearner
	var engines []*Engine
	for _, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
		state := testHardState(1, 1)
		snapshot := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
		snapshot.Metadata.ConfState.Learners = []uint64{4}
		require.NoError(t, saveMetadataFile(metadataFilePath(node.dir), state, snapshot))
		require.NoError(t, writeAndSyncFile(snapshotDataFilePath(node.dir), mustEncodeSnapshotData(t, nil)))
		require.NoError(t, savePersistedPeers(node.dir, 1, peers))
	}
	for _, node := range nodes[:3] {
		cfg := snapshotRouteAdmissionConfig(node, peers, f.auth[node.peer.NodeID])
		engines = append(engines, openSnapshotRouteStartupNode(t, cfg, node.lis))
	}
	leader := snapshotRouteTestLeader(t, engines)
	activateSnapshotRouteAdmission(t, leader, f.request)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err := leader.AddLearner(ctx, "new-learner", "127.0.0.1:7009", 0)
	cancel()
	require.ErrorIs(t, err, errSnapshotRouteCapability)
	require.False(t, leader.hasPendingConfChange())

	engines = append(engines, openSnapshotRouteStartupNode(t, snapshotRouteAdmissionConfig(nodes[3], peers, f.auth[4]), nodes[3].lis))
	ctx, cancel = context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	for _, engine := range engines {
		require.NoError(t, engine.WaitStarted(ctx))
		require.Equal(t, codes.Unknown, snapshotRouteIngressStatus(t, engine.localAddress))
	}
	leader = snapshotRouteTestLeader(t, engines[:3])
	index, err := leader.AddLearner(ctx, "new-learner", "127.0.0.1:7009", 0)
	require.NoError(t, err)
	require.Positive(t, index)
	require.True(t, mvccPeerIsLearner(leader.mvccPeerConf.Load(), DeriveNodeID("new-learner")))
}

func pinOfflineSnapshotLearner(t *testing.T, f *mvccPromotionTestFixture, learnerID string) {
	t.Helper()
	id := DeriveNodeID(learnerID)
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{5}, ed25519.SeedSize))
	public := ed25519.PublicKey(key[ed25519.SeedSize:])
	for _, auth := range f.auth[1:] {
		require.NotEqual(t, auth.peers[auth.member], public)
		auth.peers[id] = public
	}
}

func TestMVCCSnapshotRouteAdmissionRejectsUnpinnedOfflineLearner(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 2)
	var engines []*Engine
	for _, node := range nodes {
		node.transport = NewGRPCTransport(peers)
		cfg := snapshotRouteAdmissionConfig(node, peers, f.auth[node.peer.NodeID])
		cfg.Transport = node.transport
		engines = append(engines, openSnapshotRouteStartupNode(t, cfg, node.lis))
	}
	leader := snapshotRouteTestLeader(t, engines)
	activateSnapshotRouteAdmission(t, leader, f.request)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, peer := range peers {
		require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, peer.Address, f.auth[peer.NodeID]))
	}
	_, err := leader.AddLearner(ctx, "new-learner", "127.0.0.1:7009", 0)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	require.ErrorContains(t, err, "missing authenticated snapshot signer pin")
	require.False(t, leader.hasPendingConfChange())
}

// The route fixtures use the recording FSM's snapshot format. Publish the
// activation projection only when Raft applies the activation command.
type snapshotRouteAdmissionFSM struct {
	*mvccSnapshotRouteTestFSM
	applying   raftengine.AppliedEntryIdentity
	activation atomic.Pointer[raftengine.MVCCActivationIdentity]
}

func newSnapshotRouteAdmissionFSM() *snapshotRouteAdmissionFSM {
	return &snapshotRouteAdmissionFSM{mvccSnapshotRouteTestFSM: &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}}
}

func (*snapshotRouteAdmissionFSM) MVCCActivationConfigured() bool { return true }

func (f *snapshotRouteAdmissionFSM) SetApplyEntryIdentity(entry raftengine.AppliedEntryIdentity) {
	f.applying = entry
}

func (f *snapshotRouteAdmissionFSM) ClearApplyEntryIdentity() {
	f.applying = raftengine.AppliedEntryIdentity{}
}

func (f *snapshotRouteAdmissionFSM) Apply(data []byte) any {
	response := f.mvccSnapshotRouteTestFSM.Apply(data)
	command, matched, err := kv.DecodeMVCCActivationCommand(data)
	if !matched {
		return response
	}
	if err != nil {
		return err
	}
	if string(command.Authorization) != "test-all-members-and-drained-jobs" {
		return kv.ErrMVCCActivationUnauthorized
	}
	activation := raftengine.MVCCActivationIdentity{Group: command.Group, Lineage: command.Lineage,
		Index: f.applying.Index, Term: f.applying.Term, Digest: f.applying.Digest}
	f.activation.Store(&activation)
	return activation
}

func (f *snapshotRouteAdmissionFSM) MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error) {
	if activation := f.activation.Load(); activation != nil {
		return *activation, true, nil
	}
	return raftengine.MVCCActivationIdentity{}, false, nil
}

func snapshotRouteAdmissionConfig(node *transportTestNode, peers []Peer, auth *MVCCPeerAuthentication) OpenConfig {
	cfg := snapshotRouteStartupConfig(node, peers, auth)
	cfg.StateMachine = newSnapshotRouteAdmissionFSM()
	return cfg
}

func activateSnapshotRouteAdmission(t *testing.T, leader *Engine, request raftengine.LearnerSnapshotRequest) {
	t.Helper()
	conf, _, ok := leader.NativeConfigurationSnapshot()
	require.True(t, ok)
	raw, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{Group: request.Group, Lineage: request.Lineage,
		Configuration: conf, Authorization: []byte("test-all-members-and-drained-jobs")})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := leader.Propose(ctx, raw)
	require.NoError(t, err)
	activation := testutil.RequireType[raftengine.MVCCActivationIdentity](t, result.Response)
	require.Greater(t, activation.Index, conf.Index)
	require.Positive(t, activation.Term)
	entry := raftengine.NewAppliedEntryIdentity(activation.Index, activation.Term, int32(raftpb.EntryNormal), raw)
	require.Equal(t, entry.Digest, activation.Digest)
}

func snapshotRouteTestLeader(t *testing.T, engines []*Engine) *Engine {
	t.Helper()
	var leader *Engine
	require.Eventually(t, func() bool {
		i := slices.IndexFunc(engines, func(e *Engine) bool { return e.State() == raftengine.StateLeader })
		if i < 0 {
			return false
		}
		leader = engines[i]
		return true
	}, 5*time.Second, 20*time.Millisecond)
	return leader
}

func TestMVCCSnapshotRouteRestartCatchesUpAfterLearnerRemoval(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 4)
	for _, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	for i := range peers {
		peers[i].Suffrage = SuffrageVoter
	}
	peers[3].Suffrage = SuffrageLearner
	lagging := nodes[2]
	oldSnapshot := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
	oldSnapshot.Metadata.ConfState.Learners = []uint64{4}
	require.NoError(t, saveMetadataFile(metadataFilePath(lagging.dir), testHardState(1, 1), oldSnapshot))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(lagging.dir), mustEncodeSnapshotData(t, nil)))
	require.NoError(t, savePersistedPeers(lagging.dir, 1, peers))
	require.NoError(t, nodes[3].lis.Close())
	for _, node := range nodes[:2] {
		transport := NewGRPCTransport(nil)
		t.Cleanup(func() { require.NoError(t, transport.Close()) })
		transport.setSnapshotRoutesRequired(true)
		transport.markSnapshotRouteCapabilityReady(f.auth[node.peer.NodeID], nil)
		transport.SetHandler(func(context.Context, raftpb.Message) error { return nil })
		serveSnapshotUpgradeListener(t, node.lis, transport.Register)
		require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, node.peer.Address, f.auth[node.peer.NodeID]))
	}

	cfg := snapshotRouteStartupConfig(lagging, nil, f.auth[3])
	cfg.Bootstrap = false
	cfg.TickInterval = time.Minute
	replica := openSnapshotRouteStartupNode(t, cfg, lagging.lis)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.NoError(t, replica.WaitStarted(ctx))
	require.Contains(t, replica.currentConfiguration().Servers, raftengine.Server{ID: peers[3].ID,
		Address: peers[3].Address, Suffrage: string(SuffrageLearner)})

	// The leader has compacted through the removal. Its signed snapshot
	// carries the current roster and is sent through the versioned RPC.
	snap := raftTestSnapshot(2, 2, []uint64{1, 2, 3}, mustEncodeSnapshotData(t, nil))
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Term: proto.Uint64(2), Snapshot: &snap}
	wire, err := f.auth[1].signFrame(message, mvccPeerWireContext{SenderID: peers[0].ID, SenderAddress: peers[0].Address,
		SnapshotPeers: peers[:3], Payload: sha256.Sum256(snap.Data)})
	require.NoError(t, err)
	sender := NewGRPCTransport(peers[:3])
	t.Cleanup(func() { require.NoError(t, sender.Close()) })
	sender.setSnapshotRoutesRequired(true)
	require.NoError(t, sender.Dispatch(t.Context(), wire))
	require.Eventually(t, func() bool { return replica.AppliedIndex() == 2 }, 3*time.Second, 10*time.Millisecond)
	require.Len(t, replica.currentConfiguration().Servers, 3)
}

func TestMVCCSnapshotRouteStartupChecksPersistedInventoryBudget(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	for _, tc := range []struct {
		name       string
		bytesOver  int
		keepMaxIDs bool
	}{
		{name: "exact limit with alias headroom"},
		{name: "one byte over with alias headroom", bytesOver: 1},
		{name: "four maximum length legacy IDs", keepMaxIDs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, peers := newTransportTestNodes(t, 4)
			for _, node := range nodes {
				t.Cleanup(func() { _ = node.lis.Close() })
			}
			aliasHeadroom := 0
			for _, peer := range peers {
				aliasHeadroom += maxMVCCRouteAddressBytes - len(peer.Address)
			}
			fillLegacySnapshotRoster(peers, tc.bytesOver-aliasHeadroom, tc.keepMaxIDs)
			if !tc.keepMaxIDs {
				require.NoError(t, validateMVCCRouteInventoryBudget(peers))
			}
			nodes[0].peer = peers[0]
			cfg := snapshotRouteStartupConfig(nodes[0], peers, nil)
			cfg.factoryTransport = false
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			legacy, err := Open(ctx, cfg)
			require.NoError(t, err)
			require.NoError(t, legacy.Close())
			cfg.peerMVCCAuth, cfg.Bootstrap, cfg.Peers, cfg.factoryTransport = f.auth[1], false, nil, true
			cfg.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
			if tc.bytesOver == 0 && !tc.keepMaxIDs {
				openSnapshotRouteStartupNode(t, cfg, nodes[0].lis)
				require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, cfg.LocalAddress, f.auth[1]))
				return
			}
			engine, err := Open(ctx, cfg)
			if engine != nil {
				t.Cleanup(func() { require.NoError(t, engine.Close()) })
			}
			require.ErrorContains(t, err, "snapshot routes exceed WAL inventory size limit")
			require.ErrorContains(t, err, "reduce the committed roster with the previous release before upgrading")
			require.Nil(t, engine)
		})
	}
}

func fillLegacySnapshotRoster(peers []Peer, bytesOver int, keepMaxIDs bool) {
	size := 4
	for i := range peers {
		peers[i].ID = strings.Repeat(strconv.Itoa(i+1), int(maxPersistedPeerStr))
		size += walSnapshotPeerEntryOverhead + len(peers[i].ID) + len(peers[i].Address)
	}
	if !keepMaxIDs {
		last := &peers[len(peers)-1]
		last.ID = last.ID[size-maxMVCCSnapshotInventoryBytes-bytesOver:]
	}
}

type mvccSnapshotRouteTestFSM struct{ *testStateMachine }

func (*mvccSnapshotRouteTestFSM) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return nil, nil
}

func snapshotRouteStartupConfig(node *transportTestNode, peers []Peer, auth *MVCCPeerAuthentication) OpenConfig {
	return OpenConfig{GroupID: 7, NodeID: node.peer.NodeID, LocalID: node.peer.ID, LocalAddress: node.peer.Address,
		DataDir: node.dir, Peers: peers, Bootstrap: true, factoryTransport: true, peerMVCCAuth: auth,
		StateMachine: &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}, TickInterval: 20 * time.Millisecond}
}

func openSnapshotRouteStartupNode(t *testing.T, cfg OpenConfig, listener net.Listener) *Engine {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	serveSnapshotUpgradeListener(t, listener, engine.transport.Register)
	return engine
}

func snapshotRouteCapabilityStatus(t *testing.T, address string, auth *MVCCPeerAuthentication) codes.Code {
	t.Helper()
	client := snapshotRouteTestClient(t, address)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := client.CheckSnapshotRoutes(ctx, &pb.EtcdRaftSnapshotRouteProbe{
		GroupId: auth.group, MemberId: auth.member, Nonce: make([]byte, snapshotRouteNonceBytes),
	})
	return grpcStatusCode(err)
}

func snapshotRouteIngressStatus(t *testing.T, address string) codes.Code {
	t.Helper()
	client := snapshotRouteTestClient(t, address)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := client.Send(ctx, &pb.EtcdRaftMessage{Message: []byte{0xff}})
	return grpcStatusCode(err)
}

func snapshotRouteTestClient(t *testing.T, address string) pb.EtcdRaftClient {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return pb.NewEtcdRaftClient(conn)
}

func largeSnapshotRoster(t *testing.T, voters []uint64) (*raftpb.ConfState, []Peer) {
	t.Helper()
	state := &raftpb.ConfState{Voters: voters}
	peers := make([]Peer, 0, maxPersistedPeers)
	for _, id := range voters {
		digits := strconv.FormatUint(id, 10)
		peers = append(peers, Peer{NodeID: id, ID: "n" + digits, Address: "127.0.0.1:700" + digits, Suffrage: SuffrageVoter})
	}
	for id := uint64(len(peers) + 1); id <= uint64(maxPersistedPeers); id++ {
		name := strconv.FormatUint(id, 10)
		state.Learners = append(state.Learners, id)
		peers = append(peers, Peer{NodeID: id, ID: strings.Repeat("\x01", maxMVCCNewRouteIDBytes-len(name)) + name,
			Address: "127.0.0.1:7004", Suffrage: SuffrageLearner})
	}
	oldEncoding, err := json.Marshal(peers)
	require.NoError(t, err)
	require.Greater(t, len(oldEncoding), maxMVCCSenderRouteBytes)
	return state, peers
}

func serveMVCCSnapshotUpgradeReceiver(t *testing.T, f mvccPromotionTestFixture, voters []Peer) (*Engine, string) {
	t.Helper()
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	receiver.peers = makeSnapshotPeerMap(voters)
	testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm).StateMachine = &testStateMachine{}
	receiver.startedCh = make(chan struct{})
	close(receiver.startedCh)
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	transport.setSnapshotRoutesRequired(receiver.requiresMVCCSnapshotRoutes())
	transport.markSnapshotRouteCapabilityReady(receiver.peerMVCCAuth, nil)
	transport.SetSpoolDir(receiver.dataDir)
	transport.SetSnapshotPreflight(receiver.preflightTransportSnapshot)
	transport.SetHandler(receiver.handleTransportMessage)
	return receiver, serveSnapshotUpgradeRPC(t, transport.Register)
}

func checkLegacySnapshotEndpoints(t *testing.T, address string, wire raftpb.Message) {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := pb.NewEtcdRaftClient(conn)
	oldSender := NewGRPCTransport([]Peer{{NodeID: 2, ID: "n2", Address: address}})
	t.Cleanup(func() { require.NoError(t, oldSender.Close()) })
	require.Equal(t, codes.FailedPrecondition, grpcStatusCode(oldSender.Dispatch(t.Context(), wire)))
	body, err := proto.Marshal(&wire)
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: body})
	require.Equal(t, codes.FailedPrecondition, grpcStatusCode(err))
	oldSender.setSnapshotRoutesRequired(true)
	require.Equal(t, codes.FailedPrecondition, grpcStatusCode(oldSender.Dispatch(t.Context(), wire)))
}

func serveLegacySnapshotReceiver(t *testing.T, auth *MVCCPeerAuthentication, wire raftpb.Message) string {
	t.Helper()
	// The old receiver signed/verified the Raft message with unknown fields
	// intact. It decoded only the promotion and applied-index extensions.
	frame, err := decodeMVCCPeerFrame(wire.Context, len(auth.peers))
	require.NoError(t, err)
	require.NoError(t, auth.verifyMVCCPeerSignature(wire, frame, auth.peers[wire.GetFrom()]))
	require.NotEmpty(t, wire.ProtoReflect().GetUnknown())
	legacy := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, legacy.Close()) })
	legacy.SetSpoolDir(t.TempDir())
	legacy.SetHandler(func(context.Context, raftpb.Message) error {
		t.Error("upgraded sender used the legacy snapshot endpoint")
		return nil
	})
	return serveSnapshotUpgradeRPC(t, func(registrar grpc.ServiceRegistrar) {
		registerLegacySnapshotTransport(registrar, legacy)
	})
}

func registerLegacySnapshotTransport(registrar grpc.ServiceRegistrar, legacy *GRPCTransport) {
	desc := pb.EtcdRaft_ServiceDesc
	desc.Streams = slices.DeleteFunc(slices.Clone(desc.Streams), func(stream grpc.StreamDesc) bool {
		return stream.StreamName == "SendSnapshotWithRoutes"
	})
	desc.Methods = slices.DeleteFunc(slices.Clone(desc.Methods), func(method grpc.MethodDesc) bool {
		return method.MethodName == "CheckSnapshotRoutes"
	})
	registrar.RegisterService(&desc, legacy)
}

func serveSnapshotUpgradeRPC(t *testing.T, register func(grpc.ServiceRegistrar)) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	serveSnapshotUpgradeListener(t, listener, register)
	return listener.Addr().String()
}

func serveSnapshotUpgradeListener(t *testing.T, listener net.Listener, register func(grpc.ServiceRegistrar)) {
	t.Helper()
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
}

func TestMVCCSnapshotRouteStartupReplaysCommittedRemovalBeforeBudgetCheck(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "dns:///raft-b.example:7000", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "raft-c.example", Suffrage: SuffrageVoter},
		{NodeID: 4, ID: "n4", Address: "127.0.0.1:7004", Suffrage: SuffrageLearner},
	}
	fillLegacySnapshotRoster(peers, 0, true)
	// The roster fits on disk but exceeds the authenticated wire budget.
	require.ErrorIs(t, validateMVCCStartupRouteInventory(peers), errMVCCPeerParticipation)
	require.NoError(t, validateMVCCStartupRouteInventory(peers[:3]))
	cfg := OpenConfig{
		GroupID: f.request.Group, NodeID: 1, LocalID: peers[0].ID, LocalAddress: peers[0].Address,
		DataDir: t.TempDir(), TickInterval: time.Minute, factoryTransport: true,
		StateMachine: &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}, peerMVCCAuth: f.auth[1],
	}
	initial := raftTestSnapshot(1, 1, []uint64{1, 2, 3}, nil)
	initial.Metadata.ConfState.Learners = []uint64{4}
	seedMVCCSnapshotRouteReplay(t, cfg, peers, initial, raftpb.ConfChange{
		Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(4),
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	require.Equal(t, uint64(2), e.AppliedIndex())
	require.Len(t, e.currentConfiguration().Servers, 3)
	recovered, found, err := loadPersistedPeersState(cfg.DataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, peers[:3], recovered.Peers)
	_, err = e.transport.peerFor(4)
	require.ErrorIs(t, err, errTransportPeerUnknown)
}

var opaqueDNSRouteCases = []struct {
	name, address string
	valid         bool
}{
	{"opaque DNS", "dns:127.0.0.1:7000", true},
	{"missing port", "dns:127.0.0.1:", false},
	{"path", "dns:127.0.0.1:7000/path", false},
	{"query", "dns:127.0.0.1:7000?query", false},
	{"oversized", "dns:" + strings.Repeat("a", maxMVCCRouteAddressBytes) + ":7000", false},
}

func TestMVCCSnapshotRouteStartupChecksOpaqueDNS(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	for _, tc := range opaqueDNSRouteCases {
		t.Run(tc.name, func(t *testing.T) {
			peers := []Peer{
				{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
				{NodeID: 2, ID: "n2", Address: tc.address, Suffrage: SuffrageVoter},
			}
			cfg := OpenConfig{GroupID: f.request.Group, NodeID: 1, LocalID: peers[0].ID, LocalAddress: peers[0].Address,
				DataDir: t.TempDir(), Peers: peers, Bootstrap: true, StateMachine: &testStateMachine{}, TickInterval: time.Minute}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			legacy, err := Open(ctx, cfg)
			require.NoError(t, err)
			require.NoError(t, legacy.Close())

			cfg.peerMVCCAuth, cfg.Bootstrap, cfg.Peers, cfg.factoryTransport = f.auth[1], false, nil, true
			cfg.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
			e, err := Open(ctx, cfg)
			if e != nil {
				t.Cleanup(func() { require.NoError(t, e.Close()) })
			}
			if !tc.valid {
				require.ErrorIs(t, err, errMVCCPeerParticipation)
				return
			}
			require.NoError(t, err)
			route, err := e.transport.peerFor(2)
			require.NoError(t, err)
			require.Equal(t, tc.address, route.Address)
		})
	}
}

func TestMVCCSnapshotWireAcceptsLegacyDNSRoutes(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	for _, tc := range opaqueDNSRouteCases {
		t.Run(tc.name, func(t *testing.T) {
			peers := []Peer{
				{NodeID: 1, ID: "n1", Address: "dns:///raft-a.example:7001", Suffrage: SuffrageVoter},
				{NodeID: 2, ID: "n2", Address: "raft-b.example", Suffrage: SuffrageVoter},
				{NodeID: 3, ID: "n3", Address: tc.address, Suffrage: SuffrageVoter},
			}
			snap := raftTestSnapshot(2, 1, []uint64{1, 2, 3}, []byte("snapshot"))
			msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
				Term: proto.Uint64(2), Snapshot: &snap}
			wire, err := f.auth[1].signFrame(msg, mvccPeerWireContext{
				SenderID: peers[0].ID, SenderAddress: peers[0].Address,
				Payload: sha256.Sum256(snap.Data), SnapshotPeers: peers,
			})
			if !tc.valid {
				require.ErrorIs(t, err, errMVCCPeerParticipation)
				return
			}
			require.NoError(t, err)
			frame, err := f.auth[2].verify(wire)
			require.NoError(t, err)
			require.Equal(t, peers, frame.SnapshotPeers)
			e := &Engine{nodeID: 2, localID: "n2"}
			require.NoError(t, e.verifyMVCCSnapshotRoute(snap.Metadata.ConfState, peers[0], frame.SnapshotPeers))
		})
	}
}

func seedMVCCSnapshotRouteReplay(t *testing.T, cfg OpenConfig, peers []Peer, initial raftpb.Snapshot, change raftpb.ConfChange) {
	t.Helper()
	require.NoError(t, saveMetadataFile(metadataFilePath(cfg.DataDir), testHardState(1, 1), initial))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(cfg.DataDir), mustEncodeSnapshotData(t, nil)))
	require.NoError(t, savePersistedPeers(cfg.DataDir, 1, peers))
	disk, err := openDiskState(cfg, peers)
	require.NoError(t, err)
	body, err := proto.Marshal(&change)
	require.NoError(t, err)
	commit := testHardState(2, 2)
	require.NoError(t, disk.Persist.Save(&commit, []*raftpb.Entry{{
		Type: raftpb.EntryConfChange.Enum(), Index: proto.Uint64(2), Term: proto.Uint64(2), Data: body,
	}}))
	require.NoError(t, disk.Persist.Sync())
	require.NoError(t, closePersist(disk.Persist))
}
