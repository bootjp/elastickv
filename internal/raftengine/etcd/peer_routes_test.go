package etcd

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestMVCCPeerRoutePrecedence(t *testing.T) {
	committed := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003"}
	engine := &Engine{peers: make(map[uint64]Peer), transport: NewGRPCTransport(nil)}
	t.Cleanup(func() { require.NoError(t, engine.transport.Close()) })
	route := verifiedPeerRoute{peer: committed, term: 3, observedTerm: 3, enrollment: 2, participation: [32]byte{1}}
	route.peer.Address = "127.0.0.1:7103"
	require.True(t, engine.transport.rememberVerifiedRoute(route))
	engine.applyAddedPeer(committed.NodeID, committed, true) // missed enrollment
	require.Equal(t, committed, engine.peers[3])
	assertAddress := func(address string) {
		t.Helper()
		peer, err := engine.transport.peerFor(3)
		require.NoError(t, err)
		require.Equal(t, address, peer.Address)
	}
	assertAddress(route.peer.Address)

	stale := committed
	stale.Address = "127.0.0.1:7203"
	engine.upsertPeer(stale) // snapshot inventory or historical AddVoter
	assertAddress(route.peer.Address)
	engine.transport.reconcileSnapshotRouteIdentities(2, map[uint64]raftengine.LearnerSnapshotRequest{
		3: {AddedIndex: 1, Participation: [32]byte{2}},
	})
	assertAddress(route.peer.Address)
	engine.transport.reconcileSnapshotRouteIdentities(4, map[uint64]raftengine.LearnerSnapshotRequest{
		3: {AddedIndex: 4, Participation: [32]byte{3}},
	})
	assertAddress(stale.Address)

	route.term, route.observedTerm, route.enrollment, route.participation = 4, 4, 4, [32]byte{3}
	require.True(t, engine.transport.rememberVerifiedRoute(route))
	engine.publishCommittedPeer(committed, 4) // explicit committed address update
	assertAddress(committed.Address)
	require.False(t, engine.transport.rememberVerifiedRoute(route))
	route.term, route.observedTerm = 5, 5
	require.True(t, engine.transport.rememberVerifiedRoute(route))
	assertAddress(route.peer.Address)

	replacement := committed
	replacement.ID = "replacement"
	engine.upsertPeer(replacement)
	assertAddress(replacement.Address)
	require.False(t, engine.transport.rememberVerifiedRoute(route))
	engine.removePeer(3)
	_, err := engine.transport.peerFor(3)
	require.ErrorIs(t, err, errTransportPeerUnknown)
}

func TestMVCCSnapshotPrunesRemovedPeerDispatchers(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 1, f.before, nil)
	receiver.transport = NewGRPCTransport(nil)
	receiver.peerDispatchers = make(map[uint64]*peerQueues)
	receiver.dispatchCtx, receiver.dispatchCancel = context.WithCancel(t.Context())
	t.Cleanup(func() {
		receiver.dispatchCancel()
		receiver.dispatchWG.Wait()
		require.NoError(t, receiver.transport.Close())
	})
	voter := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	receiver.upsertPeer(voter)
	for id := uint64(3); id < 7; id++ {
		old := Peer{NodeID: id, ID: strconv.FormatUint(id, 10), Address: "127.0.0.1:7003", Suffrage: SuffrageLearner}
		receiver.upsertPeer(old)
		queue := receiver.peerDispatchers[id]
		require.NoError(t, receiver.publishSnapshotRoutes(receivedSnapshotInventory{members: []Peer{voter}, index: id}))
		require.Len(t, receiver.peers, 1)
		require.Len(t, receiver.peerDispatchers, 1)
		require.ErrorIs(t, queue.ctx.Err(), context.Canceled)
		_, err := receiver.transport.peerFor(id)
		require.ErrorIs(t, err, errTransportPeerUnknown)
	}
}

func TestMVCCMembershipProbeUsesVerifiedContinuingRoute(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	leader := f.node(t, 2, 2, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil)
	remote := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, remote.Close()) })
	remote.setSnapshotRoutesRequired(true)
	remote.markSnapshotRouteCapabilityReady(f.auth[1], nil)
	moved := serveSnapshotUpgradeRPC(t, remote.Register)
	old := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:1", Suffrage: SuffrageVoter}
	leader.peers = makeSnapshotPeerMap([]Peer{old})
	leader.transport = NewGRPCTransport([]Peer{old})
	t.Cleanup(func() { require.NoError(t, leader.transport.Close()) })

	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(2)}
	wire, err := f.auth[1].signFrame(heartbeat, mvccPeerWireContext{SenderID: old.ID, SenderAddress: moved})
	require.NoError(t, err)
	require.NoError(t, leader.stepAdmittedMessage(&wire))
	_ = advancePromotionTestReady(t, leader.rawNode, leader.storage)
	campaignMVCCPromotedLeader(t, leader, f.node(t, 1, 2, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	basic := leader.rawNode.BasicStatus()
	leader.status.State, leader.status.Term = raftengine.StateLeader, basic.GetTerm()
	leader.status.ConfigurationIndex = leader.currentConfigIndex()
	req := adminRequest{action: adminActionAddLearner, peer: old}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req.snapshotRoutes, err = leader.prepareSnapshotRouteAdmission(ctx, req)
	require.NoError(t, err)
	require.NoError(t, leader.checkSnapshotRouteAdmission(req))
	require.Equal(t, old, leader.peers[1])
	leader.setConfigIndex(req.snapshotRoutes.index + 1)
	require.ErrorIs(t, leader.checkSnapshotRouteAdmission(req), errSnapshotRouteCapability,
		"a changed configuration invalidates the probe even if the endpoints match")
}

func TestMVCCAddVoterUpdatesVerifiedRoute(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 2)
	keys := make(map[uint64][]byte, len(peers))
	for i, node := range nodes {
		oldID := node.peer.NodeID
		node.peer.NodeID = DeriveNodeID(node.peer.ID)
		peers[i] = node.peer
		keys[node.peer.NodeID] = f.auth[oldID].peers[oldID]
	}
	var engines []*Engine
	for i, node := range nodes {
		auth, err := NewMVCCPeerAuthentication(f.request.Group, f.request.Lineage, node.peer.NodeID, f.auth[i+1].key, keys)
		require.NoError(t, err)
		e := openSnapshotRouteStartupNode(t, snapshotRouteStartupConfig(node, peers, auth), node.lis)
		engines = append(engines, e)
	}
	leader := snapshotRouteTestLeader(t, engines)
	follower := engines[0]
	if follower == leader {
		follower = engines[1]
	}
	old, err := leader.transport.peerFor(follower.nodeID)
	require.NoError(t, err)
	leader.transport.rememberVerifiedRoute(verifiedPeerRoute{peer: old, term: leader.Status().Term})
	leader.transport.mu.RLock()
	verified := leader.transport.verifiedRoutes[old.NodeID]
	leader.transport.mu.RUnlock()
	require.Equal(t, old.Address, verified.peer.Address)

	t.Run("unavailable proposed self endpoint", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		before := leader.Status().ConfigurationIndex
		index, err := leader.AddVoter(ctx, leader.localID, "127.0.0.1:0", before)
		require.ErrorIs(t, err, errSnapshotRouteCapability)
		require.Zero(t, index)
		require.Equal(t, before, leader.Status().ConfigurationIndex)
		route, err := follower.transport.peerFor(leader.nodeID)
		require.NoError(t, err)
		require.Equal(t, leader.localAddress, route.Address)
	})

	t.Run("wrong proposed endpoint", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		wrong := serveSnapshotUpgradeRPC(t, leader.transport.Register)
		index, err := leader.AddVoter(ctx, old.ID, wrong, 0)
		require.ErrorIs(t, err, errSnapshotRouteCapability)
		require.Zero(t, index)
		route, err := leader.transport.peerFor(old.NodeID)
		require.NoError(t, err)
		require.Equal(t, old.Address, route.Address)
	})
	t.Run("capable proposed endpoint", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		moved := serveSnapshotUpgradeRPC(t, follower.transport.Register)
		index, err := leader.AddVoter(ctx, old.ID, moved, 0)
		require.NoError(t, err)
		entries, err := leader.storage.Entries(index, index+1, ^uint64(0))
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, raftpb.EntryConfChange, entries[0].GetType())
		var change raftpb.ConfChange
		require.NoError(t, proto.Unmarshal(entries[0].GetData(), &change))
		require.Equal(t, raftpb.ConfChangeUpdateNode, change.GetType())
		require.Equal(t, old.NodeID, change.GetNodeId())
		route, err := leader.transport.peerFor(old.NodeID)
		require.NoError(t, err)
		require.Equal(t, moved, route.Address)
		config, err := leader.Configuration(ctx)
		require.NoError(t, err)
		require.Contains(t, config.Servers, raftengine.Server{ID: old.ID, Address: moved, Suffrage: string(SuffrageVoter)})
	})
}

func TestMVCCSelfAddressUpdateAdvertisedAfterLeadershipTransfer(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 2)
	var engines []*Engine
	for _, node := range nodes {
		cfg := snapshotRouteStartupConfig(node, peers, f.auth[node.peer.NodeID])
		e, err := Open(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, e.Close()) })
		node.server = grpc.NewServer()
		e.transport.Register(node.server)
		go func() { _ = node.server.Serve(node.lis) }()
		t.Cleanup(node.server.Stop)
		engines = append(engines, e)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	leader := snapshotRouteTestLeader(t, engines)
	follower := engines[0]
	if leader == follower {
		follower = engines[1]
	}
	oldAddress := nodes[leader.nodeID-1].peer.Address
	newAddress := serveSnapshotUpgradeRPC(t, leader.transport.Register)
	index, err := leader.AddVoter(ctx, leader.localID, newAddress, 0)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return follower.AppliedIndex() >= index
	}, 3*time.Second, 10*time.Millisecond)

	nodes[leader.nodeID-1].server.Stop()
	require.NoError(t, leader.TransferLeadershipToServer(ctx, follower.localID, follower.localAddress))
	require.NoError(t, follower.TransferLeadershipToServer(ctx, leader.localID, newAddress))

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		follower.transport.mu.RLock()
		route := follower.transport.verifiedRoutes[leader.nodeID]
		follower.transport.mu.RUnlock()
		assert.Equal(collect, leader.Status().Term, route.term, "a signed advertisement must arrive in the new term")
		assert.Equal(collect, newAddress, route.peer.Address, "old listener %s has been retired", oldAddress)
	}, 3*time.Second, 10*time.Millisecond)
	result, err := leader.Propose(ctx, []byte("replicate via the updated address"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return follower.AppliedIndex() >= result.CommitIndex
	}, 3*time.Second, 10*time.Millisecond)
}

func TestMVCCVoterRouteConfigurationPublication(t *testing.T) {
	for _, tc := range []struct {
		name  string
		async bool
		v2    bool
	}{
		{name: "synchronous V1"},
		{name: "synchronous V2", v2: true},
		{name: "pipeline V1", async: true},
		{name: "pipeline V2", async: true, v2: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMVCCPromotionTestFixture(t)
			conf := raftpb.ConfState{Voters: []uint64{1, 2}}
			e := f.node(t, 2, 1, &conf, nil)
			old := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}
			e.transport = NewGRPCTransport(nil)
			t.Cleanup(func() { require.NoError(t, e.transport.Close()) })
			e.upsertPeer(old)
			verified := verifiedPeerRoute{peer: old, term: e.rawNode.BasicStatus().GetTerm()}
			verified.peer.Address = "127.0.0.1:7101"
			require.True(t, e.transport.rememberVerifiedRoute(verified))
			if tc.async {
				require.NoError(t, e.ensureSnapshotConfigurationHistory())
				e.storagePipeline = &engineStoragePipeline{
					configurationHistoryBudget: newStorageWorkBudget(pipelineControlBytes, pipelineControlItems),
				}
				t.Cleanup(e.storagePipeline.retireConfigurationHistory)
			}
			apply := func(index uint64, kind raftpb.ConfChangeType, peer Peer, explicit bool) {
				t.Helper()
				data, err := e.encodeMembershipChangeContext(adminRequest{addressSet: explicit}, kind, peer)
				require.NoError(t, err)
				v1 := &raftpb.ConfChange{Type: kind.Enum(), NodeId: proto.Uint64(peer.NodeID), Context: data}
				checkReplayedAddressUpdate(t, &conf, v1, tc.v2, index, verified.term, explicit || kind == raftpb.ConfChangeUpdateNode)
				switch {
				case tc.async:
					plan := &pipelineConfigurationPlan{configApplyPlan: configApplyPlan{index: index, previousConf: &conf, confState: conf}, v1: v1, term: verified.term}
					if tc.v2 {
						plan.v1, plan.v2 = nil, v1.AsV2()
					}
					require.NoError(t, e.publishPipelineConfiguration(plan))
				case tc.v2:
					e.applyConfigChangeV2(*v1.AsV2(), index, verified.term, conf)
				default:
					e.applyConfigChange(v1.GetType(), v1.GetNodeId(), data, index, verified.term, conf)
				}
			}
			assertRoute := func(want Peer) {
				t.Helper()
				got, err := e.transport.peerFor(old.NodeID)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}

			historical := old
			historical.Address = "127.0.0.1:7201"
			apply(2, raftpb.ConfChangeAddNode, historical, false)
			require.Equal(t, historical, e.peers[old.NodeID])
			assertRoute(verified.peer)

			updated := old
			updated.Address = "127.0.0.1:7301"
			apply(3, raftpb.ConfChangeUpdateNode, updated, false)
			require.Equal(t, updated, e.peers[old.NodeID])
			require.False(t, e.transport.rememberVerifiedRoute(verified))
			assertRoute(updated)

			retryPeer, addressUpdate, err := e.resolveMembershipProposalPeer(adminRequest{action: adminActionAddVoter}, old)
			require.NoError(t, err)
			require.False(t, addressUpdate)
			apply(4, raftpb.ConfChangeAddNode, retryPeer, addressUpdate)
			require.Equal(t, updated, e.peers[old.NodeID])
			assertRoute(updated)

			for i, kind := range []raftpb.ConfChangeType{raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeAddNode} {
				verified.term++
				require.True(t, e.transport.rememberVerifiedRoute(verified))
				apply(uint64(5+2*i), kind, updated, false)
				assertRoute(verified.peer)

				apply(uint64(6+2*i), kind, updated, true)
				require.False(t, e.transport.rememberVerifiedRoute(verified))
				assertRoute(updated)
			}

			verified.term++
			require.True(t, e.transport.rememberVerifiedRoute(verified))
			req := adminRequest{action: adminActionAddLearner, peer: old,
				snapshotRoutes: &snapshotRouteAdmission{peers: []Peer{verified.peer}}}
			peer, update, err := e.resolveMembershipProposalPeer(req, req.peer)
			require.NoError(t, err)
			require.True(t, update)
			require.Equal(t, verified.peer, peer)
			apply(9, raftpb.ConfChangeAddLearnerNode, peer, update)
			require.Equal(t, verified.peer, e.peers[old.NodeID])
			require.False(t, e.transport.rememberVerifiedRoute(verified))
			assertRoute(verified.peer)
		})
	}
}

func checkReplayedAddressUpdate(t *testing.T, conf *raftpb.ConfState, v1 *raftpb.ConfChange, v2 bool, index, term uint64, explicit bool) {
	t.Helper()
	entryType, change := raftpb.EntryConfChange, proto.Message(v1)
	if v2 {
		entryType, change = raftpb.EntryConfChangeV2, v1.AsV2()
	}
	payload, err := proto.Marshal(change)
	require.NoError(t, err)
	var replayed snapshotAddressUpdates
	require.NoError(t, replayed.replay(conf, []*raftpb.Entry{{
		Type: entryType.Enum(), Index: proto.Uint64(index), Term: proto.Uint64(term), Data: payload,
	}}))
	if explicit {
		require.Equal(t, snapshotAddressUpdate{index: index, term: term}, replayed[v1.GetNodeId()])
	} else {
		require.Empty(t, replayed)
	}
}

type routeReplayTestFSM struct {
	*promotionReceiptTestFSM
	transition *raftengine.MVCCLearnerPromotionTransition
}

func (f *routeReplayTestFSM) RecordAppliedMVCCConfiguration(_ uint64, _ []uint64, change raftengine.MVCCLearnerConfiguration) error {
	f.transition = change.Promotion
	return nil
}

func TestMVCCPromotionWALReplayAdvertisesLocalListener(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	old := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageLearner}
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		old,
	}
	fsm := &routeReplayTestFSM{promotionReceiptTestFSM: &promotionReceiptTestFSM{
		StateMachine: &testStateMachine{}, request: f.request, add: f.receipt.Add,
	}}
	transport := NewGRPCTransport(nil)
	listener := serveSnapshotUpgradeRPC(t, transport.Register)
	cfg := OpenConfig{GroupID: f.request.Group, NodeID: 3, LocalID: old.ID, LocalAddress: listener,
		DataDir: t.TempDir(), TickInterval: time.Minute, StateMachine: fsm,
		Transport: transport, peerMVCCAuth: f.auth[3], factoryTransport: true,
	}
	initial := raftTestSnapshot(1, 1, f.before.Voters, nil)
	initial.Metadata.ConfState = f.before
	old.Suffrage = SuffrageVoter
	peerContext, err := encodeConfChangeContext(1, old)
	require.NoError(t, err)
	change := raftpb.ConfChange{
		Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(3), Context: peerContext,
	}
	seedMVCCSnapshotRouteReplay(t, cfg, peers, initial, change)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	require.Equal(t, uint64(2), e.AppliedIndex())
	require.Equal(t, codes.OK, snapshotRouteCapabilityStatus(t, listener, f.auth[3]))
	require.Equal(t, &f.receipt.MVCCLearnerPromotionTransition, fsm.transition)
	e.mu.RLock()
	replayed := e.peers[3]
	e.mu.RUnlock()
	require.Equal(t, old.Address, replayed.Address)
	body, err := proto.Marshal(&change)
	require.NoError(t, err)
	f.receipt.Promotion = raftengine.NewAppliedEntryIdentity(2, 2, int32(raftpb.EntryConfChange), body)
	req := dispatchRequest{msg: raftpb.Message{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(3)},
		promotionProof: f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)}
	require.NoError(t, e.captureMVCCSenderRoute(&req))
	require.Equal(t, cfg.LocalAddress, req.senderRoute.Address)
}
