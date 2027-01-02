package etcd

import (
	"context"
	"crypto/sha256"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCSnapshotRoutesRequireAcceptedReady(t *testing.T) {
	for _, scenario := range []string{"stale-index", "stale-term", "recipient-absent", "log-match"} {
		t.Run(scenario, func(t *testing.T) {
			checkSnapshotWithoutReady(t, scenario)
		})
	}
}

func checkSnapshotWithoutReady(t *testing.T, scenario string) {
	t.Helper()
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 1, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil)
	receiver.applied = 1
	receiverFSM := testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm)
	receiverFSM.StateMachine = &testStateMachine{}
	receiverFSM.request.Peer = 4
	live := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	local := Peer{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter}
	receiver.peers = makeSnapshotPeerMap([]Peer{live, local})
	require.NoError(t, savePersistedPeers(receiver.dataDir, 1, []Peer{live, local}))
	receiver.transport = NewGRPCTransport([]Peer{live, local})
	defer func() { require.NoError(t, receiver.transport.Close()) }()
	live.Address = "127.0.0.1:7991"
	extra := Peer{NodeID: 4, ID: "n4", Address: "127.0.0.1:7004", Suffrage: SuffrageLearner}
	index, term, messageTerm := uint64(2), uint64(1), uint64(2)
	voters := []uint64{1, 2}
	peers := []Peer{live, local, extra}
	wantApplied := uint64(1)
	switch scenario {
	case "stale-index":
		index = 1
	case "stale-term":
		require.NoError(t, receiver.storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(1)}))
		receiver.rawNode = promotionTestRawNode(t, 2, 1, receiver.storage)
		messageTerm = 1
	case "recipient-absent":
		voters, peers = []uint64{1}, []Peer{live, extra}
	case "log-match":
		require.NoError(t, receiver.storage.Append([]*raftpb.Entry{{Index: proto.Uint64(index), Term: proto.Uint64(term)}}))
		receiver.rawNode = promotionTestRawNode(t, 2, 1, receiver.storage)
		wantApplied = index
	}

	proof := snapshotRoutesPromotionProof(t, f.auth[1], f.receipt, 3, 4)
	snapshot := &raftpb.Snapshot{Data: []byte{0, 0, 0, 0}, Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(index), Term: proto.Uint64(term),
		ConfState: &raftpb.ConfState{Voters: voters, Learners: []uint64{4}},
	}}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(messageTerm), Snapshot: snapshot}
	wire := signedSnapshotRoutes(t, f.auth[3], message, f.request.Participation, proof, peers, sha256.Sum256(snapshot.Data))
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
	queued := <-receiver.stepCh
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
	require.NotNil(t, receiver.snapshotRoutes, "authentication must stage the actual candidate")
	require.NoError(t, receiver.drainReady())
	require.Nil(t, receiver.snapshotRoutes)
	require.Equal(t, wantApplied, receiver.AppliedIndex())
	require.Len(t, receiver.peers, 2)
	require.Equal(t, "127.0.0.1:7001", receiver.peers[1].Address)
	route, err := receiver.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:7001", route.Address)
	persisted, found, err := loadPersistedPeersState(receiver.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(1), persisted.Index)
	require.Len(t, persisted.Peers, 2)
}

func TestAuthenticatedAsyncMVCCSnapshotPublishesAndRecoversRoutes(t *testing.T) {
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	journal := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, journal.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, journal)
	t.Cleanup(func() { _ = st.Close() })
	f := newMVCCPromotionTestFixture(t)
	issuer, sender := *f.auth[1], *f.auth[3]
	issuer.group, issuer.lineage = initial.Binding.Group, initial.Binding.Lineage
	sender.group, sender.lineage = issuer.group, issuer.lineage
	cfg.peerMVCCAuth, cfg.asyncMVCCStorage = &issuer, true
	cfg.Transport = NewGRPCTransport(nil)
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	require.NotNil(t, e.storagePipeline)
	status := e.Status()
	moved, replies := mvccElectionReplyEndpoint(t)
	proof := snapshotRoutesPromotionProof(t, &issuer, f.receipt, snapshotCrashIndex+1, snapshotCrashIndex+2)
	peers := []Peer{
		{NodeID: 1, ID: cfg.LocalID, Address: cfg.LocalAddress, Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageLearner},
	}
	state := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	stale := &raftpb.Snapshot{Data: []byte("stale"), Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: state,
	}}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1),
		Term: proto.Uint64(status.Term + 1), Snapshot: stale}
	address := serveSnapshotUpgradeRPC(t, e.transport.Register)
	outbound := NewGRPCTransport([]Peer{{NodeID: 1, ID: cfg.LocalID, Address: address}})
	t.Cleanup(func() { require.NoError(t, outbound.Close()) })
	outbound.setSnapshotRoutesRequired(true)
	signSnapshot := func(payload []byte) raftpb.Message {
		t.Helper()
		wire, err := sender.signFrame(message, mvccPeerWireContext{
			Participation: mvccPeerParticipation{From: f.request.Participation},
			Promotion:     proof, Payload: sha256.Sum256(payload), SenderID: "n3",
			SenderAddress: moved, SnapshotPeers: peers,
		})
		require.NoError(t, err)
		return wire
	}
	stalePath := fsmSnapPath(e.fsmSnapDir, snapshotIndex(stale))
	original, err := os.ReadFile(stalePath)
	require.NoError(t, err)
	tampered := signSnapshot([]byte("different payload"))
	require.Error(t, outbound.Dispatch(t.Context(), tampered))
	require.Equal(t, status.Term, e.Status().Term)
	require.NoError(t, outbound.Dispatch(t.Context(), signSnapshot(stale.Data)))
	ack := testutil.Recv(t, replies, 5*time.Second, "obsolete async snapshot acknowledgment")
	require.Equal(t, raftpb.MsgAppResp, ack.GetType())
	require.GreaterOrEqual(t, ack.GetIndex(), snapshotIndex(stale))
	retained, err := os.ReadFile(fsmSnapPath(e.fsmSnapDir, snapshotIndex(stale)))
	require.NoError(t, err)
	require.Equal(t, original, retained)
	require.Eventually(t, func() bool { return e.Status().Term >= message.GetTerm() && !e.ReadinessState().Restoring }, 5*time.Second, 10*time.Millisecond)
	e.mu.RLock()
	staleRoutes := clonePeerMap(e.peers)
	e.mu.RUnlock()
	require.NotContains(t, staleRoutes, uint64(2))
	require.NotContains(t, staleRoutes, uint64(3))

	// The sender joined after the snapshot's membership was captured.
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, message.GetTerm()+1)
	snapshot.Metadata.ConfState = state
	message.Term, message.Snapshot = snapshot.Metadata.Term, snapshot
	payload, err := openBaselineSnapshotPayload(dir, snapshot)
	require.NoError(t, err)
	data, err := io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	snapshot.Data = data
	require.NoError(t, outbound.Dispatch(t.Context(), signSnapshot(data)))
	require.Eventually(t, func() bool {
		return e.AppliedIndex() >= snapshotCrashIndex && !e.ReadinessState().Restoring || e.currentError() != nil
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, e.currentError())
	e.mu.RLock()
	installedRoutes := clonePeerMap(e.peers)
	e.mu.RUnlock()
	require.Equal(t, peers[1], installedRoutes[2])
	require.NotContains(t, installedRoutes, uint64(3), "the active sender was absent from the installed configuration")
	route, err := e.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, moved, route.Address)
	require.NoError(t, e.Close())
	require.True(t, e.storagePipeline.quorumWrites.suspended, "exchanging the WAL must suspend receipt participation")
	require.NoError(t, st.Close())

	// Simulate losing the separate peer-file publication after generation
	// selection. The journal must have sealed the resolved membership.
	require.NoError(t, writeCurrentPersistedPeers(dir, initial.Boundary.SnapshotIndex, peers[:1]))
	journal = mvccSnapshotCrashJournal(dir, initial)
	st, cfg = openMVCCSnapshotTarget(t, dir, owner, journal)
	defer func() { require.NoError(t, st.Close()) }()
	cfg.peerMVCCAuth = &issuer
	cfg.LocalAddress = "127.0.0.1:7991"
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	peers[0].Address = cfg.LocalAddress
	require.Equal(t, peers, prepared.peers)
	require.Equal(t, uint64(snapshotCrashIndex), prepared.peersIndex)
}

func snapshotRoutesPromotionProof(t *testing.T, issuer *MVCCPeerAuthentication, receipt raftengine.MVCCLearnerPromotionReceipt,
	add, promote uint64,
) []byte {
	t.Helper()
	before := raftengine.NativeConfiguration{Index: add, Voters: []uint64{1}, Learners: []uint64{3}}
	after := raftengine.NativeConfiguration{Index: promote, Voters: []uint64{1, 3}}
	transition := mvccPromotionTransition(&before, after)
	require.NotNil(t, transition)
	receipt.MVCCLearnerPromotionTransition = *transition
	receipt.Add.Index, receipt.Promotion.Index = add, promote
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(issuer.promotionStatement(receipt, 1), issuer.key)
	require.NoError(t, err)
	return wire
}

func signedSnapshotRoutes(t *testing.T, sender *MVCCPeerAuthentication, msg raftpb.Message, participation [32]byte,
	proof []byte, peers []Peer, digest [32]byte,
) raftpb.Message {
	t.Helper()
	wire, err := sender.signFrame(msg, mvccPeerWireContext{Participation: mvccPeerParticipation{From: participation},
		Promotion: proof, Payload: digest, SenderID: "n3", SenderAddress: "127.0.0.1:7003", SnapshotPeers: peers})
	require.NoError(t, err)
	return wire
}

func TestMVCCSnapshotDispatchRejectsUnavailableInventory(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	sender := f.node(t, 3, 2, f.after, &f.receipt)
	sender.localID, sender.localAddress = "n3", "127.0.0.1:7003"
	sender.peers = map[uint64]Peer{
		1: {NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"},
		3: {NodeID: 3, ID: sender.localID, Address: sender.localAddress},
	}
	state := &raftpb.ConfState{Voters: []uint64{1, 3}, Learners: []uint64{4}}
	req := dispatchRequest{msg: raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1),
		Term: proto.Uint64(2), Snapshot: &raftpb.Snapshot{Data: []byte("snapshot"),
			Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2), Term: proto.Uint64(2), ConfState: state}}}}
	require.ErrorIs(t, sender.captureMVCCSenderRoute(&req), errMVCCPeerParticipation)
	require.Empty(t, req.senderRoute)
}

func TestMVCCQueuedSnapshotRetainsInventoryFromAuthorizedVoter(t *testing.T) {
	for _, from := range []uint64{1, 3} {
		t.Run(strconv.FormatUint(from, 10), func(t *testing.T) {
			checkMVCCQueuedSnapshotInventory(t, from)
		})
	}
}

func checkMVCCQueuedSnapshotInventory(t *testing.T, from uint64) {
	t.Helper()
	f := newMVCCPromotionTestFixture(t)
	sender := f.node(t, from, 3, f.after, &f.receipt)
	voters := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter},
	}
	extra := Peer{NodeID: 4, ID: "n4", Address: "127.0.0.1:7004", Suffrage: SuffrageLearner}
	sender.peers = makeSnapshotPeerMap(append(voters, extra))
	sender.localID, sender.localAddress = sender.peers[from].ID, sender.peers[from].Address
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(from), To: proto.Uint64(2),
		Term: proto.Uint64(2), Snapshot: &raftpb.Snapshot{Data: []byte{0, 0, 0, 0}, Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(3), Term: proto.Uint64(2), ConfState: &raftpb.ConfState{Voters: f.after.Voters, Learners: []uint64{4}},
		}}}
	queue := make(chan dispatchRequest, 1)
	require.NoError(t, sender.queueOwnedDispatchRequest(queue, message, snapshotDispatchAttempt{}))
	req := testutil.Recv(t, queue, time.Second, "queued snapshot")
	defer func() { require.NoError(t, req.Close()) }()
	sender.removePeer(extra.NodeID)
	var wire raftpb.Message
	sender.dispatchFn = func(_ context.Context, request dispatchRequest) error {
		wire = request.msg
		return nil
	}
	require.NoError(t, sender.dispatchTransport(t.Context(), req))
	frame, err := f.auth[2].verify(wire)
	require.NoError(t, err)
	require.Empty(t, frame.Promotion, "bootstrap voters and replayed voters may lack a grant")
	require.Contains(t, frame.SnapshotPeers, extra)
	if from == 3 {
		lagging := f.node(t, 2, 1, f.before, nil)
		require.ErrorIs(t, lagging.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	}
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	receiver.applied = 2
	receiver.peers = makeSnapshotPeerMap(voters)
	testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm).StateMachine = &testStateMachine{}
	legacy, err := f.auth[from].sign(message, frame.Participation, frame.Payload)
	require.NoError(t, err)
	require.ErrorIs(t, receiver.stepAdmittedMessage(&legacy), errMVCCPeerParticipation)
	require.Equal(t, uint64(2), receiver.rawNode.BasicStatus().GetCommit())
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
	queued := <-receiver.stepCh
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
	require.NotContains(t, receiver.peers, extra.NodeID)
	require.NoError(t, receiver.drainReady())
	require.Equal(t, extra, receiver.peers[extra.NodeID])
	require.Equal(t, uint64(3), receiver.AppliedIndex())
}

func TestMVCCKnownPromotedSenderSnapshotFillsMissingMember(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	localPeers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter},
	}
	extra := Peer{NodeID: 4, ID: "n4", Address: "127.0.0.1:7004", Suffrage: SuffrageLearner}
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	receiver.applied = 2
	testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm).StateMachine = &testStateMachine{}
	receiver.peers = makeSnapshotPeerMap(localPeers)
	receiver.transport = NewGRPCTransport(localPeers)
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	localPeers[0].Address = "127.0.0.1:7991"
	receiver.localID, receiver.localAddress = "n2", "127.0.0.1:7992"
	conf := &raftpb.ConfState{Voters: f.after.Voters, Learners: []uint64{4}}
	snapshot := &raftpb.Snapshot{Data: []byte{0, 0, 0, 0}, Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(3), Term: proto.Uint64(2), ConfState: conf,
	}}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), Snapshot: snapshot}
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	wire := signedSnapshotRoutes(t, f.auth[3], message, f.request.Participation, proof,
		append(localPeers, extra), sha256.Sum256(snapshot.Data))

	// A peer outside the snapshot already owns the advertised logical ID.
	receiver.peers[5] = Peer{NodeID: 5, ID: extra.ID, Address: "127.0.0.1:7005"}
	require.ErrorIs(t, receiver.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
	require.Nil(t, receiver.snapshotRoutes)
	require.Equal(t, uint64(2), receiver.rawNode.BasicStatus().GetCommit())
	require.NotContains(t, receiver.peers, extra.NodeID)

	delete(receiver.peers, 5)
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
	queued := <-receiver.stepCh
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
	require.NoError(t, receiver.drainReady())
	require.Equal(t, extra, receiver.peers[extra.NodeID])
	require.Equal(t, localPeers[0], receiver.peers[1])
	route, err := receiver.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, localPeers[0], route)
	persisted, found, err := loadPersistedPeersState(receiver.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Contains(t, persisted.Peers, localPeers[0])
	require.Equal(t, receiver.localAddress, receiver.peers[2].Address)
	require.Equal(t, uint64(3), receiver.AppliedIndex())
}

func TestMVCCSnapshotInventoryKeepsNewerDurableAddress(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter},
	}
	receiver.peers = makeSnapshotPeerMap(peers)
	newer := peers[0]
	newer.Address = "127.0.0.1:7991"
	receiver.peers[newer.NodeID] = newer
	receiver.persistedPeersIndex = 4
	require.NoError(t, writeCurrentPersistedPeers(receiver.dataDir, 4, []Peer{newer, peers[1], peers[2]}))
	snapshot := raftTestSnapshot(3, 2, f.after.Voters, []byte{0, 0, 0, 0})
	candidate := &snapshotRouteCandidate{metadata: snapshot.Metadata, sender: peers[2], peers: peers}
	inventory, err := receiver.resolveSnapshotInventory(&snapshot, candidate)
	require.NoError(t, err)
	require.Contains(t, inventory.members, newer)
	require.NoError(t, receiver.publishSnapshotRoutes(inventory))
	require.NoError(t, receiver.savePeersFileForSnapshot(&snapshot, inventory.members))
	require.Equal(t, newer, receiver.peers[newer.NodeID])
	persisted, found, err := loadPersistedPeersState(receiver.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(4), persisted.Index)
	require.Contains(t, persisted.Peers, newer)
}

func TestMVCCSnapshotRosterLimitsMembershipAdmission(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	state, peers := largeSnapshotRoster(t, f.after.Voters)
	e := f.node(t, 3, 2, state, &f.receipt)
	e.peers = makeSnapshotPeerMap(peers)
	extra := Peer{NodeID: uint64(maxPersistedPeers) + 1, ID: "extra", Address: "127.0.0.1:7999"}
	done := make(chan adminResult, 1)
	e.proposeMembershipChange(adminRequest{ctx: t.Context(), done: done}, raftpb.ConfChangeAddLearnerNode, extra)
	rejected := testutil.Recv(t, done, time.Second, "membership admission result")
	require.ErrorIs(t, rejected.err, errMVCCPeerParticipation)
	require.False(t, e.hasPendingConfChange())
	require.NoError(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeRemoveNode, extra))
	require.NoError(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddNode, peers[len(peers)-1]))
	state.Learners = state.Learners[:len(state.Learners)-1]
	require.ErrorContains(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, extra), "missing authenticated snapshot signer pin")
	e.peerMVCCAuth.peers[extra.NodeID] = e.peerMVCCAuth.peers[1]
	require.NoError(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, extra))
	extra.ID = strings.Repeat("x", maxMVCCNewRouteIDBytes+1)
	require.ErrorIs(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, extra), errMVCCPeerParticipation)
}

func TestMVCCSnapshotExactBudgetRejectsLargerMembership(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	peers := []Peer{
		{NodeID: 1, Address: mvccBudgetAddress("7001"), Suffrage: SuffrageVoter},
		{NodeID: 2, Address: mvccBudgetAddress("7002"), Suffrage: SuffrageVoter},
		{NodeID: 3, Address: mvccBudgetAddress("7003"), Suffrage: SuffrageVoter},
		{NodeID: 4, Address: mvccBudgetAddress("7004"), Suffrage: SuffrageLearner},
	}
	fillLegacySnapshotRoster(peers, 0, false)
	require.NoError(t, validateMVCCStartupRouteInventory(peers))
	state := &raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
	e := f.node(t, 1, 2, state, nil)
	e.peers = makeSnapshotPeerMap(peers)

	extra := Peer{NodeID: 5, ID: "extra", Address: "127.0.0.1:7005"}
	require.ErrorContains(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, extra), "snapshot routes exceed WAL inventory size limit")
	updated := peers[3]
	updated.Address = "127.0.0.1:17004"
	require.NoError(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeUpdateNode, updated))
	require.NoError(t, e.admitMVCCSnapshotPeerChange(raftpb.ConfChangeRemoveNode, peers[3]))
}

func TestMVCCMembershipBudgetReservesLocalAliasesThroughLogApply(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	alias := mvccBudgetAddress("7002")
	local := Peer{NodeID: 2, ID: "n2", Address: alias, Suffrage: SuffrageVoter}
	added := Peer{NodeID: 6, ID: "new", Address: mvccBudgetAddress("7006"), Suffrage: SuffrageLearner}
	peers := []Peer{
		{NodeID: 1, Address: mvccBudgetAddress("7001"), Suffrage: SuffrageVoter},
		{NodeID: 3, Address: mvccBudgetAddress("7003"), Suffrage: SuffrageLearner},
		{NodeID: 4, Address: mvccBudgetAddress("7004"), Suffrage: SuffrageLearner},
		{NodeID: 5, Address: mvccBudgetAddress("7005"), Suffrage: SuffrageLearner},
	}
	fillLegacySnapshotRoster(peers, -2*(walSnapshotPeerEntryOverhead+len(alias))-len(local.ID)-len(added.ID), false)
	peers = append(peers, local)
	snapshot := raftTestSnapshot(1, 1, []uint64{1, 2}, nil)
	snapshot.Metadata.ConfState.Learners = []uint64{3, 4, 5}
	leader := f.node(t, 1, 1, snapshot.Metadata.ConfState, nil)
	leader.peers = makeSnapshotPeerMap(peers)
	local.Address = alias[1:]
	leader.peers[local.NodeID] = local
	overflow := added
	overflow.ID += "x"
	require.ErrorContains(t, leader.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, overflow), "snapshot routes exceed WAL inventory size limit")
	leader.peerMVCCAuth.peers[added.NodeID] = leader.peerMVCCAuth.peers[1]
	require.NoError(t, leader.admitMVCCSnapshotPeerChange(raftpb.ConfChangeAddLearnerNode, added))

	verifyMVCCAliasLogApplyAndReopen(t, f, &snapshot, peers, added, alias)
}

func verifyMVCCAliasLogApplyAndReopen(t *testing.T, f mvccPromotionTestFixture, snapshot *raftpb.Snapshot, peers []Peer, added Peer, alias string) {
	t.Helper()
	cfg := OpenConfig{GroupID: f.request.Group, NodeID: 2, LocalID: "n2", LocalAddress: alias, DataDir: t.TempDir(),
		StateMachine: &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}, peerMVCCAuth: f.auth[2], TickInterval: time.Minute}
	require.NoError(t, saveMetadataFile(metadataFilePath(cfg.DataDir), testHardState(1, 1), *snapshot))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(cfg.DataDir), mustEncodeSnapshotData(t, nil)))
	require.NoError(t, savePersistedPeers(cfg.DataDir, 1, peers))
	follower := openMVCCRosterBudgetReceiver(t, cfg)
	peerContext, err := encodeConfChangeContext(1, added)
	require.NoError(t, err)
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(added.NodeID), Context: peerContext})
	require.NoError(t, err)
	message := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(2),
		Index: proto.Uint64(1), LogTerm: proto.Uint64(1), Commit: proto.Uint64(2), Entries: []*raftpb.Entry{{
			Index: proto.Uint64(2), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: change,
		}}}
	wire, err := f.auth[1].signFrame(message, mvccPeerWireContext{})
	require.NoError(t, err)
	require.NoError(t, follower.handleTransportMessage(t.Context(), wire))
	require.Eventually(t, func() bool { return follower.AppliedIndex() == 2 || follower.currentError() != nil }, time.Second, time.Millisecond)
	require.NoError(t, follower.Close())

	state, found, err := loadPersistedPeersState(cfg.DataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(2), state.Index)
	require.Contains(t, state.Peers, added)
	require.NoError(t, validateMVCCRouteInventoryBudget(state.Peers))
	state.Peers[len(state.Peers)-1].ID += "x"
	require.ErrorContains(t, validateMVCCRouteInventoryBudget(state.Peers), "snapshot routes exceed WAL inventory size limit")
	cfg.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
	reopened := openMVCCRosterBudgetReceiver(t, cfg)
	require.Equal(t, uint64(2), reopened.AppliedIndex())
}

func TestMVCCSnapshotResolvedRosterBudget(t *testing.T) {
	t.Run("plain-WAL", func(t *testing.T) {
		f := newMVCCPromotionTestFixture(t)
		cfg := OpenConfig{GroupID: f.request.Group, NodeID: 1, LocalID: "n1", LocalAddress: mvccBudgetAddress("7001"), DataDir: t.TempDir(),
			Bootstrap: true, StateMachine: &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}},
			peerMVCCAuth: f.auth[1], TickInterval: time.Minute}
		e := openMVCCRosterBudgetReceiver(t, cfg)
		snapshot := raftTestSnapshot(snapshotCrashIndex, e.Status().Term+1, []uint64{1}, []byte{0, 0, 0, 0})
		want := checkMVCCResolvedRosterBudget(t, e, &snapshot, f.auth[3], f.receipt)
		cfg.Bootstrap = false
		cfg.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
		checkMVCCRosterBudgetRecovery(t, cfg, want)
	})
	for _, async := range []bool{false, true} {
		t.Run("journal-async="+strconv.FormatBool(async), func(t *testing.T) {
			checkMVCCJournalResolvedRosterBudget(t, async)
		})
	}
}

func mvccBudgetAddress(port string) string {
	return strings.Repeat("a", maxMVCCRouteAddressBytes-len(port)-1) + ":" + port
}

func openMVCCRosterBudgetReceiver(t *testing.T, cfg OpenConfig) *Engine {
	t.Helper()
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	require.NoError(t, e.WaitStarted(t.Context()))
	return e
}

func checkMVCCJournalResolvedRosterBudget(t *testing.T, async bool) {
	t.Helper()
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	journal := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, journal.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, journal)
	t.Cleanup(func() { _ = st.Close() })
	f := newMVCCPromotionTestFixture(t)
	issuer, sender := *f.auth[1], *f.auth[3]
	issuer.group, issuer.lineage = initial.Binding.Group, initial.Binding.Lineage
	sender.group, sender.lineage = issuer.group, issuer.lineage
	cfg.peerMVCCAuth, cfg.asyncMVCCStorage, cfg.TickInterval = &issuer, async, time.Minute
	cfg.LocalAddress = mvccBudgetAddress("7001")
	e := openMVCCRosterBudgetReceiver(t, cfg)
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, e.Status().Term+1)
	want := checkMVCCResolvedRosterBudget(t, e, snapshot, &sender, f.receipt)
	require.NoError(t, st.Close())

	reopened, cfg := openMVCCSnapshotTarget(t, dir, owner, mvccSnapshotCrashJournal(dir, initial))
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	cfg.peerMVCCAuth = &issuer
	cfg.LocalAddress = mvccBudgetAddress("7001")
	checkMVCCRosterBudgetRecovery(t, cfg, want)
}

func checkMVCCResolvedRosterBudget(t *testing.T, e *Engine, snapshot *raftpb.Snapshot,
	sender *MVCCPeerAuthentication, receipt raftengine.MVCCLearnerPromotionReceipt,
) []Peer {
	t.Helper()
	previous, found, err := loadPersistedPeersState(e.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	state := snapshot.GetMetadata().GetConfState()
	state.Learners = []uint64{2, 4, 5, 6}
	peers := []Peer{
		{NodeID: 1, ID: e.localID, Address: e.localAddress[1:], Suffrage: SuffrageVoter},
		{NodeID: 2, Address: mvccBudgetAddress("7002"), Suffrage: SuffrageLearner},
		{NodeID: 4, Address: mvccBudgetAddress("7004"), Suffrage: SuffrageLearner},
		{NodeID: 5, Address: mvccBudgetAddress("7005"), Suffrage: SuffrageLearner},
		{NodeID: 6, Address: mvccBudgetAddress("7006"), Suffrage: SuffrageLearner},
	}
	localBytes := walSnapshotPeerEntryOverhead + len(peers[0].ID) + len(peers[0].Address)
	fillLegacySnapshotRoster(peers[1:], -localBytes, false)
	require.NoError(t, validateMVCCRouteInventoryBudget(peers))
	require.ErrorIs(t, checkMVCCRouteInventoryBudget(peers, true), errMVCCPeerParticipation)
	require.Len(t, e.localAddress, len(peers[0].Address)+1)
	payload, err := openBaselineSnapshotPayload(e.dataDir, snapshot)
	require.NoError(t, err)
	data, err := io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	// Each send owns its payload, so rejecting the first cannot remove a
	// snapshot-token file shared with the second.
	snapshot.Data = data
	proof := snapshotRoutesPromotionProof(t, e.peerMVCCAuth, receipt, snapshotCrashIndex+1, snapshotCrashIndex+2)
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1),
		Term: proto.Uint64(snapshot.GetMetadata().GetTerm() + 1), Snapshot: snapshot}
	overflow := signedSnapshotRoutes(t, sender, message, receipt.Participation, proof, peers, sha256.Sum256(data))
	require.NoError(t, e.handleTransportMessage(t.Context(), overflow))

	// The first snapshot had an exact-limit wire roster, but the local alias
	// raises it one byte over. The following snapshot resolves to the exact
	// limit. Its lower term can only install if the first never entered Raft.
	last := &peers[len(peers)-1]
	last.ID = last.ID[1:]
	require.NoError(t, checkMVCCRouteInventoryBudget(peers, true))
	message.Term = snapshot.Metadata.Term
	exact := signedSnapshotRoutes(t, sender, message, receipt.Participation, proof, peers, sha256.Sum256(data))
	require.NoError(t, e.handleTransportMessage(t.Context(), exact))
	require.Eventually(t, func() bool {
		return e.Status().LastSnapshotIndex == snapshotCrashIndex || e.currentError() != nil
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, e.currentError())
	require.Equal(t, exact.GetTerm(), e.Status().Term, "Raft must never step the over-budget snapshot")
	require.Equal(t, uint64(snapshotCrashIndex), e.AppliedIndex())
	require.NoError(t, e.Close())

	// Force recovery to get its roster from the WAL or the authenticated
	// generation by restoring the original peer file.
	require.NoError(t, writeCurrentPersistedPeers(e.dataDir, previous.Index, previous.Peers))
	peers[0].Address = e.localAddress
	return peers
}

func checkMVCCRosterBudgetRecovery(t *testing.T, cfg OpenConfig, want []Peer) {
	t.Helper()
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	require.Equal(t, uint64(snapshotCrashIndex), snapshotIndex(&prepared.disk.LocalSnap))
	require.Equal(t, uint64(snapshotCrashIndex), prepared.peersIndex)
	require.Equal(t, want, prepared.peers)
}

func TestMVCCSnapshotAddressUpdateRoutesNextACKAndSurvivesRestart(t *testing.T) {
	for _, async := range []bool{false, true} {
		for _, updated := range []bool{false, true} {
			t.Run("async="+strconv.FormatBool(async)+"/explicit="+strconv.FormatBool(updated), func(t *testing.T) {
				checkMVCCSnapshotAddressUpdate(t, async, updated)
			})
		}
	}
}

func checkMVCCSnapshotAddressUpdate(t *testing.T, async, updated bool) {
	t.Helper()
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	t.Setenv(snapshotEveryEnvVar, "1")
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	f := newMVCCPromotionTestFixture(t)
	for _, auth := range f.auth[1:] {
		auth.group, auth.lineage = initial.Binding.Group, initial.Binding.Lineage
	}
	journal := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, journal.initialize(t.Context()))
	open := func(j *mvccWALJournal) (*Engine, func()) {
		t.Helper()
		st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
		cfg.peerMVCCAuth, cfg.asyncMVCCStorage = f.auth[1], async
		cfg.Transport, cfg.factoryTransport = NewGRPCTransport(nil), true
		cfg.TickInterval = time.Minute
		e, err := Open(t.Context(), cfg)
		require.NoError(t, err)
		closeNode := sync.OnceFunc(func() {
			require.NoError(t, e.Close())
			require.NoError(t, st.Close())
		})
		t.Cleanup(closeNode)
		return e, closeNode
	}
	e, closeNode := open(journal)
	oldAddress, oldACKs := snapshotRouteACKEndpoint(t)
	newAddress, newACKs := snapshotRouteACKEndpoint(t)
	senderAddress, _ := snapshotRouteACKEndpoint(t)
	peers := []Peer{
		{NodeID: 1, ID: e.localID, Address: e.localAddress, Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: oldAddress, Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: senderAddress, Suffrage: SuffrageVoter},
	}
	term := e.Status().Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term)
	payload, err := openBaselineSnapshotPayload(dir, snapshot)
	require.NoError(t, err)
	data, err := io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	snapshot.Data = data
	snapshot.Metadata.ConfState.Voters = []uint64{1, 2, 3}
	proof := snapshotRoutesPromotionProof(t, f.auth[1], f.receipt, snapshotCrashIndex-2, snapshotCrashIndex-1)
	install := func(proof []byte) {
		t.Helper()
		msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1),
			Term: snapshot.Metadata.Term, Snapshot: snapshot}
		var participation mvccPeerParticipation
		if len(proof) != 0 {
			participation.From = f.request.Participation
		}
		wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{
			Participation: participation, Promotion: proof,
			Payload: sha256.Sum256(data), SenderID: "n3", SenderAddress: senderAddress, SnapshotPeers: peers,
		})
		require.NoError(t, err)
		checkUntrustedSnapshotAddressUpdates(t, e, f.auth[3], msg, &wire)
		require.NoError(t, e.handleTransportMessage(t.Context(), wire))
		require.Eventually(t, func() bool {
			return e.AppliedIndex() == snapshotIndex(snapshot) && !e.ReadinessState().Restoring || e.currentError() != nil
		}, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, e.currentError())
	}
	install(proof)

	heartbeat := func(term uint64, address string) {
		t.Helper()
		msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(term)}
		var frame mvccPeerWireContext
		if address != "" {
			frame.SenderID, frame.SenderAddress = "n2", address
		}
		wire, err := f.auth[2].signFrame(msg, frame)
		require.NoError(t, err)
		require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	}
	heartbeat(term+1, oldAddress)
	ack := testutil.Recv(t, oldACKs, 5*time.Second, "old endpoint acknowledgment")
	require.Equal(t, raftpb.MsgHeartbeatResp, ack.GetType())
	e.transport.mu.RLock()
	verified := e.transport.verifiedRoutes[2]
	e.transport.mu.RUnlock()
	require.Equal(t, oldAddress, verified.peer.Address)

	snapshot = proto.CloneOf(snapshot)
	snapshot.Metadata.Index = proto.Uint64(snapshotCrashIndex + 10)
	snapshot.Metadata.Term = proto.Uint64(term + 2)
	peers[1].Address = newAddress
	wantACKs := oldACKs
	if updated {
		boundary := snapshotAddressUpdates{2: {index: snapshotIndex(snapshot) - 1, term: term + 2}}
		snapshot.Metadata.ProtoReflect().SetUnknown(boundary.encode(snapshotIndex(snapshot), snapshot.Metadata.ConfState))
		wantACKs = newACKs
	}
	install(nil)
	heartbeat(term+3, "")
	ack = testutil.Recv(t, wantACKs, 5*time.Second, "post-snapshot acknowledgment")
	require.Equal(t, raftpb.MsgHeartbeatResp, ack.GetType())
	closeNode()
	e, closeAfterRestart := open(mvccSnapshotCrashJournal(dir, initial))
	if updated {
		verified.term = term + 2
		require.False(t, e.transport.rememberVerifiedRoute(verified), "restart must retain the signed update boundary")
	}
	heartbeat(term+4, "")
	ack = testutil.Recv(t, wantACKs, 5*time.Second, "post-restart acknowledgment")
	require.Equal(t, raftpb.MsgHeartbeatResp, ack.GetType())
	if updated {
		next := snapshotAddressUpdate{index: snapshotIndex(snapshot) + 1, term: term + 5}
		checkpointMVCCSnapshotAddressUpdate(t, e, f.auth[3], snapshot, next, peers[1])
		closeAfterRestart()
		e, _ = open(mvccSnapshotCrashJournal(dir, initial))
		require.Equal(t, next.index, e.AppliedIndex())
		verified.term = next.term
		require.False(t, e.transport.rememberVerifiedRoute(verified), "local checkpoint must retain the committed update")
		heartbeat(next.term+1, oldAddress)
		ack = testutil.Recv(t, oldACKs, 5*time.Second, "acknowledgment to the leader after checkpoint recovery")
		require.Equal(t, raftpb.MsgHeartbeatResp, ack.GetType())
	}
}

func checkUntrustedSnapshotAddressUpdates(t *testing.T, e *Engine, signer *MVCCPeerAuthentication, msg raftpb.Message, wire *raftpb.Message) {
	t.Helper()
	if len(msg.GetSnapshot().GetMetadata().ProtoReflect().GetUnknown()) == 0 {
		return
	}
	withoutRoster, err := signer.signFrame(msg, mvccPeerWireContext{Payload: sha256.Sum256(msg.GetSnapshot().GetData())})
	require.NoError(t, err)
	require.ErrorIs(t, e.handleTransportMessage(t.Context(), withoutRoster), errMVCCPeerParticipation)
	tampered := proto.CloneOf(wire)
	tampered.Snapshot.Metadata.ProtoReflect().SetUnknown(nil)
	require.ErrorIs(t, e.handleTransportMessage(t.Context(), *tampered), errMVCCPeerParticipation)
}

func checkpointMVCCSnapshotAddressUpdate(t *testing.T, e *Engine, sender *MVCCPeerAuthentication,
	base *raftpb.Snapshot, update snapshotAddressUpdate, peer Peer,
) {
	t.Helper()
	// Commit an explicit update to the same fallback address. The boundary
	// must advance even though the committed inventory bytes are unchanged.
	context, err := encodeConfChangeContext(0, peer)
	require.NoError(t, err)
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeUpdateNode.Enum(), NodeId: proto.Uint64(peer.NodeID), Context: context})
	require.NoError(t, err)
	msg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(sender.member), To: proto.Uint64(e.nodeID),
		Term: proto.Uint64(update.term + 1), Index: base.Metadata.Index, LogTerm: base.Metadata.Term, Commit: proto.Uint64(update.index),
		Entries: []*raftpb.Entry{{Type: raftpb.EntryConfChange.Enum(), Index: proto.Uint64(update.index), Term: proto.Uint64(update.term), Data: change}},
	}
	wire, err := sender.signFrame(msg, mvccPeerWireContext{})
	require.NoError(t, err)
	require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	require.Eventually(t, func() bool {
		return e.Status().LastSnapshotIndex == update.index || e.currentError() != nil
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, e.currentError())
	stored, err := e.storage.Snapshot()
	require.NoError(t, err)
	updates, err := readSnapshotAddressUpdates(stored.GetMetadata())
	require.NoError(t, err)
	require.Equal(t, snapshotAddressUpdates{peer.NodeID: update}, updates)
}

func snapshotRouteACKEndpoint(t *testing.T) (string, <-chan raftpb.Message) {
	t.Helper()
	replies := make(chan raftpb.Message, 8)
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	transport.SetHandler(func(_ context.Context, msg raftpb.Message) error {
		if msg.GetType() == raftpb.MsgAppResp || msg.GetType() == raftpb.MsgHeartbeatResp {
			replies <- msg
		}
		return nil
	})
	return serveSnapshotUpgradeRPC(t, transport.Register), replies
}
