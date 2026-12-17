package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCProtectedLearnerGenesisReceipt(t *testing.T) {
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	protected := WALIdentity{Identity: raftbootstrap.Identity{Group: 7, Cluster: request.Lineage},
		NodeID: 2, BaselineDigest: [32]byte{4}, PreparationDigest: [32]byte{5}}
	receipt := mvccWALRecoveryReceipt{
		Binding: mvccWALRecoveryBinding{Group: 7, Replica: 2, Lineage: request.Lineage, Generation: [16]byte{6}},
		KeyID:   "test", Enrollment: request, Protected: protected,
		LearnerFloor:  raftbootstrap.Floor{ActivationIndex: 4, Generation: 2},
		LearnerMember: raftbootstrap.Member{ID: 2, Address: "learner:7002", PublicKeyDigest: [32]byte{9}},
		Activation:    raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}},
		Boundary:      mvccWALRecoveryBoundary{Physical: [32]byte{7}},
	}
	_, err := receipt.tag([32]byte{8})
	require.NoError(t, err)
	require.Equal(t, &protected, receipt.learnerWALIdentity())
	receipt.Protected.BaselineDigest = [32]byte{}
	_, err = receipt.tag([32]byte{8})
	require.Error(t, err)
}

func TestMVCCFreshLearnerWaitsAcrossRestart(t *testing.T) {
	t.Run("synchronous", func(t *testing.T) { checkMVCCFreshLearner(t, t.TempDir(), "", false) })
	t.Run("asynchronous", func(t *testing.T) { checkMVCCFreshLearner(t, t.TempDir(), "", true) })
}

func TestMVCCWaitingLearnerOpenRequiresReachablePinnedVoter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		voter uint64
	}{
		{name: "pinned voter absent from peer inventory", voter: 1},
		{name: "voter in peer inventory lacks a pin", voter: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkWaitingLearnerOpenRejectsVoterRoster(t, tc.voter)
		})
	}
}

func checkWaitingLearnerOpenRejectsVoterRoster(t *testing.T, voter uint64) {
	t.Helper()
	dir, provision := t.TempDir(), t.TempDir()
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	enrollment := raftengine.MVCCLearnerEnrollment{Request: request, Voters: []uint64{voter},
		Activation: raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}}}
	require.NoError(t, ProvisionMVCCLearner(t.Context(), dir, provision, owner, enrollment))
	recovery, err := OpenMVCCRecovery(dir, provision, request.Group, request.Peer, owner)
	require.NoError(t, err)
	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(dir, "fsm.db"), recovery.LearnerFSMEnrollmentBinding())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	_, auth := waitingLearnerPeerKeys(t, request)
	local := Peer{NodeID: request.Peer, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageLearner}
	remote := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003"}
	engine, err := Open(t.Context(), OpenConfig{
		GroupID: request.Group, NodeID: local.NodeID, LocalID: local.ID, LocalAddress: local.Address,
		Peers: []Peer{remote, local}, DataDir: dir, StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC()), JoinAsLearner: true,
		directoryOwnership: owner, mvccWALJournal: recovery.journal, peerMVCCAuth: auth,
	})
	if engine != nil {
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
	}
	require.ErrorIs(t, err, errMVCCLearnerVoterRoster)
	require.Nil(t, engine)
}

func TestMVCCWaitingLearnerRejectsForeignFSMOnRestart(t *testing.T) {
	checkMVCCFreshLearner(t, t.TempDir(), "foreign-fsm", false)
}

func TestMVCCPromotedLearnerRestartsWithoutJoinFlags(t *testing.T) {
	t.Run("synchronous", func(t *testing.T) { checkMVCCFreshLearner(t, t.TempDir(), "restart-promoted", false) })
	t.Run("asynchronous", func(t *testing.T) { checkMVCCFreshLearner(t, t.TempDir(), "restart-promoted", true) })
}

func TestMVCCFirstLearnerSnapshotRouteSurvivesPromotionAndRestart(t *testing.T) {
	t.Run("sync", func(t *testing.T) { checkFirstLearnerSnapshotRouteRestart(t, false, true) })
	t.Run("async", func(t *testing.T) { checkFirstLearnerSnapshotRouteRestart(t, true, true) })
	t.Run("no-signed-endpoint", func(t *testing.T) { checkFirstLearnerSnapshotRouteRestart(t, false, false) })
}

func checkFirstLearnerSnapshotRouteRestart(t *testing.T, async, advertise bool) {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	for _, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	peers[0].Suffrage, peers[1].Suffrage, peers[2].Suffrage = SuffrageVoter, SuffrageLearner, SuffrageVoter
	sender := listenLateAddressUpdate(t, "127.0.0.1:0")
	dir, provision := nodes[1].dir, t.TempDir()
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	request := raftengine.LearnerSnapshotRequest{Peer: 2, Group: 7, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	activation := raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}}
	require.NoError(t, ProvisionMVCCLearner(t.Context(), dir, provision, owner, raftengine.MVCCLearnerEnrollment{
		Request: request, Activation: activation, Voters: []uint64{1, 3},
	}))
	f := newMVCCPromotionTestFixture(t)
	for _, auth := range f.auth[1:] {
		auth.group, auth.lineage = request.Group, request.Lineage
	}
	leader, follower := f.auth[1], f.auth[2]
	open := func(join bool) (*Engine, store.MVCCStore) {
		t.Helper()
		transport := NewGRPCTransport(peers)
		t.Cleanup(func() { require.NoError(t, transport.Close()) })
		cfg := OpenConfig{DataDir: dir, NodeID: 2, LocalID: peers[1].ID, LocalAddress: peers[1].Address,
			Transport: transport, TickInterval: time.Minute, directoryOwnership: owner, peerMVCCAuth: follower, asyncMVCCStorage: async}
		if join {
			cfg.Peers = peers
		}
		engine, st, err := openFreshLearnerTest(t, cfg, provision, join, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, engine.Close())
			require.NoError(t, st.Close())
		})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, engine.WaitStarted(ctx))
		return engine, st
	}

	learner, st := open(true)
	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(4)}
	var endpoint string
	if advertise {
		endpoint = sender.Addr().String()
	}
	verifyFreshLearnerSnapshotWithRoutes(t, learner, leader, request, activation, dir, heartbeat, peers, endpoint)
	message := appendAfterLearnerInstall(t, learner, st, leader, request, heartbeat)
	learner, _ = restartFreshLearnerAsVoter(t, learner, st, open, leader, request, message)
	require.Equal(t, uint64(4), learner.Status().Term)
	require.NoError(t, nodes[0].lis.Close())
	require.NoError(t, nodes[2].lis.Close())
	if !advertise {
		route, err := learner.transport.peerFor(1)
		require.NoError(t, err)
		require.Equal(t, peers[0].Address, route.Address)
		native := testutil.RequireType[*nativeRaftStorage](t, learner.persist)
		native.mu.Lock()
		defer native.mu.Unlock()
		require.Empty(t, native.verifiedRouteState.routes)
		return
	}
	serveSnapshotUpgradeListener(t, nodes[1].lis, learner.transport.Register)
	checkFirstLearnerSnapshotRouteElection(t, learner, leader, request, peers, sender)
}

func TestMVCCFreshLearnerWaitingPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT")
	if mode == "" {
		t.Skip("requires the external power interruption controller")
	}
	require.Contains(t, []string{"cut", "verify"}, mode)
	root := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	require.NotEmpty(t, root)
	if os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE") == "waiting-learner-install" {
		mode += "-install"
	}
	checkMVCCFreshLearner(t, root, mode, true)
}

func checkMVCCFreshLearner(t *testing.T, root, mode string, asynchronous bool) {
	t.Helper()
	dir, provision := filepath.Join(root, "raft"), filepath.Join(root, "provision")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.MkdirAll(provision, 0o700))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	restarting := mode == "verify" || mode == "verify-install"
	request := raftengine.LearnerSnapshotRequest{Peer: 2, Group: 7, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	a := raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}}
	if !restarting {
		require.NoError(t, ProvisionMVCCLearner(t.Context(), dir, provision, owner, raftengine.MVCCLearnerEnrollment{Request: request, Activation: a, Voters: []uint64{1}}))
	}
	leader, follower := waitingLearnerPeerKeys(t, request)
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageLearner},
	}
	openWithConfig := func(join bool) (*Engine, store.MVCCStore, error) {
		t.Helper()
		cfg := OpenConfig{GroupID: request.Group, NodeID: 2, LocalID: peers[1].ID, LocalAddress: peers[1].Address,
			DataDir: dir, directoryOwnership: owner, peerMVCCAuth: follower, asyncMVCCStorage: asynchronous}
		if join {
			cfg.Peers = peers
		}
		return openFreshLearnerTest(t, cfg, provision, join, mode == "cut-install")
	}
	open := func(join bool) (*Engine, store.MVCCStore) {
		t.Helper()
		engine, st, err := openWithConfig(join)
		require.NoError(t, err)
		return engine, st
	}

	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(4)}
	if !restarting {
		verifyFreshLearnerWaiting(t, openWithConfig, leader, request, heartbeat, mode)
	}
	if mode == "foreign-fsm" {
		replaceWaitingLearnerFSM(t, dir, request, a)
		engine, st, err := openWithConfig(true)
		if engine != nil {
			require.NoError(t, engine.Close())
		}
		require.NoError(t, st.Close())
		require.ErrorContains(t, err, "waiting learner FSM enrollment")
		return
	}

	engine, st := open(true)
	defer func() {
		if engine != nil {
			require.NoError(t, engine.Close())
			require.NoError(t, st.Close())
		}
	}()
	require.Equal(t, uint64(4), engine.Status().Term)

	verifyInitialLearnerInstall(t, engine, leader, request, a, dir, heartbeat, mode, peers, peers[0].Address)
	proof, ready, err := engine.PendingMVCCLearnerInstall(t.Context())
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, request, proof.Request)
	require.Equal(t, uint64(snapshotCrashIndex), proof.Index)

	appendMessage := appendAfterLearnerInstall(t, engine, st, leader, request, heartbeat)
	if mode != "restart-promoted" {
		return
	}
	engine, st = restartFreshLearnerAsVoter(t, engine, st, open, leader, request, appendMessage)
	checkLearnerRestartedAsVoter(t, engine, request)
}

func openFreshLearnerTest(t *testing.T, cfg OpenConfig, provision string, join, cutInstall bool) (*Engine, store.MVCCStore, error) {
	t.Helper()
	return openFreshLearnerTestWithStore(t, cfg, provision, join, cutInstall, nil)
}

func openFreshLearnerTestWithStore(t *testing.T, cfg OpenConfig, provision string, join, cutInstall bool,
	wrap func(store.MVCCStore) store.MVCCStore,
) (*Engine, store.MVCCStore, error) {
	t.Helper()
	auth := cfg.peerMVCCAuth
	cfg.GroupID, cfg.JoinAsLearner = auth.group, join
	recovery, err := OpenMVCCRecovery(cfg.DataDir, provision, auth.group, auth.member, cfg.directoryOwnership)
	require.NoError(t, err)
	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(cfg.DataDir, "fsm.db"), recovery.LearnerFSMEnrollmentBinding())
	require.NoError(t, err)
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, marker store.MVCCActivation, index uint64) ([32]byte, error) {
		return recovery.VerifyStartup(marker.Group, marker.Index, marker.Term, index, marker.Lineage, marker.EntryDigest)
	})
	var backend = st
	if cutInstall {
		backend = waitingLearnerPowerCutStore{testutil.RequireType[waitingLearnerSnapshotStore](t, st)}
	}
	if wrap != nil {
		backend = wrap(backend)
	}
	cfg.StateMachine = kv.NewKvFSMWithHLC(backend, kv.NewHLC(), kv.WithRouteHistory(nil, auth.group), verify,
		kv.WithMVCCActivationAuthorizer(func(context.Context, kv.MVCCActivationCommand) error { return nil }))
	cfg.mvccWALJournal = recovery.journal
	engine, err := Open(t.Context(), cfg)
	return engine, st, err
}

func checkFirstLearnerSnapshotRouteElection(t *testing.T, learner *Engine, auth *MVCCPeerAuthentication,
	request raftengine.LearnerSnapshotRequest, peers []Peer, listener net.Listener,
) {
	t.Helper()
	// Seed the campaigning voter with the same committed prefix. Its vote
	// requests carry no sender route because it is a bootstrap voter.
	node := &transportTestNode{peer: peers[0], dir: t.TempDir()}
	peers = slices.Clone(peers)
	peers[1].Suffrage = SuffrageVoter
	term := learner.Status().Term
	require.Equal(t, uint64(4), term)
	index := learner.AppliedIndex()
	base := raftTestSnapshot(index, term, []uint64{1, 2, 3}, []byte{0, 0, 0, 0})
	f := mvccPromotionTestFixture{}
	f.auth[1] = auth
	cfg := lateAddressUpdateSourceConfig(t, node, peers, f, &base)
	cfg.LocalAddress = listener.Addr().String()
	cfg.StateMachine = &promotionReceiptTestFSM{StateMachine: &testStateMachine{}, request: request}
	candidate := openSnapshotRouteStartupNode(t, cfg, listener)
	require.Eventually(t, func() bool { return candidate.State() == raftengine.StateLeader }, 5*time.Second, 10*time.Millisecond,
		"the restarted learner's vote reply must reach the first snapshot's signed sender endpoint")
}

func replaceWaitingLearnerFSM(t *testing.T, dir string, request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity) {
	t.Helper()
	otherDir, otherProvision := t.TempDir(), t.TempDir()
	owner, err := AcquireRaftDirectoryOwnership(otherDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	require.NoError(t, ProvisionMVCCLearner(t.Context(), otherDir, otherProvision, owner, raftengine.MVCCLearnerEnrollment{
		Request: request, Activation: activation, Voters: []uint64{1},
	}))
	otherFSM := filepath.Join(otherDir, "fsm.db")
	recovery, err := OpenMVCCRecovery(otherDir, otherProvision, request.Group, request.Peer, owner)
	require.NoError(t, err)
	st, err := store.OpenWaitingRaftPebbleStore(otherFSM, recovery.LearnerFSMEnrollmentBinding())
	require.NoError(t, err)
	require.NoError(t, st.Close())
	fsm := filepath.Join(dir, "fsm.db")
	require.NoError(t, os.Rename(fsm, filepath.Join(dir, "original-fsm")))
	require.NoError(t, os.Rename(otherFSM, fsm))
}

func verifyInitialLearnerInstall(t *testing.T, engine *Engine, leader *MVCCPeerAuthentication,
	request raftengine.LearnerSnapshotRequest, a raftengine.AppliedEntryIdentity, dir string, heartbeat raftpb.Message, mode string, peers []Peer, senderAddress string,
) {
	t.Helper()
	if mode != "verify-install" {
		require.Zero(t, engine.AppliedIndex())
		verifyFreshLearnerSnapshotWithRoutes(t, engine, leader, request, a, dir, heartbeat, peers, senderAddress)
	}
	if mode == "cut-install" {
		t.Fatal("initial learner did not reach the power interruption boundary")
	}
}

func appendAfterLearnerInstall(t *testing.T, engine *Engine, st store.MVCCStore, leader *MVCCPeerAuthentication,
	request raftengine.LearnerSnapshotRequest, appendMessage raftpb.Message,
) raftpb.Message {
	t.Helper()
	appendMessage.Type = raftpb.MsgApp.Enum()
	appendMessage.Index = proto.Uint64(snapshotCrashIndex)
	appendMessage.LogTerm = proto.Uint64(4)
	appendMessage.Commit = proto.Uint64(snapshotCrashIndex + 1)
	appendMessage.Entries = []*raftpb.Entry{mvccSnapshotValueEntry(t, snapshotCrashIndex+1, 4, 3, "after waiting")}
	signed, err := leader.sign(appendMessage, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.NoError(t, engine.handleTransportMessage(t.Context(), signed))
	require.Eventually(t, func() bool { return engine.AppliedIndex() == snapshotCrashIndex+1 }, mvccLearnerTestWait, 10*time.Millisecond)
	value, err := st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, "after waiting", string(value))

	return appendMessage
}

func restartFreshLearnerAsVoter(t *testing.T, engine *Engine, st store.MVCCStore, open func(bool) (*Engine, store.MVCCStore),
	leader *MVCCPeerAuthentication, request raftengine.LearnerSnapshotRequest, message raftpb.Message,
) (*Engine, store.MVCCStore) {
	t.Helper()
	change := &raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(request.Peer)}
	body, err := proto.Marshal(change)
	require.NoError(t, err)
	message.Index = proto.Uint64(snapshotCrashIndex + 1)
	message.Commit = proto.Uint64(snapshotCrashIndex + 2)
	message.Entries = []*raftpb.Entry{{Type: raftpb.EntryConfChange.Enum(),
		Index: proto.Uint64(snapshotCrashIndex + 2), Term: proto.Uint64(4), Data: body}}
	signed, err := leader.sign(message, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.NoError(t, engine.handleTransportMessage(t.Context(), signed))
	require.Eventually(t, func() bool { return engine.AppliedIndex() == snapshotCrashIndex+2 }, mvccLearnerTestWait, 10*time.Millisecond)
	fsm := testutil.RequireType[raftengine.MVCCLearnerPromotionStateMachine](t, engine.fsm)
	receipt, found, err := fsm.MVCCLearnerPromotionReceipt(t.Context(), request.Peer)
	require.NoError(t, err)
	require.True(t, found)
	grant, err := SignMVCCUnprotectedLearnerPromotionCertificate(leader.promotionStatement(receipt, 1), leader.key)
	require.NoError(t, err)
	ack := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(request.Peer),
		Term: proto.Uint64(4), Commit: proto.Uint64(snapshotCrashIndex + 2)}
	withGrant, err := leader.signFrame(ack, mvccPeerWireContext{Participation: mvccPeerParticipation{To: request.Participation}, Grants: [][]byte{grant}})
	require.NoError(t, err)
	require.NoError(t, engine.handleTransportMessage(t.Context(), withGrant))
	require.Eventually(t, func() bool {
		_, err := os.Stat(engine.mvccPromotionProofPath(request.Peer))
		return err == nil
	}, mvccLearnerTestWait, 10*time.Millisecond)
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())

	return open(false)
}

func checkLearnerRestartedAsVoter(t *testing.T, engine *Engine, request raftengine.LearnerSnapshotRequest) {
	t.Helper()
	require.NoError(t, engine.WaitStarted(t.Context()))
	require.False(t, engine.UsesProtectedMembership(), "unprotected learner's synthetic WAL identity is not a protected roster")
	require.True(t, slices.ContainsFunc(engine.currentConfiguration().Servers, func(server raftengine.Server) bool {
		return server.ID == "n2" && server.Suffrage == SuffrageVoter
	}))
	// Dispatch capture is owner-only while running. Stop the owner before
	// asserting the durable restarted role and promotion proof directly.
	require.NoError(t, engine.Close())
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(engine.nodeID),
		To: proto.Uint64(1), Term: proto.Uint64(engine.Status().Term + 1)}
	participation, err := engine.captureMVCCParticipation(message)
	require.NoError(t, err)
	require.Equal(t, request.Participation, participation.From)
	require.NoError(t, engine.captureMVCCDispatch(&dispatchRequest{msg: message}),
		"restarted voter must be able to send election traffic after promotion")
}

const mvccLearnerTestWait = 15 * time.Second

func verifyFreshLearnerWaiting(t *testing.T, open func(bool) (*Engine, store.MVCCStore, error),
	leader *MVCCPeerAuthentication, request raftengine.LearnerSnapshotRequest, heartbeat raftpb.Message, mode string,
) {
	t.Helper()
	engine, st, err := open(true)
	require.NoError(t, err)
	stale, err := leader.sign(heartbeat, mvccPeerParticipation{To: [32]byte{9}}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, engine.handleTransportMessage(t.Context(), stale), errMVCCPeerParticipation)
	stale, err = leader.sign(heartbeat, mvccPeerParticipation{From: [32]byte{8}, To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, engine.handleTransportMessage(t.Context(), stale), errMVCCPeerParticipation)
	signed, err := leader.sign(heartbeat, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.NoError(t, engine.handleTransportMessage(t.Context(), signed))
	require.Eventually(t, func() bool { return engine.Status().Term == 4 }, mvccLearnerTestWait, 10*time.Millisecond)
	require.Zero(t, engine.AppliedIndex())
	if mode == "cut" {
		stopSnapshotCrashProcess()
	}
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())
	if mode == "restart-promoted" {
		rejected, unopened, err := open(false)
		require.ErrorIs(t, err, errMVCCLearnerJoinRequired)
		require.Nil(t, rejected)
		require.NoError(t, unopened.Close())
	}
}

func verifyFreshLearnerSnapshot(t *testing.T, engine *Engine, leader *MVCCPeerAuthentication,
	request raftengine.LearnerSnapshotRequest, a raftengine.AppliedEntryIdentity, dir string, heartbeat raftpb.Message,
) {
	t.Helper()
	engine.mu.RLock()
	peers, err := peerListForConfState(engine.peers, raftpb.ConfState{
		Voters: []uint64{leader.member}, Learners: []uint64{request.Peer},
	})
	engine.mu.RUnlock()
	require.NoError(t, err)
	verifyFreshLearnerSnapshotWithRoutes(t, engine, leader, request, a, dir, heartbeat, peers, peers[0].Address)
}

func verifyFreshLearnerSnapshotWithRoutes(t *testing.T, engine *Engine, leader *MVCCPeerAuthentication,
	request raftengine.LearnerSnapshotRequest, a raftengine.AppliedEntryIdentity, dir string, heartbeat raftpb.Message, peers []Peer, senderAddress string,
) {
	t.Helper()
	appendMessage := heartbeat
	appendMessage.Type = raftpb.MsgApp.Enum()
	appendMessage.Entries = []*raftpb.Entry{{Index: proto.Uint64(1), Term: proto.Uint64(4)}}
	appendMessage.Commit = proto.Uint64(1)
	signed, err := leader.sign(appendMessage, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, engine.handleTransportMessage(t.Context(), signed), errMVCCPeerParticipation)
	heartbeat.Commit = proto.Uint64(1)
	signed, err = leader.sign(heartbeat, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, engine.handleTransportMessage(t.Context(), signed), errMVCCPeerParticipation)
	require.Zero(t, engine.AppliedIndex())

	activation := store.MVCCActivation{Group: request.Group, Index: a.Index, Term: a.Term,
		EntryDigest: a.Digest, ConfigurationIndex: 10, Lineage: request.Lineage}
	snap := makeMVCCInstallSnapshot(t, dir, activation, 4, request)
	snap.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{leader.member}, Learners: []uint64{request.Peer}}
	if len(peers) == 3 {
		snap.Metadata.ConfState.Voters = append(snap.Metadata.ConfState.Voters, peers[2].NodeID)
	}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(leader.member), To: proto.Uint64(request.Peer), Term: proto.Uint64(4), Snapshot: snap}
	digest, err := engine.mvccPeerSnapshotDigest(t.Context(), message)
	require.NoError(t, err)
	frame := mvccPeerWireContext{Participation: mvccPeerParticipation{To: request.Participation}, Payload: digest}
	if senderAddress != "" {
		frame.SenderID, frame.SenderAddress, frame.SnapshotPeers = peers[0].ID, senderAddress, peers
	}
	signed, err = leader.signFrame(message, frame)
	require.NoError(t, err)
	if senderAddress != "" && senderAddress != peers[0].Address {
		forged := proto.CloneOf(&signed)
		forged.ProtoReflect().SetUnknown(nil)
		require.NoError(t, appendMVCCSenderRouteWire(forged, "n1", peers[0].Address, peers))
		require.ErrorIs(t, engine.handleTransportMessage(t.Context(), *forged), errMVCCPeerParticipation)
		require.Zero(t, engine.AppliedIndex())
	}
	require.NoError(t, engine.handleTransportMessage(t.Context(), signed))
	require.Eventually(t, func() bool {
		return engine.AppliedIndex() == snapshotCrashIndex && engine.awaitingMVCCLearner.Load() == nil
	},
		mvccLearnerTestWait, 10*time.Millisecond)
	if engine.transport != nil && senderAddress != "" {
		route, err := engine.transport.peerFor(leader.member)
		require.NoError(t, err)
		require.Equal(t, senderAddress, route.Address)
	}
}

func waitingLearnerPeerKeys(t *testing.T, request raftengine.LearnerSnapshotRequest) (leader, follower *MVCCPeerAuthentication) {
	t.Helper()
	pub1, key1, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
	require.NoError(t, err)
	pub2, key2, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{2}, 32)))
	require.NoError(t, err)
	keys := map[uint64][]byte{1: pub1, request.Peer: pub2}
	leader, err = NewMVCCPeerAuthentication(request.Group, request.Lineage, 1, key1, keys)
	require.NoError(t, err)
	follower, err = NewMVCCPeerAuthentication(request.Group, request.Lineage, request.Peer, key2, keys)
	require.NoError(t, err)
	return leader, follower
}

type waitingLearnerSnapshotStore interface {
	mvccStartupPowerStore
	VerifyMVCCWaitingFSM([32]byte) error
	RestorePendingRaftSnapshotCandidateTail(io.Reader, uint64, uint64, []byte, func(store.MVCCStore) error, func() error,
		encryption.SnapshotCheckpoint, store.VersionRetirementCompiler, func(store.SnapshotGenerationReader) error) (*store.PendingSnapshotGeneration, error)
}

type waitingLearnerPowerCutStore struct{ waitingLearnerSnapshotStore }

func (s waitingLearnerPowerCutStore) RestorePendingRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(store.MVCCStore) error, complete func() error, checkpoint encryption.SnapshotCheckpoint,
	compiler store.VersionRetirementCompiler, finalize func(store.SnapshotGenerationReader) error,
) (*store.PendingSnapshotGeneration, error) {
	return s.waitingLearnerSnapshotStore.RestorePendingRaftSnapshotCandidateTail(r, index, commit, stamp, apply, func() error {
		stopSnapshotCrashProcess()
		return complete()
	}, checkpoint, compiler, finalize)
}

func TestWaitingLearnerWithoutTrustedVotersRejectsSnapshot(t *testing.T) {
	waiting := mvccWaitingLearner{
		request: raftengine.LearnerSnapshotRequest{Peer: 2, Minimum: 21},
		peers:   map[uint64][32]byte{1: {}},
	}
	message := raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(21), ConfState: &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}},
		}},
	}
	require.False(t, waiting.admits(message), "the snapshot configuration cannot authorize its own sender")
}

func TestWaitingLearnerVoterAuthority(t *testing.T) {
	participation := [32]byte{2}
	waiting := mvccWaitingLearner{
		request: raftengine.LearnerSnapshotRequest{Peer: 2, Minimum: 21, Participation: participation},
		peers:   map[uint64][32]byte{1: {}, 3: {3}},
		voters:  []uint64{1},
	}
	for _, tc := range []struct {
		name   string
		from   uint64
		voters []uint64
		ok     bool
	}{
		{name: "provisioned voter", from: 1, voters: []uint64{1}, ok: true},
		{name: "provisioned voter absent from candidate", from: 1, voters: []uint64{3}},
		{name: "known learner listed as voter in candidate", from: 3, voters: []uint64{1, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := raftpb.Message{
				Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(tc.from), To: proto.Uint64(2),
				Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
					Index: proto.Uint64(21), ConfState: &raftpb.ConfState{Voters: tc.voters, Learners: []uint64{2}},
				}},
			}
			err := waiting.verifyPeerParticipation(msg, mvccPeerParticipation{From: waiting.peers[tc.from], To: participation})
			if tc.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errMVCCPeerParticipation)
		})
	}
	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2)}
	require.ErrorIs(t, waiting.verifyPeerParticipation(heartbeat, mvccPeerParticipation{From: [32]byte{3}, To: participation}), errMVCCPeerParticipation)
}

func TestWaitingLearnerVoterRosterBoundToProvision(t *testing.T) {
	dir, provisionDir := t.TempDir(), t.TempDir()
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	enrollment := raftengine.MVCCLearnerEnrollment{
		Request: raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{1},
			AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}},
		Activation: raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}},
	}
	for _, voters := range [][]uint64{nil, {0}, {2}, {1, 1}} {
		enrollment.Voters = voters
		require.ErrorIs(t, ProvisionMVCCLearner(t.Context(), dir, provisionDir, owner, enrollment), errMVCCLearnerVoterRoster)
		require.NoDirExists(t, filepath.Join(dir, mvccLearnerInitialWAL))
	}
	enrollment.Voters = []uint64{1, 5}
	require.NoError(t, ProvisionMVCCLearner(t.Context(), dir, provisionDir, owner, enrollment))
	path := mvccProvisionFile(provisionDir, enrollment.Request.Group)
	provision, err := readMVCCProvision(path)
	require.NoError(t, err)
	_, err = verifyMVCCProvision(provision, enrollment.Request.Group, enrollment.Request.Peer)
	require.NoError(t, err)
	provision.Voters = []uint64{5, 1}
	_, err = verifyMVCCProvision(provision, enrollment.Request.Group, enrollment.Request.Peer)
	require.NoError(t, err)
	provision.Voters = []uint64{1, 3}
	_, err = verifyMVCCProvision(provision, enrollment.Request.Group, enrollment.Request.Peer)
	require.ErrorContains(t, err, "voter roster differs from its authenticated provision")
}
