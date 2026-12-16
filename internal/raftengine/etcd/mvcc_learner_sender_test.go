package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type promotionReceiptTestFSM struct {
	StateMachine
	request       raftengine.LearnerSnapshotRequest
	otherRequests []raftengine.LearnerSnapshotRequest
	add           raftengine.AppliedEntryIdentity
	receipt       *raftengine.MVCCLearnerPromotionReceipt
}

func (f *promotionReceiptTestFSM) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return append([]raftengine.LearnerSnapshotRequest{f.request}, f.otherRequests...), nil
}

func (f *promotionReceiptTestFSM) MVCCLearnerAddIdentity(_ context.Context, peer uint64) (raftengine.AppliedEntryIdentity, bool, error) {
	return f.add, peer == f.request.Peer && f.add.Index != 0, nil
}

func (f *promotionReceiptTestFSM) MVCCLearnerPromotionReceipt(_ context.Context, peer uint64) (raftengine.MVCCLearnerPromotionReceipt, bool, error) {
	if f.receipt == nil || peer != f.request.Peer {
		return raftengine.MVCCLearnerPromotionReceipt{}, false, nil
	}
	return *f.receipt, true, nil
}

func (f *promotionReceiptTestFSM) RecordAppliedMVCCConfiguration(uint64, []uint64, raftengine.MVCCLearnerConfiguration) error {
	panic("unexpected apply")
}

type mvccPromotionTestFixture struct {
	auth          [5]*MVCCPeerAuthentication
	request       raftengine.LearnerSnapshotRequest
	receipt       raftengine.MVCCLearnerPromotionReceipt
	before, after *raftpb.ConfState
	entry         *raftpb.Entry
}

func newMVCCPromotionTestFixture(t *testing.T) mvccPromotionTestFixture {
	t.Helper()
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 3, Lineage: [16]byte{3},
		Participation: [32]byte{8}, AddedIndex: 1, Minimum: 1}
	f := mvccPromotionTestFixture{request: request,
		before: &raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{3}},
		after:  &raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
	keys := make(map[uint64][]byte)
	private := make(map[uint64]ed25519.PrivateKey)
	for id := uint64(1); id <= 4; id++ {
		pub, key, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{byte(id)}, ed25519.SeedSize)))
		require.NoError(t, err)
		keys[id], private[id] = pub, key
	}
	for id := uint64(1); id <= 4; id++ {
		auth, err := NewMVCCPeerAuthentication(request.Group, request.Lineage, id, private[id], keys)
		require.NoError(t, err)
		f.auth[id] = auth
	}
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(3)})
	require.NoError(t, err)
	f.entry = &raftpb.Entry{Type: raftpb.EntryConfChange.Enum(), Index: proto.Uint64(2),
		Term: proto.Uint64(1), Data: change}
	before := mvccPromotionConfig(f.before, 1)
	transition := mvccPromotionTransition(&before, mvccPromotionConfig(f.after, 2))
	require.NotNil(t, transition)
	f.receipt = raftengine.MVCCLearnerPromotionReceipt{MVCCLearnerPromotionTransition: *transition,
		Add:           raftengine.NewAppliedEntryIdentity(1, 1, int32(raftpb.EntryConfChange), []byte("learner add")),
		Promotion:     raftengine.NewAppliedEntryIdentity(2, 1, int32(f.entry.GetType()), change),
		Participation: request.Participation, Voters: map[uint64][32]byte{1: {}, 2: {}}}
	return f
}

func (f mvccPromotionTestFixture) node(t *testing.T, id, index uint64, config *raftpb.ConfState,
	receipt *raftengine.MVCCLearnerPromotionReceipt,
) *Engine {
	t.Helper()
	storage := promotionTestStorage(t, index, config)
	e := &Engine{nodeID: id, storage: storage, rawNode: promotionTestRawNode(t, id, index, storage),
		peerMVCCAuth: f.auth[id], stepCh: make(chan raftpb.Message, 1), dataDir: t.TempDir(),
		fsm: &promotionReceiptTestFSM{request: f.request, add: f.receipt.Add, receipt: receipt}}
	e.configIndex.Store(min(index, 2))
	e.appliedIndex.Store(index)
	e.mvccPeerConf.Store(config)
	e.status.Term = e.rawNode.BasicStatus().GetTerm()
	return e
}

func (f mvccPromotionTestFixture) signedProof(t *testing.T, statement MVCCUnprotectedLearnerPromotion, signer uint64) []byte {
	t.Helper()
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, f.auth[signer].key)
	require.NoError(t, err)
	return wire
}

func (f mvccPromotionTestFixture) markLegacySender(e *Engine, index uint64) {
	e.mvccSenderCutover.Store(&mvccSenderCutover{Group: f.request.Group, Lineage: f.request.Lineage,
		Member: e.nodeID, Index: index})
}

func signPromotionTestMessage(t *testing.T, e *Engine, msg *raftpb.Message) raftpb.Message {
	t.Helper()
	p, err := e.captureMVCCParticipation(*msg)
	require.NoError(t, err)
	req := dispatchRequest{msg: *msg, participation: p}
	require.NoError(t, e.captureMVCCPromotions(&req))
	require.NoError(t, e.captureMVCCSenderRoute(&req))
	var wire raftpb.Message
	dispatch := e.dispatchFn
	defer func() { e.dispatchFn = dispatch }()
	e.dispatchFn = func(_ context.Context, req dispatchRequest) error {
		wire = req.msg
		return nil
	}
	require.NoError(t, e.dispatchTransport(t.Context(), req))
	return wire
}

func TestMVCCPromotionProofSurvivesRestartAndWinsElectionWithLaggingVoter(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	issuer := f.node(t, 1, 2, f.after, &f.receipt)
	learner := f.node(t, 3, 1, f.before, nil)
	require.NoError(t, learner.storage.Append([]*raftpb.Entry{f.entry}))

	commit := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Term: proto.Uint64(1), Commit: proto.Uint64(2)}
	beforeCommit := f.node(t, 1, 1, f.before, nil)
	beforeWire := signPromotionTestMessage(t, beforeCommit, commit)
	beforeFrame, err := f.auth[3].verify(beforeWire)
	require.NoError(t, err)
	require.Empty(t, beforeFrame.Grants)
	require.Equal(t, uint64(1), beforeWire.GetCommit())

	wire := signPromotionTestMessage(t, issuer, commit)
	require.NoFileExists(t, issuer.mvccPromotionProofPath(3))
	require.NoError(t, learner.admitTransportMessage(t.Context(), wire))
	queued := <-learner.stepCh
	require.NoError(t, learner.stepAdmittedMessage(&queued))
	require.Equal(t, uint64(2), learner.rawNode.BasicStatus().GetCommit())
	require.FileExists(t, learner.mvccPromotionProofPath(3))

	// Recreate the promoted candidate with a snapshot past the promotion. Its
	// outbound vote must use the proof issued before the old voter failed.
	candidate := f.node(t, 3, 3, f.after, &f.receipt)
	candidate.dataDir = learner.dataDir
	_, err = candidate.storage.Entries(2, 3, 0)
	require.ErrorIs(t, err, etcdraft.ErrCompacted)

	follower := f.node(t, 2, 1, f.before, nil)
	require.NoError(t, follower.storage.Append([]*raftpb.Entry{f.entry}))
	require.NoError(t, candidate.rawNode.Campaign())
	for _, round := range []struct{ request, response raftpb.MessageType }{
		{raftpb.MsgPreVote, raftpb.MsgPreVoteResp}, {raftpb.MsgVote, raftpb.MsgVoteResp},
	} {
		message := promotionTestReadyMessage(t, candidate.rawNode, candidate.storage, round.request, 2)
		wire := signPromotionTestMessage(t, candidate, message)
		require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
		queued := <-follower.stepCh
		require.NoError(t, follower.stepAdmittedMessage(&queued))
		response := promotionTestReadyMessage(t, follower.rawNode, follower.storage, round.response, 3)
		require.False(t, response.GetReject())
		wire = signPromotionTestMessage(t, follower, response)
		require.NoError(t, candidate.admitTransportMessage(t.Context(), wire))
		queued = <-candidate.stepCh
		require.NoError(t, candidate.stepAdmittedMessage(&queued))
	}
	require.Equal(t, etcdraft.StateLeader, candidate.rawNode.BasicStatus().RaftState)
	require.Contains(t, follower.rawNode.Status().Config.Learners, uint64(3))
}

func TestMVCCMovedPromotedCandidateElection(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run("async="+strconv.FormatBool(async), func(t *testing.T) {
			t.Run("wins", func(t *testing.T) {
				voterTerm := uint64(1)
				if async {
					// Also exercise a pre-vote at the voter's current term.
					voterTerm = 2
				}
				checkMVCCMovedPromotedCandidateElection(t, async, voterTerm)
			})
			t.Run("advances-term", func(t *testing.T) {
				checkMVCCMovedPromotedCandidateElection(t, async, 3)
			})
		})
	}
}

func checkMVCCMovedPromotedCandidateElection(t *testing.T, async bool, voterTerm uint64) {
	t.Helper()
	f := newMVCCPromotionTestFixture(t)
	candidate := f.node(t, 3, 3, f.after, &f.receipt)
	follower := f.node(t, 2, 1, f.before, nil)
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	pinned, err := f.auth[3].parsePinnedPromotion(proof)
	require.NoError(t, err)
	require.NoError(t, candidate.persistMVCCPromotionProof(pinned))

	staleAddress, staleReplies := mvccElectionReplyEndpoint(t)
	movedAddress, followerReplies := mvccElectionReplyEndpoint(t)
	candidate.localAddress = movedAddress
	candidate.localID = "n3"
	old := Peer{NodeID: 3, ID: candidate.localID, Address: staleAddress, Suffrage: SuffrageLearner}
	candidate.applyAddedPeer(old.NodeID, old, true) // replayed promotion context
	follower.peers = makeSnapshotPeerMap([]Peer{old})
	follower.transport = NewGRPCTransport([]Peer{old})
	t.Cleanup(func() { require.NoError(t, follower.transport.Close()) })
	require.NoError(t, writeCurrentPersistedPeers(follower.dataDir, 1, []Peer{old}))
	dispatch := make(chan dispatchRequest, 1)
	follower.peerDispatchers = map[uint64]*peerQueues{3: {election: dispatch}}
	cfg := normalizeLimitConfig(normalizeTimingConfig(OpenConfig{NodeID: 2}))
	cfg.DataDir, cfg.StateMachine = follower.dataDir, &testStateMachine{}
	initial, err := follower.storage.Snapshot()
	require.NoError(t, err)
	hardState := testHardState(1, 1)
	hardState.Term = proto.Uint64(voterTerm)
	require.NoError(t, follower.storage.SetHardState(&hardState))
	require.NoError(t, saveMetadataFile(metadataFilePath(cfg.DataDir), hardState, *initial))
	require.NoError(t, writeAndSyncFile(snapshotDataFilePath(cfg.DataDir), mustEncodeSnapshotData(t, nil)))
	disk, err := openDiskState(cfg, nil)
	require.NoError(t, err)
	follower.persist = disk.Persist
	t.Cleanup(func() { require.NoError(t, closePersist(follower.persist)) })
	if async {
		follower.rawNode, err = newRawNodeWithStorageMode(cfg, follower.storage, 1, true)
		require.NoError(t, err)
		follower.storagePipeline = &engineStoragePipeline{outboundControl: newStorageWorkBudget(pipelineControlBytes, pipelineControlItems)}
	} else {
		follower.rawNode = promotionTestRawNode(t, 2, 1, follower.storage)
	}
	require.NoError(t, candidate.rawNode.Campaign())
	stale := candidate.rawNode.BasicStatus().GetTerm()+1 < voterTerm
	for _, round := range []struct{ request, response raftpb.MessageType }{
		{raftpb.MsgPreVote, raftpb.MsgPreVoteResp}, {raftpb.MsgVote, raftpb.MsgVoteResp},
	} {
		request := promotionTestReadyMessage(t, candidate.rawNode, candidate.storage, round.request, 2)
		wire := signPromotionTestMessage(t, candidate, request)
		forged := proto.CloneOf(&wire)
		_, remaining, found, err := scanMVCCSenderRouteWire(forged.ProtoReflect().GetUnknown())
		require.NoError(t, err)
		require.True(t, found)
		forged.ProtoReflect().SetUnknown(remaining)
		require.NoError(t, appendMVCCSenderRouteWire(forged, old.ID, old.Address, nil))
		require.ErrorIs(t, follower.admitTransportMessage(t.Context(), *forged), errMVCCPeerParticipation)
		dispatchMVCCElectionResponse(t, follower, wire, dispatch)
		select {
		case <-staleReplies:
			t.Fatal("election reply went to the committed, stale candidate address")
		case reply := <-followerReplies:
			require.Equal(t, round.response, reply.GetType())
			require.Equal(t, stale, reply.GetReject())
			require.NoError(t, candidate.stepAdmittedMessage(&reply))
			require.Empty(t, reply.GetContext(), "the local route must never go out on the wire")
		case <-time.After(time.Second):
			t.Fatal("candidate received no election reply")
		}
		if stale {
			break
		}
	}
	got, err := follower.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, old, got)
	require.Equal(t, old, follower.peers[3])
	persisted, found, err := loadPersistedPeersState(follower.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []Peer{old}, persisted.Peers)
	if stale {
		require.Equal(t, etcdraft.StateFollower, candidate.rawNode.BasicStatus().RaftState)
		require.Equal(t, voterTerm, candidate.rawNode.BasicStatus().GetTerm())
		require.NoError(t, candidate.rawNode.Campaign())
		retry := promotionTestReadyMessage(t, candidate.rawNode, candidate.storage, raftpb.MsgPreVote, 2)
		require.Equal(t, voterTerm+1, retry.GetTerm())
		return
	}
	require.Equal(t, etcdraft.StateLeader, candidate.rawNode.BasicStatus().RaftState)
	require.Contains(t, follower.rawNode.Status().Config.Learners, uint64(3))
	require.NoError(t, closePersist(follower.persist))
	follower.persist = nil
	recovered, err := readWALRestoreState(zap.NewNop(), filepath.Join(cfg.DataDir, walDirName), filepath.Join(cfg.DataDir, snapDirName))
	require.NoError(t, err)
	require.NoError(t, recovered.w.Close())
	require.Equal(t, uint64(3), recovered.hardState.GetVote())
}

func mvccElectionReplyEndpoint(t *testing.T) (string, <-chan raftpb.Message) {
	t.Helper()
	replies := make(chan raftpb.Message, 1)
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	transport.SetHandler(func(_ context.Context, msg raftpb.Message) error {
		replies <- msg
		return nil
	})
	return serveSnapshotUpgradeRPC(t, transport.Register), replies
}

func dispatchMVCCElectionResponse(t *testing.T, follower *Engine, request raftpb.Message, dispatch <-chan dispatchRequest) {
	t.Helper()
	if follower.storagePipeline == nil {
		require.NoError(t, follower.stepAdmittedMessage(&request))
		ready := follower.rawNode.Ready()
		require.NoError(t, persistReadyToWAL(follower.persist, ready))
		if !etcdraft.IsEmptyHardState(ready.HardState) {
			require.NoError(t, follower.storage.SetHardState(ready.HardState))
		}
		follower.rawNode.Advance(ready)
		for _, reply := range ready.Messages {
			require.NoError(t, follower.enqueueDispatchMessage(*reply))
		}
	} else {
		require.NoError(t, follower.stepPipelineOwner(&request))
		for _, msg := range follower.rawNode.Ready().Messages {
			require.Equal(t, raftpb.MsgStorageAppend, msg.GetType())
			require.NoError(t, persistAsyncStorageAppend(follower.persist, msg))
			hs := &raftpb.HardState{Term: msg.Term, Vote: msg.Vote, Commit: msg.Commit}
			if !etcdraft.IsEmptyHardState(hs) {
				require.NoError(t, follower.storage.SetHardState(hs))
			}
			require.NoError(t, follower.routePipelineResponses(msg.Responses))
		}
	}
	reply := testutil.Recv(t, dispatch, time.Second, "queued election response")
	defer func() { require.NoError(t, reply.Close()) }()
	require.NoError(t, follower.dispatchTransport(t.Context(), reply))
}

func TestMVCCPromotionSnapshotWaitsForAppliedGrant(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	issuer := f.node(t, 1, 1, f.before, nil)
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(2), Term: proto.Uint64(1), ConfState: f.after,
		}}}
	req := dispatchRequest{msg: message, participation: mvccPeerParticipation{To: f.request.Participation}}
	require.ErrorIs(t, issuer.captureMVCCPromotions(&req), errMVCCPeerParticipation)
}

func TestMVCCRePromotionRetainsNextGrantBeforeApply(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 3, 3, f.before, &f.receipt)
	receiver.configIndex.Store(3)
	currentStatement := f.auth[1].promotionStatement(f.receipt, 1)
	currentWire := f.signedProof(t, currentStatement, 1)
	current, err := f.auth[3].parsePinnedPromotion(currentWire)
	require.NoError(t, err)
	require.NoError(t, receiver.persistMVCCPromotionProof(current))

	nextReceipt := f.receipt
	nextReceipt.PredecessorIndex = 3
	nextReceipt.Promotion = raftengine.NewAppliedEntryIdentity(4, 2, int32(raftpb.EntryConfChange), []byte("promote again"))
	nextStatement := f.auth[1].promotionStatement(nextReceipt, 1)
	nextWire := f.signedProof(t, nextStatement, 1)
	incoming, err := f.auth[3].parsePinnedPromotion(nextWire)
	require.NoError(t, err)
	view, err := receiver.mvccParticipationView(t.Context())
	require.NoError(t, err)
	require.NoError(t, receiver.retainMVCCPromotionGrant(t.Context(), view, f.request, incoming))
	stored, err := receiver.loadMVCCPromotionProof(f.request.Peer)
	require.NoError(t, err)
	require.Equal(t, nextWire, stored.wire)

	receiver.mvccPeerConf.Store(f.after)
	receiver.configIndex.Store(4)
	receiver.appliedIndex.Store(4)
	testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm).receipt = &nextReceipt
	view, err = receiver.mvccParticipationView(t.Context())
	require.NoError(t, err)
	require.NoError(t, receiver.verifyMVCCPromotion(t.Context(), view, f.request, stored.wire))
}

func TestMVCCDeferredCommitReplyRetainsPromotionProof(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	e := f.node(t, 3, 2, f.after, &f.receipt)
	wire := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	grant, err := f.auth[3].parsePinnedPromotion(wire)
	require.NoError(t, err)
	require.NoError(t, e.persistMVCCPromotionProof(grant))

	msg := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(3), To: proto.Uint64(2)}
	budget := newStorageWorkBudget(pipelineControlBytes, pipelineControlItems)
	reserved, err := budget.tryAcquire(outboundDispatchBytes(&msg))
	require.NoError(t, err)
	defer reserved.Release()
	e.storagePipeline = &engineStoragePipeline{outboundControl: budget, stepReply: reserved}
	require.True(t, e.holdPipelineCommitReply(&msg, 1, 2, 2))
	reply := e.storagePipeline.commitReplies[0].request
	defer closeDispatchRequest(reply)
	require.Equal(t, wire, reply.promotionProof)
	require.Same(t, reserved, e.storagePipeline.stepReply, "the bare message reservation cannot cover the proof")
	require.Greater(t, reply.permit.bytes, reserved.bytes)
}

func TestMVCCPromotedLeaderReachesVoterBehindInterveningConfiguration(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	predecessor := raftengine.NativeConfiguration{Index: 3, Voters: []uint64{1, 2}, Learners: []uint64{3, 4}}
	successor := raftengine.NativeConfiguration{Index: 4, Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
	transition := mvccPromotionTransition(&predecessor, successor)
	require.NotNil(t, transition)
	receipt := f.receipt
	receipt.MVCCLearnerPromotionTransition = *transition
	receipt.Promotion = raftengine.NewAppliedEntryIdentity(4, 2, int32(raftpb.EntryConfChange), []byte("promote after config change"))
	statement := f.auth[1].promotionStatement(receipt, 1)
	proof := f.signedProof(t, statement, 1)
	follower := f.node(t, 2, 1, f.before, nil)
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(3), LogTerm: proto.Uint64(2), Index: proto.Uint64(4)}
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
	})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
	queued := <-follower.stepCh
	require.NoError(t, follower.stepAdmittedMessage(&queued))
}

func TestMVCCPromotedVoterRestartFromOldSnapshotWithoutReceipt(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	leader := f.node(t, 1, 1, f.before, nil)
	leader.nativeConfigurationIndex = 1
	f.markLegacySender(leader, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, leader.fsm).add = raftengine.AppliedEntryIdentity{}
	require.ErrorIs(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request), errMVCCPromotionCertificate)
	leader.mvccPeerApplied = map[uint64]mvccPeerAppliedReport{2: {index: 1}}
	require.NoError(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request))
}

func TestMVCCPromotedVoterWithoutReceiptUsesPersistedGrant(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	previous := f.node(t, 3, 2, f.after, nil)
	wire := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	grant, err := f.auth[3].parsePinnedPromotion(wire)
	require.NoError(t, err)
	require.NoError(t, previous.persistMVCCPromotionProof(grant))

	candidate := f.node(t, 3, 2, f.after, nil)
	candidate.dataDir = previous.dataDir
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	request := dispatchRequest{msg: message, participation: mvccPeerParticipation{From: f.request.Participation}}
	require.NoError(t, candidate.captureMVCCPromotions(&request))
	require.Equal(t, wire, request.promotionProof)

	follower := f.node(t, 2, 1, f.before, nil)
	signed, err := f.auth[3].signFrame(message, mvccPeerWireContext{Participation: request.participation, Promotion: request.promotionProof})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), signed))
}

func TestMVCCLegacyLearnerPromotionSendsCertifiedProofAfterUpgrade(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	receipt := f.receipt
	receipt.Add = raftengine.AppliedEntryIdentity{Index: f.request.AddedIndex}
	issuer := f.node(t, 1, 2, f.after, &receipt)
	f.markLegacySender(issuer, 2)
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Term: proto.Uint64(1), Commit: proto.Uint64(2)}
	wire := signPromotionTestMessage(t, issuer, &msg)
	candidate := f.node(t, 3, 2, f.after, &receipt)
	f.markLegacySender(candidate, 2)
	require.NoError(t, candidate.admitTransportMessage(t.Context(), wire))
	require.FileExists(t, candidate.mvccPromotionProofPath(3))

	vote := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	request := dispatchRequest{msg: vote, participation: mvccPeerParticipation{From: f.request.Participation}}
	require.NoError(t, candidate.captureMVCCPromotions(&request))
	require.NotEmpty(t, request.promotionProof)
	follower := f.node(t, 2, 1, f.before, nil)
	f.markLegacySender(follower, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm).add = raftengine.AppliedEntryIdentity{}
	signed, err := f.auth[3].signFrame(vote, mvccPeerWireContext{Participation: request.participation, Promotion: request.promotionProof})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), signed))
}

func TestMVCCMixedAddIdentitiesAcceptCertifiedPromotion(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	legacy := f.receipt
	legacy.Add = raftengine.AppliedEntryIdentity{Index: f.request.AddedIndex}
	proof := f.signedProof(t, f.auth[1].promotionStatement(legacy, 1), 1)
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	frame := mvccPeerWireContext{Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof}
	wire, err := f.auth[3].signFrame(message, frame)
	require.NoError(t, err)
	// This replica retained the full add identity but has not applied the
	// promotion. The issuer retained only an index after an old snapshot.
	lagging := f.node(t, 2, 1, f.before, nil)
	require.NoError(t, lagging.admitTransportMessage(t.Context(), wire))
	// Once the promotion is locally applied, the voter role is authoritative
	// even though its receipt uses a different physical add identity.
	updated := f.node(t, 2, 2, f.after, &f.receipt)
	require.NoError(t, updated.admitTransportMessage(t.Context(), wire))
}

func TestMVCCMixedAddReceiptReusesPinnedGrant(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	legacy := f.receipt
	legacy.Add = raftengine.AppliedEntryIdentity{Index: f.request.AddedIndex}
	candidate := f.node(t, 3, 2, f.after, &legacy)
	f.markLegacySender(candidate, 2)
	wire := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	grant, err := f.auth[3].parsePinnedPromotion(wire)
	require.NoError(t, err)
	require.NoError(t, candidate.persistMVCCPromotionProof(grant))
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	request := dispatchRequest{msg: message, participation: mvccPeerParticipation{From: f.request.Participation}}
	require.NoError(t, candidate.captureMVCCPromotions(&request))
	require.Equal(t, wire, request.promotionProof)
}

func TestMVCCRepromotedVoterReplacesStaleGrant(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	candidate := f.node(t, 3, 2, f.after, &f.receipt)
	oldWire := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	oldGrant, err := f.auth[3].parsePinnedPromotion(oldWire)
	require.NoError(t, err)
	require.NoError(t, candidate.persistMVCCPromotionProof(oldGrant))

	second := f.receipt
	second.Add.Index = 4
	second.Promotion.Index = 5
	second.PredecessorIndex = 4
	second.Participation = [32]byte{11}
	request := f.request
	request.AddedIndex = second.Add.Index
	request.Participation = second.Participation
	candidate.fsm = &promotionReceiptTestFSM{request: request, add: second.Add, receipt: &second}
	candidate.appliedIndex.Store(5)
	newWire := f.signedProof(t, f.auth[1].promotionStatement(second, 1), 1)
	newGrant, err := f.auth[3].parsePinnedPromotion(newWire)
	require.NoError(t, err)
	view, err := candidate.mvccParticipationView(t.Context())
	require.NoError(t, err)
	require.NoError(t, candidate.retainMVCCPromotionGrant(t.Context(), view, request, newGrant))
	got, err := candidate.loadMVCCPromotionProof(3)
	require.NoError(t, err)
	require.Equal(t, newWire, got.wire)
}

func TestMVCCRepromotionRetainsNewGrantBeforeSecondApply(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	// The old receipt survives the demotion while the applied configuration
	// already lists this member as a learner again.
	candidate := f.node(t, 3, 2, f.before, &f.receipt)
	oldWire := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	oldGrant, err := f.auth[3].parsePinnedPromotion(oldWire)
	require.NoError(t, err)
	require.NoError(t, candidate.persistMVCCPromotionProof(oldGrant))
	second := f.receipt
	second.Promotion.Index = 5
	newWire := f.signedProof(t, f.auth[1].promotionStatement(second, 1), 1)
	newGrant, err := f.auth[3].parsePinnedPromotion(newWire)
	require.NoError(t, err)
	view, err := candidate.mvccParticipationView(t.Context())
	require.NoError(t, err)
	require.NoError(t, candidate.retainMVCCPromotionGrant(t.Context(), view, f.request, newGrant))
	require.NoError(t, candidate.retainMVCCPromotionGrant(t.Context(), view, f.request, oldGrant),
		"a delayed old heartbeat cannot replace the future grant")
	got, err := candidate.loadMVCCPromotionProof(3)
	require.NoError(t, err)
	require.Equal(t, newWire, got.wire)
	// After the second promotion applies, the candidate can reuse the grant.
	restarted := f.node(t, 3, 5, f.after, &second)
	restarted.dataDir = candidate.dataDir
	restartedFSM, ok := restarted.fsm.(*promotionReceiptTestFSM)
	require.True(t, ok)
	proof, err := restarted.committedMVCCPromotionProof(t.Context(), restartedFSM, f.request)
	require.NoError(t, err)
	require.Equal(t, newWire, proof)
}

func TestMVCCPromotedVoterAcceptsZeroDestinationReplyFromLaggingVoter(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	candidate := f.node(t, 3, 2, f.after, &f.receipt)
	reply := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(3),
		Term: proto.Uint64(1), Reject: proto.Bool(true), Index: proto.Uint64(1)}
	wire, err := f.auth[2].signFrame(reply, mvccPeerWireContext{AppliedIndex: 1})
	require.NoError(t, err)
	require.NoError(t, candidate.admitTransportMessage(t.Context(), wire))
	admitted := <-candidate.stepCh
	require.Equal(t, reply.GetType(), admitted.GetType())

	stillLearner := f.node(t, 3, 1, f.before, nil)
	require.ErrorIs(t, stillLearner.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	wrong := reply
	wire, err = f.auth[2].signFrame(wrong, mvccPeerWireContext{Participation: mvccPeerParticipation{From: [32]byte{9}}})
	require.NoError(t, err)
	require.ErrorIs(t, candidate.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
}

func TestMVCCJointDemotionKeepsOutgoingVoterAuthority(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	joint := &raftpb.ConfState{Voters: []uint64{2}, VotersOutgoing: []uint64{2, 3}, LearnersNext: []uint64{3}}
	require.False(t, mvccPeerIsLearner(joint, 3))
	require.True(t, mvccPeerCanVote(joint, 3))
	sender := f.node(t, 3, 2, joint, &f.receipt)
	receiver := f.node(t, 2, 2, joint, &f.receipt)
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(1), Commit: proto.Uint64(2)}
	wire := signPromotionTestMessage(t, sender, &message)
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
	admitted := <-receiver.stepCh
	require.Equal(t, message.GetType(), admitted.GetType())
}

func TestMVCCPromotionWaitsForEveryVoterToApplyLearnerAddress(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	leader := f.node(t, 1, 1, f.before, nil)
	leader.nativeConfigurationIndex = 1
	require.ErrorIs(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request), errMVCCPromotionCertificate)
	response := raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)}
	wire, err := f.auth[2].signFrame(response, mvccPeerWireContext{AppliedIndex: 1})
	require.NoError(t, err)
	_, _, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	require.NoError(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request))
	wire, err = f.auth[2].signFrame(response, mvccPeerWireContext{AppliedIndex: 3})
	require.NoError(t, err)
	_, _, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	wire, err = f.auth[2].signFrame(response, mvccPeerWireContext{AppliedIndex: 1})
	require.NoError(t, err)
	_, _, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	require.Equal(t, uint64(3), leader.mvccPeerApplied[2].index, "delayed replies cannot retract an applied report")

	// A report from an older participation generation cannot authorize a
	// later learner enrollment with the same peer ID.
	leader.mvccPeerApplied[2] = mvccPeerAppliedReport{participation: [32]byte{9}, index: 10}
	require.ErrorIs(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request), errMVCCPromotionCertificate)
}

func TestMVCCPromotedVoterSendsAfterReplayBeforeGrant(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	candidate := f.node(t, 3, 2, f.after, &f.receipt)
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	request := dispatchRequest{msg: message, participation: mvccPeerParticipation{From: f.request.Participation}}
	require.NoError(t, candidate.captureMVCCPromotions(&request))
	require.Empty(t, request.promotionProof)
	follower := f.node(t, 2, 2, f.after, &f.receipt)
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{Participation: request.participation})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
}

func TestMVCCLegacyParticipationDoesNotAuthorizeCurrentLearnerOrNewEnrollment(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	learner := f.node(t, 3, 1, f.before, nil)
	f.markLegacySender(learner, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, learner.fsm).add = raftengine.AppliedEntryIdentity{}
	require.ErrorIs(t, learner.captureMVCCDispatch(&dispatchRequest{msg: message}), errMVCCPeerParticipation)
	require.ErrorIs(t, learner.captureMVCCPromotions(&dispatchRequest{
		msg: message, participation: mvccPeerParticipation{From: f.request.Participation},
	}), errMVCCPeerParticipation)
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation},
	})
	require.NoError(t, err)
	follower := f.node(t, 2, 1, f.before, nil)
	f.markLegacySender(follower, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm).add = raftengine.AppliedEntryIdentity{}
	require.ErrorIs(t, follower.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	message.Type = raftpb.MsgApp.Enum()
	message.Term = proto.Uint64(99)
	wire, err = f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation},
	})
	require.NoError(t, err)
	require.ErrorIs(t, follower.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	require.ErrorIs(t, follower.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
	require.Empty(t, follower.stepCh)
	require.Equal(t, uint64(1), follower.rawNode.BasicStatus().GetTerm())
}

func TestMVCCLegacyFollowerAcceptsPromotedVoterWithReceipt(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	follower := f.node(t, 2, 1, f.before, nil)
	f.markLegacySender(follower, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm).add = raftengine.AppliedEntryIdentity{}
	statement := f.auth[1].promotionStatement(f.receipt, 1)
	proof := f.signedProof(t, statement, 1)
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
	})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
}

func TestMVCCOfflineLearnerRoutesReplyToNewPromotedLeader(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	newLearner := f.request
	newLearner.AddedIndex = 2
	newLearner.Minimum = 2
	oldLearner := f.request
	oldLearner.Peer = 4
	oldLearner.Participation = [32]byte{9}
	oldConfig := &raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{4}}
	newConfig := &raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}}
	predecessor := raftengine.NativeConfiguration{Index: 2, Voters: []uint64{1, 2}, Learners: []uint64{4, 3}}
	successor := raftengine.NativeConfiguration{Index: 3, Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}
	transition := mvccPromotionTransition(&predecessor, successor)
	require.NotNil(t, transition)
	receipt := f.receipt
	receipt.MVCCLearnerPromotionTransition = *transition
	receipt.Add = raftengine.NewAppliedEntryIdentity(2, 1, int32(raftpb.EntryConfChange), []byte("add second learner"))
	receipt.Promotion = raftengine.NewAppliedEntryIdentity(3, 1, int32(f.entry.GetType()), f.entry.GetData())
	old := f.node(t, 4, 1, oldConfig, nil)
	old.peers = map[uint64]Peer{
		1: {NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"},
		2: {NodeID: 2, ID: "n2", Address: "127.0.0.1:7002"},
		4: {NodeID: 4, ID: "n4", Address: "127.0.0.1:7004"},
	}
	old.applied = 1
	old.transport = NewGRPCTransport(nil)
	old.perPeerQueueSize = 8
	dispatched := make(chan raftpb.Message, 8)
	old.dispatchFn = func(_ context.Context, request dispatchRequest) error {
		dispatched <- request.msg
		return nil
	}
	old.peerDispatchers = make(map[uint64]*peerQueues)
	ctx, cancel := context.WithCancel(t.Context())
	old.dispatchCtx = ctx
	t.Cleanup(func() {
		cancel()
		old.dispatchWG.Wait()
		require.NoError(t, old.transport.Close())
	})
	oldFSM := testutil.RequireType[*promotionReceiptTestFSM](t, old.fsm)
	oldFSM.request = oldLearner
	oldFSM.StateMachine = &testStateMachine{}
	proof := f.signedProof(t, f.auth[1].promotionStatement(receipt, 1), 1)
	message := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(3), To: proto.Uint64(4),
		Term: proto.Uint64(1), Index: proto.Uint64(1), LogTerm: proto.Uint64(1)}
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: newLearner.Participation, To: oldLearner.Participation},
		Promotion:     proof, SenderID: "n3", SenderAddress: "127.0.0.1:7003",
	})
	require.NoError(t, err)
	legacyFrame, err := decodeMVCCPeerFrame(wire.Context, len(f.auth[4].peers))
	require.NoError(t, err)
	require.Empty(t, legacyFrame.SenderID)
	require.Empty(t, legacyFrame.SenderAddress)
	legacyStatement, err := f.auth[3].statement(wire, legacyFrame)
	require.NoError(t, err)
	require.True(t, ed25519.Verify(f.auth[4].peers[3], legacyStatement, legacyFrame.Signature),
		"a peer without the route extension must still verify the signed message")
	require.NoError(t, old.admitTransportMessage(t.Context(), wire))
	queued := <-old.stepCh
	require.NoError(t, old.stepAdmittedMessage(&queued))
	_ = promotionTestReadyMessage(t, old.rawNode, old.storage, raftpb.MsgAppResp, 3)
	route, err := old.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:7003", route.Address)
	require.Equal(t, "n3", route.ID)
	require.Contains(t, old.peerDispatchers, uint64(3))
	require.Equal(t, "n2", old.peers[2].ID)

	// The old learner has not applied member 3's enrollment. Its signed
	// append rejection therefore addresses participation zero, which must be
	// accepted by the promoted leader for Raft's backtracking to proceed.
	newLeader := f.node(t, 3, 3, newConfig, &receipt)
	newLeader.configIndex.Store(3)
	fsm := testutil.RequireType[*promotionReceiptTestFSM](t, newLeader.fsm)
	fsm.request = newLearner
	fsm.otherRequests = []raftengine.LearnerSnapshotRequest{oldLearner}
	newLeader.status.State = raftengine.StateLeader
	reply := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(4), To: proto.Uint64(3),
		Term: proto.Uint64(newLeader.status.Term), Reject: proto.Bool(true), Index: proto.Uint64(1)}
	replyWire, err := f.auth[4].signFrame(reply, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: oldLearner.Participation},
	})
	require.NoError(t, err)
	require.NoError(t, newLeader.admitTransportMessage(t.Context(), replyWire))
	<-newLeader.stepCh
	reply.Term = proto.Uint64(newLeader.status.Term + 1)
	wrongTerm, err := f.auth[4].signFrame(reply, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: oldLearner.Participation},
	})
	require.NoError(t, err)
	require.ErrorIs(t, newLeader.admitTransportMessage(t.Context(), wrongTerm), errMVCCPeerParticipation)

	// Drive the actual Raft candidate to leadership with a predecessor voter,
	// then deliver its append to the lagging learner and return the rejection.
	supporter := f.node(t, 2, 3, newConfig, nil)
	campaignMVCCPromotedLeader(t, newLeader, supporter)
	require.Equal(t, etcdraft.StateLeader, newLeader.rawNode.BasicStatus().RaftState)
	newLeader.status.Term = newLeader.rawNode.BasicStatus().GetTerm()
	newLeader.isLeader.Store(true)
	newLeader.peers = map[uint64]Peer{
		1: {NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"},
		2: {NodeID: 2, ID: "n2", Address: "127.0.0.1:7992"},
		3: {NodeID: 3, ID: "n3", Address: "127.0.0.1:7003"},
		4: {NodeID: 4, ID: "n4", Address: "127.0.0.1:7004"},
		5: {NodeID: 5, ID: "n5", Address: "127.0.0.1:7005"},
	}
	newLeader.voterCount = 3
	newLeader.recordQuorumAck(raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(4),
		To: proto.Uint64(3), Term: proto.Uint64(newLeader.status.Term)})
	require.NotContains(t, newLeader.ackTracker.peerAcks, uint64(4),
		"a learner must not establish a voter read lease even when present in the address cache")
	parsed, err := f.auth[3].parsePinnedPromotion(proof)
	require.NoError(t, err)
	require.NoError(t, newLeader.persistMVCCPromotionProof(parsed))
	newLeader.localID, newLeader.localAddress = "n3", "127.0.0.1:7003"
	appendMessage := firstMVCCPromotedAppend(t, newLeader, supporter)
	appendWire := signPromotionTestMessage(t, newLeader, appendMessage)
	require.NoError(t, old.admitTransportMessage(t.Context(), appendWire))
	queued = <-old.stepCh
	require.NoError(t, old.stepAdmittedMessage(&queued))
	rejection := promotionTestReadyMessage(t, old.rawNode, old.storage, raftpb.MsgAppResp, 3)
	require.True(t, rejection.GetReject())
	rejectionWire := signPromotionTestMessage(t, old, rejection)
	require.NoError(t, newLeader.admitTransportMessage(t.Context(), rejectionWire))
	queued = <-newLeader.stepCh
	require.NoError(t, newLeader.stepAdmittedMessage(&queued))
	catchup := promotionTestReadyMessage(t, newLeader.rawNode, newLeader.storage, raftpb.MsgSnap, 4)
	require.Equal(t, uint64(3), catchup.GetSnapshot().GetMetadata().GetIndex())
	catchup.Snapshot.Data = []byte{0, 0, 0, 0}
	catchupWire := signPromotionTestMessage(t, newLeader, catchup)
	require.NoError(t, old.admitTransportMessage(t.Context(), catchupWire))
	queued = <-old.stepCh
	require.NoError(t, old.stepAdmittedMessage(&queued))
	require.NotContains(t, old.peers, uint64(5), "Step alone cannot publish the route")
	require.NoError(t, old.drainReady())
	persisted, found, err := loadPersistedPeersState(old.dataDir)
	require.NoError(t, err)
	require.True(t, found)
	require.Contains(t, persisted.Peers, Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter})
	require.Contains(t, persisted.Peers, Peer{NodeID: 5, ID: "n5", Address: "127.0.0.1:7005", Suffrage: SuffrageLearner})
	require.Contains(t, persisted.Peers, Peer{NodeID: 2, ID: "n2", Address: "127.0.0.1:7992", Suffrage: SuffrageVoter})
	require.Equal(t, "127.0.0.1:7992", old.peers[2].Address)
	accepted := testutil.Recv(t, dispatched, time.Second, "learner snapshot reply")
	require.Equal(t, raftpb.MsgAppResp, accepted.GetType())
	require.False(t, accepted.GetReject())
	require.NoError(t, newLeader.admitTransportMessage(t.Context(), accepted))
	queued = <-newLeader.stepCh
	require.NoError(t, newLeader.stepAdmittedMessage(&queued))
	require.NoError(t, newLeader.rawNode.Propose([]byte("post-promotion")))
	nodes := map[uint64]*Engine{2: supporter, 3: newLeader, 4: old}
	for attempt := 0; attempt < 20 && old.rawNode.BasicStatus().GetCommit() < 5; attempt++ {
		if !advanceMVCCPromotionNodes(t, nodes, newLeader, supporter, old) {
			break
		}
	}
	require.GreaterOrEqual(t, old.rawNode.BasicStatus().GetCommit(), uint64(5))
	entries, err := old.storage.Entries(5, 6, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("post-promotion"), entries[0].GetData())
}

func TestMVCCOversizedOptionalRouteKeepsRaftDispatch(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	sender := f.node(t, 3, 2, f.after, &f.receipt)
	sender.localID = strings.Repeat("x", int(maxPersistedPeerStr)+1)
	sender.localAddress = "127.0.0.1:7003"
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	var wire raftpb.Message
	sender.dispatchFn = func(_ context.Context, req dispatchRequest) error {
		wire = req.msg
		return nil
	}
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2), Term: proto.Uint64(1)}
	req := dispatchRequest{msg: message, participation: mvccPeerParticipation{From: f.request.Participation}, promotionProof: proof}
	require.NoError(t, sender.captureMVCCSenderRoute(&req))
	require.NoError(t, sender.dispatchTransport(t.Context(), req))
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
}

func TestMVCCNewTermLeaderRouteEnablesSnapshotCatchup(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	leader := f.node(t, 1, 5, f.after, &f.receipt)
	supporter := f.node(t, 3, 5, f.after, &f.receipt)
	follower, followerAddress := serveMVCCSnapshotUpgradeReceiver(t, f, nil)
	follower.storage = promotionTestStorage(t, 2, f.after)
	follower.rawNode = promotionTestRawNode(t, 2, 2, follower.storage)
	stale := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	leaderTransport := NewGRPCTransport([]Peer{{NodeID: 2, ID: "n2", Address: followerAddress}})
	leaderTransport.setSnapshotRoutesRequired(true)
	leaderTransport.SetHandler(leader.admitTransportMessage)
	t.Cleanup(func() { require.NoError(t, leaderTransport.Close()) })
	leaderAddress := serveSnapshotUpgradeRPC(t, leaderTransport.Register)
	current := stale
	current.Address = leaderAddress
	other := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter}
	followerPeer := Peer{NodeID: 2, ID: "n2", Address: followerAddress, Suffrage: SuffrageVoter}
	leader.peers = makeSnapshotPeerMap([]Peer{stale, followerPeer, other})
	leader.localID, leader.localAddress = current.ID, current.Address
	follower.peers = makeSnapshotPeerMap([]Peer{stale, followerPeer, other})
	follower.transport = NewGRPCTransport([]Peer{stale})
	t.Cleanup(func() { require.NoError(t, follower.transport.Close()) })

	campaignMVCCPromotedLeader(t, leader, supporter)
	appendMessage := promotionTestReadyMessage(t, leader.rawNode, leader.storage, raftpb.MsgApp, 2)
	appendWire := signPromotionTestMessage(t, leader, appendMessage)
	stepMVCCRouteTestMessage(t, follower, appendWire)
	reply := promotionTestReadyMessage(t, follower.rawNode, follower.storage, raftpb.MsgAppResp, 1)
	require.True(t, reply.GetReject())
	transportRoute, err := follower.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, current, transportRoute)
	require.Equal(t, stale, follower.peers[1], "the signed route must not replace the applied peer")

	require.NoError(t, follower.transport.Dispatch(t.Context(), signPromotionTestMessage(t, follower, reply)))
	queued := testutil.Recv(t, leader.stepCh, time.Second, "rejection at the new leader address")
	require.NoError(t, leader.stepAdmittedMessage(&queued))
	catchup := promotionTestReadyMessage(t, leader.rawNode, leader.storage, raftpb.MsgSnap, 2)
	require.Equal(t, uint64(5), snapshotIndex(catchup.GetSnapshot()))
	catchup.Snapshot.Data = []byte{0, 0, 0, 0}
	require.NoError(t, leaderTransport.Dispatch(t.Context(), signPromotionTestMessage(t, leader, catchup)))
	queued = testutil.Recv(t, follower.stepCh, time.Second, "Raft catch-up snapshot")
	require.NoError(t, follower.stepAdmittedMessage(&queued))
	require.NoError(t, follower.drainReady())
	require.Equal(t, uint64(5), follower.AppliedIndex())
	require.Equal(t, stale, follower.peers[1])
	transportRoute, err = follower.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, current, transportRoute)

	restarted := f.node(t, 2, 5, f.after, &f.receipt)
	restarted.peers = makeSnapshotPeerMap([]Peer{stale, followerPeer, other})
	restarted.transport = NewGRPCTransport([]Peer{stale})
	t.Cleanup(func() { require.NoError(t, restarted.transport.Close()) })
	retryEndpoint := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, retryEndpoint.Close()) })
	retryEndpoint.SetSpoolDir(restarted.dataDir)
	retryEndpoint.setSnapshotRoutesRequired(true)
	retryEndpoint.SetHandler(restarted.admitTransportMessage)
	retryEndpoint.setObsoleteSnapshotHandler(restarted.AppliedIndex, restarted.admitObsoleteMVCCSnapshot)
	leaderTransport.UpsertPeer(Peer{NodeID: 2, ID: "n2", Address: serveSnapshotUpgradeRPC(t, retryEndpoint.Register)})

	// The original ACK was lost. A retry against the already-applied index
	// must reach Raft and produce an ACK at the moved listener.
	require.NoError(t, leaderTransport.Dispatch(t.Context(), signPromotionTestMessage(t, leader, catchup)))
	retry := testutil.Recv(t, restarted.stepCh, time.Second, "streamed obsolete snapshot")
	require.Empty(t, retry.GetSnapshot().GetData())
	require.NoError(t, restarted.stepAdmittedMessage(&retry))
	ack := promotionTestReadyMessage(t, restarted.rawNode, restarted.storage, raftpb.MsgAppResp, 1)
	require.Equal(t, uint64(5), ack.GetIndex())
	require.NoError(t, restarted.transport.Dispatch(t.Context(), signPromotionTestMessage(t, restarted, ack)))
	queued = testutil.Recv(t, leader.stepCh, time.Second, "moved leader snapshot acknowledgment")
	require.NoError(t, leader.stepAdmittedMessage(&queued))
	next := promotionTestReadyMessage(t, leader.rawNode, leader.storage, raftpb.MsgApp, 2)
	require.Equal(t, uint64(6), next.GetEntries()[0].GetIndex())
	require.Equal(t, stale, restarted.peers[1])
}

func TestMVCCLeaderReplyRouteCanFollowAVoteInTheNewTerm(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	committed := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	receiver.peers = makeSnapshotPeerMap([]Peer{committed})
	receiver.transport = NewGRPCTransport([]Peer{committed})
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	newRoute := committed
	newRoute.Address = "127.0.0.1:7101"
	frame := mvccPeerWireContext{SenderID: newRoute.ID, SenderAddress: newRoute.Address}
	vote := raftpb.Message{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
		Term: proto.Uint64(2), Index: proto.Uint64(3), LogTerm: proto.Uint64(1)}
	voteWire, err := f.auth[1].signFrame(vote, frame)
	require.NoError(t, err)
	stepMVCCRouteTestMessage(t, receiver, voteWire)
	require.Equal(t, uint64(1), receiver.rawNode.BasicStatus().GetVote())
	actual, err := receiver.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, committed, actual)

	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(2)}
	heartbeatWire, err := f.auth[1].signFrame(heartbeat, frame)
	require.NoError(t, err)
	stepMVCCRouteTestMessage(t, receiver, heartbeatWire)
	actual, err = receiver.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, newRoute, actual)
	require.Equal(t, committed, receiver.peers[1])
}

func TestMVCCLeaderReplyRouteAfterVotingForDifferentCandidate(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(strconv.FormatBool(async), func(t *testing.T) {
			f := newMVCCPromotionTestFixture(t)
			state := &raftpb.ConfState{Voters: []uint64{1, 2, 3, 4, 5}}
			receiver := f.node(t, 2, 2, state, nil)
			cfg := normalizeLimitConfig(normalizeTimingConfig(OpenConfig{NodeID: 2}))
			raw, err := newRawNodeWithStorageMode(cfg, receiver.storage, 2, async)
			require.NoError(t, err)
			receiver.rawNode = raw
			stale := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
			receiver.peers = makeSnapshotPeerMap([]Peer{stale})
			receiver.transport = NewGRPCTransport([]Peer{stale})
			t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
			step := func(wire raftpb.Message) {
				t.Helper()
				require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
				queued := testutil.Recv(t, receiver.stepCh, time.Second, "signed Raft message")
				if async {
					require.NoError(t, receiver.stepPipelineOwner(&queued))
				} else {
					require.NoError(t, receiver.stepAdmittedMessage(&queued))
				}
			}
			vote := raftpb.Message{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(4), To: proto.Uint64(2),
				Term: proto.Uint64(2), Index: proto.Uint64(3), LogTerm: proto.Uint64(1)}
			wire, err := f.auth[4].signFrame(vote, mvccPeerWireContext{})
			require.NoError(t, err)
			step(wire)
			require.Equal(t, uint64(4), raw.BasicStatus().GetVote())

			// Voter 1 won the term with votes from the other three voters.
			current := stale
			current.Address = "127.0.0.1:7101"
			message := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
				Term: proto.Uint64(2), Index: proto.Uint64(3), LogTerm: proto.Uint64(1)}
			wire, err = f.auth[1].signFrame(message, mvccPeerWireContext{SenderID: current.ID, SenderAddress: current.Address})
			require.NoError(t, err)
			step(wire)
			require.True(t, acceptedMVCCLeader(raw.BasicStatus(), 2, 1))
			actual, err := receiver.transport.peerFor(1)
			require.NoError(t, err)
			require.Equal(t, current, actual)
			require.Equal(t, stale, receiver.peers[1])
		})
	}
}

func TestMVCCAsyncOwnerPublishesLeaderReplyRoute(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 2, f.after, &f.receipt)
	cfg := normalizeLimitConfig(normalizeTimingConfig(OpenConfig{NodeID: 2}))
	raw, err := newRawNodeWithStorageMode(cfg, receiver.storage, 2, true)
	require.NoError(t, err)
	receiver.rawNode = raw
	stale := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	receiver.transport = NewGRPCTransport([]Peer{stale})
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	receiver.peers = makeSnapshotPeerMap([]Peer{stale})
	current := stale
	current.Address = "127.0.0.1:7101"
	frame := mvccPeerWireContext{SenderID: current.ID, SenderAddress: current.Address}
	message := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
		Term: proto.Uint64(2), Index: proto.Uint64(3), LogTerm: proto.Uint64(1)}
	wire, err := f.auth[1].signFrame(message, frame)
	require.NoError(t, err)
	require.NoError(t, receiver.stepPipelineOwner(&wire))
	require.True(t, acceptedMVCCLeader(raw.BasicStatus(), 2, 1))
	updated, err := receiver.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, current, updated)
	require.Equal(t, stale, receiver.peers[1])
}

func TestMVCCKnownLearnerPromotedLeaderReplyRoute(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(strconv.FormatBool(async), func(t *testing.T) {
			checkMVCCKnownLearnerPromotedLeaderReplyRoute(t, async)
		})
	}
}

func checkMVCCKnownLearnerPromotedLeaderReplyRoute(t *testing.T, async bool) {
	t.Helper()
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 1, f.before, nil)
	require.NoError(t, receiver.storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(1), Vote: proto.Uint64(1)}))
	cfg := normalizeLimitConfig(normalizeTimingConfig(OpenConfig{NodeID: 2}))
	raw, err := newRawNodeWithStorageMode(cfg, receiver.storage, 1, async)
	require.NoError(t, err)
	receiver.rawNode = raw
	old := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageLearner}
	receiver.peers = makeSnapshotPeerMap([]Peer{old})
	receiver.transport = NewGRPCTransport([]Peer{old})
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	moved := old
	movedAddress, replies := mvccElectionReplyEndpoint(t)
	moved.Address = movedAddress
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	sign := func(term uint64, certificate []byte) raftpb.Message {
		t.Helper()
		message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2), Term: proto.Uint64(term)}
		wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{SenderID: moved.ID, SenderAddress: moved.Address,
			Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: certificate})
		require.NoError(t, err)
		return wire
	}
	step := func(wire raftpb.Message) error {
		if async {
			return receiver.stepPipelineOwner(&wire)
		}
		return receiver.stepAdmittedMessage(&wire)
	}
	assertRoute := func(want Peer) {
		t.Helper()
		got, err := receiver.transport.peerFor(3)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	forged := bytes.Clone(proof)
	forged[len(forged)-1] ^= 1
	for _, certificate := range [][]byte{nil, forged} {
		wire := sign(2, certificate)
		require.ErrorIs(t, receiver.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
		err := step(wire)
		if async {
			require.NoError(t, err, "the async owner silently drops denied messages")
		} else {
			require.ErrorIs(t, err, errMVCCPeerParticipation)
		}
		assertRoute(old)
	}
	require.NoError(t, step(sign(1, proof)))
	require.Zero(t, raw.BasicStatus().Lead)
	assertRoute(old)
	valid := sign(2, proof)
	require.NoError(t, receiver.admitTransportMessage(t.Context(), valid))
	queued := testutil.Recv(t, receiver.stepCh, time.Second, "promoted leader heartbeat")
	require.NoError(t, step(queued))
	require.True(t, acceptedMVCCLeader(raw.BasicStatus(), 2, 3))
	assertRoute(moved)
	require.Equal(t, old, receiver.peers[3])
	// An installed historical inventory still names this sender as a
	// learner. Publishing the inventory must preserve the reply binding.
	require.NoError(t, receiver.publishSnapshotRoutes(receivedSnapshotInventory{members: []Peer{old}, index: 1}))
	assertRoute(moved)
	updated := old
	updated.Suffrage = SuffrageVoter
	receiver.applyAddedPeer(updated.NodeID, updated, true)
	require.Equal(t, updated, receiver.peers[3])
	moved.Suffrage = SuffrageVoter
	assertRoute(moved)
	// A historical AddVoter may also target a member already applied as a voter.
	updated.Address = "127.0.0.1:7203"
	receiver.applyAddedPeer(updated.NodeID, updated, true)
	require.Equal(t, updated, receiver.peers[3])
	assertRoute(moved)

	appendMsg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), Index: proto.Uint64(1), LogTerm: proto.Uint64(1), Commit: proto.Uint64(1)}
	wire, err := f.auth[3].signFrame(appendMsg, mvccPeerWireContext{
		SenderID: old.ID, SenderAddress: movedAddress,
		Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
	})
	require.NoError(t, err)
	require.NoError(t, step(wire))
	for _, message := range raw.Ready().Messages {
		if message.GetType() == raftpb.MsgStorageAppend {
			for _, response := range message.Responses {
				if response.GetType() == raftpb.MsgAppResp {
					require.NoError(t, receiver.transport.Dispatch(t.Context(), *response))
				}
			}
		} else if message.GetType() == raftpb.MsgAppResp {
			require.NoError(t, receiver.transport.Dispatch(t.Context(), *message))
		}
	}
	ack := testutil.Recv(t, replies, time.Second, "append acknowledgment after historical membership apply")
	require.Equal(t, raftpb.MsgAppResp, ack.GetType())
	require.False(t, ack.GetReject())
}

func TestMVCCLeaderReplyRouteRecoversPersistedVote(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	nodes, peers := newTransportTestNodes(t, 2)
	for _, node := range nodes {
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	remote := NewGRPCTransport(nil)
	remote.setSnapshotRoutesRequired(true)
	remote.markSnapshotRouteCapabilityReady(f.auth[1], nil)
	staleReplies := make(chan raftpb.Message, 2)
	remote.SetHandler(func(_ context.Context, message raftpb.Message) error {
		staleReplies <- message
		return nil
	})
	t.Cleanup(func() { require.NoError(t, remote.Close()) })
	serveSnapshotUpgradeListener(t, nodes[0].lis, remote.Register)
	cfg := snapshotRouteStartupConfig(nodes[1], peers, f.auth[2])
	cfg.TickInterval = time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	open := func() *Engine {
		t.Helper()
		engine, err := Open(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
		require.NoError(t, engine.WaitStarted(ctx))
		return engine
	}
	const electionTerm = uint64(3)
	vote := raftpb.Message{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
		Term: proto.Uint64(electionTerm), Index: proto.Uint64(1), LogTerm: proto.Uint64(1)}
	wire, err := f.auth[1].signFrame(vote, mvccPeerWireContext{})
	require.NoError(t, err)
	engine := open()
	require.NoError(t, engine.handleTransportMessage(ctx, wire))
	voteReply := testutil.Recv(t, staleReplies, time.Second, "persisted vote reply")
	require.Equal(t, raftpb.MsgVoteResp, voteReply.GetType())
	require.False(t, voteReply.GetReject())
	require.NoError(t, engine.Close())
	recovered, err := readWALRestoreState(zap.NewNop(), filepath.Join(cfg.DataDir, walDirName), filepath.Join(cfg.DataDir, snapDirName))
	require.NoError(t, err)
	require.NoError(t, recovered.w.Close())
	require.Equal(t, electionTerm, recovered.hardState.GetTerm())
	require.Equal(t, uint64(1), recovered.hardState.GetVote())

	cfg.Bootstrap, cfg.Peers = false, nil
	cfg.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
	engine = open()
	require.Equal(t, electionTerm, engine.Status().Term)
	stale, err := engine.transport.peerFor(1)
	require.NoError(t, err)
	appendFrom := func(term uint64, address string) raftpb.Message {
		t.Helper()
		msg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
			Term: proto.Uint64(term), Index: proto.Uint64(1), LogTerm: proto.Uint64(1)}
		wire, err := f.auth[1].signFrame(msg, mvccPeerWireContext{SenderID: stale.ID, SenderAddress: address})
		require.NoError(t, err)
		return wire
	}
	current := stale
	moved := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, moved.Close()) })
	movedReplies := make(chan raftpb.Message, 1)
	moved.SetHandler(func(_ context.Context, message raftpb.Message) error {
		movedReplies <- message
		return nil
	})
	current.Address = serveSnapshotUpgradeRPC(t, moved.Register)
	authentic := appendFrom(electionTerm, current.Address)
	forged := proto.CloneOf(&authentic)
	forged.ProtoReflect().SetUnknown(nil)
	require.NoError(t, appendMVCCSenderRouteWire(forged, stale.ID, "127.0.0.1:7201", nil))
	require.Error(t, engine.handleTransportMessage(ctx, *forged))
	require.NoError(t, engine.handleTransportMessage(ctx, appendFrom(electionTerm-1, "127.0.0.1:7301")))
	staleReply := testutil.Recv(t, staleReplies, time.Second, "stale append response at the committed address")
	require.Equal(t, raftpb.MsgAppResp, staleReply.GetType())
	require.Equal(t, electionTerm, staleReply.GetTerm())
	stillStale, err := engine.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, stale, stillStale)
	require.NoError(t, engine.handleTransportMessage(ctx, authentic))
	reply := testutil.Recv(t, movedReplies, time.Second, "same-term append response at the signed address")
	require.Equal(t, raftpb.MsgAppResp, reply.GetType())
	require.Equal(t, electionTerm, reply.GetTerm())
	_, err = f.auth[1].verify(reply)
	require.NoError(t, err)
	updated, err := engine.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, current, updated)
	require.Equal(t, electionTerm, engine.Status().Term)
	engine.mu.RLock()
	applied := engine.peers[1]
	engine.mu.RUnlock()
	require.Equal(t, stale, applied)
}

func stepMVCCRouteTestMessage(t *testing.T, receiver *Engine, wire raftpb.Message) {
	t.Helper()
	require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
	queued := testutil.Recv(t, receiver.stepCh, time.Second, "signed Raft message")
	require.NoError(t, receiver.stepAdmittedMessage(&queued))
}

func TestMVCCLeaderReplyRouteRequiresAuthenticNewTermAndAppliedVoter(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 2, f.before, nil)
	committed := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}
	learner := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageLearner}
	receiver.peers = makeSnapshotPeerMap([]Peer{committed, learner})
	receiver.transport = NewGRPCTransport([]Peer{committed, learner})
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	assertRoute := func(want Peer) {
		t.Helper()
		got, err := receiver.transport.peerFor(want.NodeID)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	sign := func(from, term uint64, id, address string, participation [32]byte) raftpb.Message {
		t.Helper()
		message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(from), To: proto.Uint64(2), Term: proto.Uint64(term)}
		wire, err := f.auth[from].signFrame(message, mvccPeerWireContext{SenderID: id, SenderAddress: address,
			Participation: mvccPeerParticipation{From: participation}})
		require.NoError(t, err)
		return wire
	}
	newRoute := committed
	newRoute.Address = "127.0.0.1:7101"
	valid := sign(1, 3, newRoute.ID, newRoute.Address, [32]byte{})
	forged := proto.CloneOf(&valid)
	forged.ProtoReflect().SetUnknown(nil)
	require.NoError(t, appendMVCCSenderRouteWire(forged, committed.ID, "127.0.0.1:7201", nil))
	require.Error(t, receiver.admitTransportMessage(t.Context(), *forged))
	require.Error(t, receiver.stepAdmittedMessage(forged))
	require.Error(t, receiver.admitTransportMessage(t.Context(), sign(3, 3, learner.ID, "127.0.0.1:7303", f.request.Participation)))
	assertRoute(learner)
	stepMVCCRouteTestMessage(t, receiver, sign(1, 2, "different-id", "127.0.0.1:7401", [32]byte{}))
	assertRoute(committed)
	stepMVCCRouteTestMessage(t, receiver, valid)
	assertRoute(newRoute)
	stepMVCCRouteTestMessage(t, receiver, sign(1, 3, committed.ID, "127.0.0.1:7201", [32]byte{}))
	stepMVCCRouteTestMessage(t, receiver, sign(1, 2, committed.ID, "127.0.0.1:7201", [32]byte{}))
	assertRoute(newRoute)
	require.Equal(t, committed, receiver.peers[1])

	updated := committed
	updated.Address = "127.0.0.1:7501"
	receiver.applyUpdatedPeer(updated, true, valid.GetTerm())
	stepMVCCRouteTestMessage(t, receiver, valid)
	assertRoute(updated)
}

func TestMVCCStaleAppendCannotPinProvisionalReplyRoute(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 2, 1, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil)
	testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm).request.Peer = 4
	require.NoError(t, receiver.storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(1)}))
	receiver.rawNode = promotionTestRawNode(t, 2, 1, receiver.storage)
	receiver.transport = NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, receiver.transport.Close()) })
	proof := snapshotRoutesPromotionProof(t, f.auth[1], f.receipt, 3, 4)
	step := func(term uint64, address string) {
		t.Helper()
		msg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
			Term: proto.Uint64(term), Index: proto.Uint64(5), LogTerm: proto.Uint64(1)}
		wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{
			Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof, SenderID: "n3", SenderAddress: address,
		})
		require.NoError(t, err)
		require.NoError(t, receiver.admitTransportMessage(t.Context(), wire))
		queued := <-receiver.stepCh
		require.NoError(t, receiver.stepAdmittedMessage(&queued))
	}
	step(1, "127.0.0.1:7003")
	_, err := receiver.transport.peerFor(3)
	require.ErrorIs(t, err, errTransportPeerUnknown)
	_ = advancePromotionTestReady(t, receiver.rawNode, receiver.storage)
	step(2, "127.0.0.1:7103")
	require.True(t, promotionTestReadyMessage(t, receiver.rawNode, receiver.storage, raftpb.MsgAppResp, 3).GetReject())
	step(3, "127.0.0.1:7203")
	step(2, "127.0.0.1:7103")
	route, err := receiver.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:7203", route.Address)
	configured := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7303"}
	receiver.upsertPeer(configured)
	step(4, "127.0.0.1:7403")
	route, err = receiver.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:7203", route.Address)
	require.Equal(t, configured, receiver.peers[3])
	receiver.applyUpdatedPeer(configured, true, 3)
	route, err = receiver.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, configured, route)
}

func TestMVCCWaitingLearnerStagesProvisionedSender(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	learner := &Engine{nodeID: 4, peerMVCCAuth: f.auth[4]}
	request := f.request
	request.Peer = 4
	learner.awaitingMVCCLearner.Store(&mvccWaitingLearner{
		request: request, peers: map[uint64][32]byte{3: f.request.Participation}, voters: []uint64{3},
	})
	learner.peers = map[uint64]Peer{3: {NodeID: 3, ID: "n3", Address: "127.0.0.1:7003"}}
	snapshot := &raftpb.Snapshot{Data: []byte("snapshot"), Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(3), Term: proto.Uint64(1),
		ConfState: &raftpb.ConfState{Voters: []uint64{3}, Learners: []uint64{4}},
	}}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(4), Snapshot: snapshot}
	proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation, To: request.Participation},
		Payload:       sha256.Sum256(snapshot.Data), Promotion: proof, SenderID: "n3", SenderAddress: "127.0.0.1:7993",
	})
	require.NoError(t, err)
	_, routes, err := learner.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	require.NotNil(t, routes.snapshot)
	require.Equal(t, "127.0.0.1:7003", learner.peers[3].Address)
}

func campaignMVCCPromotedLeader(t *testing.T, candidate, supporter *Engine) {
	t.Helper()
	require.NoError(t, candidate.rawNode.Campaign())
	for _, round := range []struct{ request, response raftpb.MessageType }{
		{raftpb.MsgPreVote, raftpb.MsgPreVoteResp}, {raftpb.MsgVote, raftpb.MsgVoteResp},
	} {
		vote := promotionTestReadyMessage(t, candidate.rawNode, candidate.storage, round.request, supporter.nodeID)
		require.NoError(t, supporter.rawNode.Step(vote))
		response := promotionTestReadyMessage(t, supporter.rawNode, supporter.storage, round.response, candidate.nodeID)
		require.NoError(t, candidate.rawNode.Step(response))
	}
}

func firstMVCCPromotedAppend(t *testing.T, leader, supporter *Engine) *raftpb.Message {
	t.Helper()
	var appendMessage *raftpb.Message
	for _, outbound := range advancePromotionTestReady(t, leader.rawNode, leader.storage) {
		switch outbound.GetTo() {
		case 2:
			require.NoError(t, supporter.rawNode.Step(outbound))
		case 4:
			if outbound.GetType() == raftpb.MsgApp {
				appendMessage = outbound
			}
		}
	}
	require.NotNil(t, appendMessage)
	for _, outbound := range advancePromotionTestReady(t, supporter.rawNode, supporter.storage) {
		if outbound.GetTo() == 3 {
			require.NoError(t, leader.rawNode.Step(outbound))
		}
	}
	return appendMessage
}

func advanceMVCCPromotionNodes(t *testing.T, nodes map[uint64]*Engine, ordered ...*Engine) bool {
	t.Helper()
	progressed := false
	for _, node := range ordered {
		if !node.rawNode.HasReady() {
			continue
		}
		progressed = true
		rd := node.rawNode.Ready()
		if !etcdraft.IsEmptySnap(rd.Snapshot) {
			require.NoError(t, node.storage.ApplySnapshot(rd.Snapshot))
		}
		require.NoError(t, node.storage.Append(rd.Entries))
		if !etcdraft.IsEmptyHardState(rd.HardState) {
			require.NoError(t, node.storage.SetHardState(rd.HardState))
		}
		node.rawNode.Advance(rd)
		for _, outbound := range rd.Messages {
			if target := nodes[outbound.GetTo()]; target != nil {
				require.NoError(t, target.rawNode.Step(outbound))
			}
		}
	}
	return progressed
}

func TestMVCCFirstSnapshotAcceptsLegacyVoterBeyondZeroCutover(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	follower := f.node(t, 2, 2, f.after, nil)
	follower.unprotectedLearnerIdentity = true
	f.markLegacySender(follower, 0)
	testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm).add = raftengine.AppliedEntryIdentity{}
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2), Term: proto.Uint64(2)}
	wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation},
	})
	require.NoError(t, err)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
	follower.mvccPeerConf.Store(f.before)
	require.ErrorIs(t, follower.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
}

func TestMVCCCaughtUpVoterAcceptsLegacyPromotedPeerWithoutProof(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	for _, receipt := range []*raftengine.MVCCLearnerPromotionReceipt{nil, &f.receipt} {
		follower := f.node(t, 2, 2, f.after, receipt)
		f.markLegacySender(follower, 0)
		message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
			Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
		wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
			Participation: mvccPeerParticipation{From: f.request.Participation},
		})
		require.NoError(t, err)
		require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
		<-follower.stepCh
		if receipt == nil {
			proof := f.signedProof(t, f.auth[1].promotionStatement(f.receipt, 1), 1)
			wire, err = f.auth[3].signFrame(message, mvccPeerWireContext{
				Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
			})
			require.NoError(t, err)
			require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
		}
	}
}

func TestMVCCPromotedLeaderReachesVoterBeforeLearnerEnrollment(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	old := &raftpb.ConfState{Voters: []uint64{1, 2}}
	follower := f.node(t, 2, 1, old, nil)
	follower.fsm = &noMVCCParticipationFSM{testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm)}
	predecessor := raftengine.NativeConfiguration{Index: 3, Voters: []uint64{1, 2}, Learners: []uint64{3}}
	successor, ok := mvccPromotionSuccessor(predecessor, 3)
	require.True(t, ok)
	successor.Index = 4
	statement := MVCCUnprotectedLearnerPromotion{Group: f.request.Group, Lineage: f.request.Lineage,
		Issuer: f.auth[1].promotionParticipant(1, [32]byte{}), Candidate: f.auth[1].promotionParticipant(3, f.request.Participation),
		LearnerAdd:             raftengine.NewAppliedEntryIdentity(2, 1, int32(raftpb.EntryConfChange), []byte("add learner")),
		PredecessorConfigIndex: 3, PredecessorConfigDigest: raftengine.MVCCPromotionConfigurationDigest(predecessor),
		Promotion:             raftengine.NewAppliedEntryIdentity(4, 1, int32(raftpb.EntryConfChange), []byte("promote learner")),
		SuccessorConfigDigest: raftengine.MVCCPromotionConfigurationDigest(successor)}
	message := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(3), To: proto.Uint64(2), Term: proto.Uint64(2)}
	sign := func(proof []byte) raftpb.Message {
		t.Helper()
		wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
			Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof})
		require.NoError(t, err)
		return wire
	}
	noProof := sign(nil)
	require.ErrorIs(t, follower.admitTransportMessage(t.Context(), noProof), errMVCCPeerParticipation)
	proof := f.signedProof(t, statement, 1)
	wire := sign(proof)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
	queued := <-follower.stepCh
	require.NoError(t, follower.stepAdmittedMessage(&queued))
	require.Equal(t, uint64(2), follower.rawNode.BasicStatus().GetTerm())
}

func TestMVCCPromotionProofRequiresExactEntryAndParticipationAtIngressAndStep(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	follower := f.node(t, 2, 1, f.before, nil)
	require.NoError(t, follower.storage.Append([]*raftpb.Entry{f.entry}))
	message := raftpb.Message{Type: raftpb.MsgPreVote.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(2), LogTerm: proto.Uint64(1), Index: proto.Uint64(2)}
	sign := func(t *testing.T, proof []byte) raftpb.Message {
		t.Helper()
		wire, err := f.auth[3].signFrame(message, mvccPeerWireContext{
			Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof})
		require.NoError(t, err)
		return wire
	}
	statement := f.auth[1].promotionStatement(f.receipt, 1)
	proof := f.signedProof(t, statement, 1)
	for _, tc := range []struct {
		name   string
		change func(*MVCCUnprotectedLearnerPromotion)
	}{
		{"different promotion entry", func(s *MVCCUnprotectedLearnerPromotion) { s.Promotion.Digest[0] ^= 1 }},
		{"different enrollment entry", func(s *MVCCUnprotectedLearnerPromotion) { s.LearnerAdd.Digest[0] ^= 1 }},
		{"different participant", func(s *MVCCUnprotectedLearnerPromotion) { s.Candidate.Participation[0] ^= 1 }},
		{"different predecessor", func(s *MVCCUnprotectedLearnerPromotion) { s.PredecessorConfigDigest[0] ^= 1 }},
		{"different successor", func(s *MVCCUnprotectedLearnerPromotion) { s.SuccessorConfigDigest[0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrong := statement
			tc.change(&wrong)
			wire := sign(t, f.signedProof(t, wrong, 1))
			require.ErrorIs(t, follower.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
			require.ErrorIs(t, follower.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
			require.Empty(t, follower.stepCh)
		})
	}
	wire := sign(t, proof)
	frame, err := follower.peerMVCCAuth.verify(wire)
	require.NoError(t, err)
	frame.Promotion = f.signedProof(t, f.auth[2].promotionStatement(f.receipt, 2), 2)
	wire.Context = encodePromotionTestFrame(t, frame)
	require.ErrorIs(t, follower.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation,
		"substituting another valid issuer's proof invalidates the sender's frame")

	wire = sign(t, proof)
	require.NoError(t, follower.admitTransportMessage(t.Context(), wire))
	queued := <-follower.stepCh
	fsm := testutil.RequireType[*promotionReceiptTestFSM](t, follower.fsm)
	fsm.request.Participation[0] ^= 1
	fsm.request.AddedIndex = 4
	follower.configIndex.Store(4)
	require.ErrorIs(t, follower.stepAdmittedMessage(&queued), errMVCCPeerParticipation)

	applied := f.node(t, 2, 3, f.after, &f.receipt)
	require.NoError(t, applied.admitTransportMessage(t.Context(), sign(t, nil)))
	<-applied.stepCh
	require.NoError(t, applied.admitTransportMessage(t.Context(), sign(t, proof)))
	<-applied.stepCh
	message.Type = raftpb.MsgAppResp.Enum()
	require.NoError(t, applied.admitTransportMessage(t.Context(), sign(t, nil)))
	<-applied.stepCh
	require.NoError(t, applied.admitTransportMessage(t.Context(), sign(t, proof)))
}

func encodePromotionTestFrame(t *testing.T, frame mvccPeerWireContext) []byte {
	t.Helper()
	data, err := json.Marshal(frame)
	require.NoError(t, err)
	return append([]byte(mvccPeerPromotionContextMagic), data...)
}

func TestMVCCPromotionProofUsesCommittedConfigurationApply(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	// Peer 4 was already a learner when the old binary activated MVCC.
	// Its snapshot has no enrollment or physical add identity.
	base := &raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{4}}
	f.before.Learners = append(f.before.Learners, 4)
	f.after.Learners = []uint64{4}
	add := promotionTestConfChange(t, 3, raftpb.ConfChangeAddLearnerNode)
	promote := promotionTestConfChange(t, 4, raftpb.ConfChangeAddNode)
	for _, replay := range []bool{false, true} {
		name := "committed apply"
		if replay {
			name = "received snapshot tail"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			defer func() { require.NoError(t, st.Close()) }()
			fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, f.request.Group),
				kv.WithMVCCActivationAuthorizer(func(context.Context, kv.MVCCActivationCommand) error { return nil }))
			activation := store.MVCCActivation{Group: f.request.Group, Index: 2, Term: 1, ConfigurationIndex: 1,
				EntryDigest: [32]byte{1}, Lineage: f.request.Lineage}
			marker := testutil.RequireType[store.MVCCActivationStore](t, st)
			require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), activation.Index, func(ctx context.Context) error {
				return marker.StageMVCCActivation(ctx, activation)
			}))
			e := f.node(t, 1, activation.Index, base, nil)
			e.fsm, e.dataDir, e.nativeConfigurationIndex = fsm, dir, 1
			e.persistedPeersIndex = 4
			e.peers = map[uint64]Peer{
				1: {NodeID: 1, ID: "a", Address: "a:1"}, 2: {NodeID: 2, ID: "b", Address: "b:1"},
				3: {NodeID: 3, ID: "c", Address: "c:1"},
				4: {NodeID: 4, ID: "d", Address: "d:1"},
			}
			if replay {
				before := mvccPromotionConfig(base, 1)
				learner := mvccPromotionConfig(f.before, 3)
				voter := mvccPromotionConfig(f.after, 4)
				require.NoError(t, e.applyReceivedCandidateConfiguration(fsm, *add, before, learner))
				require.NoError(t, e.applyReceivedCandidateConfiguration(fsm, *promote, learner, voter))
			} else {
				require.NoError(t, e.applyConfChangeCommitted(*add))
				require.NoError(t, e.applyConfChangeCommitted(*promote))
			}
			durable := testutil.RequireType[raftengine.MVCCLearnerPromotionStateMachine](t, fsm)
			_, found, err := durable.MVCCLearnerAddIdentity(t.Context(), 4)
			require.NoError(t, err)
			require.False(t, found, "peer 3's committed add cannot establish peer 4's add identity")
			receipt, ok, err := durable.MVCCLearnerPromotionReceipt(t.Context(), 3)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, uint64(3), receipt.PredecessorIndex)
			require.Equal(t, raftengine.NewAppliedEntryIdentity(add.GetIndex(), 1, int32(add.GetType()), add.GetData()), receipt.Add)
			require.Equal(t, raftengine.NewAppliedEntryIdentity(promote.GetIndex(), 1, int32(promote.GetType()), promote.GetData()), receipt.Promotion)
			require.Equal(t, map[uint64][32]byte{1: {}, 2: {}}, receipt.Voters)
		})
	}
}

func promotionTestConfChange(t *testing.T, index uint64, kind raftpb.ConfChangeType) *raftpb.Entry {
	t.Helper()
	data, err := proto.Marshal(&raftpb.ConfChange{
		Type: kind.Enum(), NodeId: proto.Uint64(3), Context: []byte("peer context"),
	})
	require.NoError(t, err)
	return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(1), Type: raftpb.EntryConfChange.Enum(), Data: data}
}

type blockingGrantViewFSM struct {
	*promotionReceiptTestFSM
	entered, resume chan struct{}
}

func (f *blockingGrantViewFSM) MVCCPeerParticipations(ctx context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	close(f.entered)
	<-f.resume
	return f.promotionReceiptTestFSM.MVCCPeerParticipations(ctx)
}

func TestMVCCPromotionGrantWriterJoinsShutdown(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	receiver := f.node(t, 3, 1, f.before, nil)
	barrier := &blockingGrantViewFSM{testutil.RequireType[*promotionReceiptTestFSM](t, receiver.fsm), make(chan struct{}), make(chan struct{})}
	receiver.fsm = barrier
	receiver.closeCh, receiver.doneCh = make(chan struct{}), make(chan struct{})
	receiver.snapshotStopCh = make(chan struct{})
	resume := sync.OnceFunc(func() { close(barrier.resume) })
	defer resume()
	statement := f.auth[1].promotionStatement(f.receipt, 1)
	grants := [][]byte{f.signedProof(t, statement, 1)}
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(3)}
	retained := make(chan error, 1)
	go func() { retained <- receiver.retainMVCCPromotionGrants(t.Context(), msg, grants) }()
	testutil.Closed(t, barrier.entered, time.Second, "writer admitted")
	go func() {
		<-receiver.closeCh
		receiver.shutdown()
		close(receiver.doneCh)
	}()
	closed := make(chan error, 1)
	go func() { closed <- receiver.Close() }()
	testutil.Closed(t, receiver.snapshotStopCh, time.Second, "shutdown started joining workers")
	select {
	case <-closed:
		t.Fatal("Close returned with an admitted grant writer")
	case <-time.After(25 * time.Millisecond):
	}
	resume()
	require.NoError(t, testutil.Recv(t, retained, time.Second, "grant persisted"))
	require.NoError(t, testutil.Recv(t, closed, time.Second, "writer joined"))
	reopened := f.node(t, 3, 1, f.before, nil)
	reopened.dataDir = receiver.dataDir
	proof, err := reopened.loadMVCCPromotionProof(3)
	require.NoError(t, err)
	require.Equal(t, grants[0], proof.wire)
	statement.Promotion.Index++
	late := [][]byte{f.signedProof(t, statement, 1)}
	require.ErrorIs(t, receiver.retainMVCCPromotionGrants(t.Context(), msg, late), errClosed)
	contents, err := os.ReadFile(reopened.mvccPromotionProofPath(3))
	require.NoError(t, err)
	require.Equal(t, grants[0], contents)
}

func TestMVCCAuthenticatedLearnerAddRequiresActivation(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	pinOfflineSnapshotLearner(t, &f, "3")
	dir := t.TempDir()
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, f.request.Group), testMVCCActivationAuthorizer())
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	cfg.GroupID, cfg.peerMVCCAuth, cfg.Bootstrap = f.request.Group, f.auth[1], true
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	conf, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	_, err = node.AddLearner(t.Context(), "3", "127.0.0.1:7003", conf.Index)
	require.ErrorIs(t, err, errMVCCPromotionCertificate)
	unchanged, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	require.Equal(t, conf, unchanged)
	raw, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{Group: f.request.Group, Lineage: f.request.Lineage, Configuration: conf, Authorization: []byte("test-all-members-and-drained-jobs")})
	require.NoError(t, err)
	result, err := node.Propose(t.Context(), raw)
	require.NoError(t, err)
	testutil.RequireType[store.MVCCActivation](t, result.Response)
	index, err := node.AddLearner(t.Context(), "3", "127.0.0.1:7003", conf.Index)
	require.NoError(t, err)
	requests, err := testutil.RequireType[raftengine.LearnerSnapshotConfigurationAware](t, fsm).PendingLearnerSnapshots(t.Context())
	require.NoError(t, err)
	require.Len(t, requests, 1)
	require.Equal(t, DeriveNodeID("3"), requests[0].Peer)
	require.Equal(t, index, requests[0].AddedIndex)
}
