package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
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
	"google.golang.org/protobuf/proto"
)

type promotionReceiptTestFSM struct {
	StateMachine
	request raftengine.LearnerSnapshotRequest
	add     raftengine.AppliedEntryIdentity
	receipt *raftengine.MVCCLearnerPromotionReceipt
}

func (f *promotionReceiptTestFSM) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return []raftengine.LearnerSnapshotRequest{f.request}, nil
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
	auth          [4]*MVCCPeerAuthentication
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
	for id := uint64(1); id <= 3; id++ {
		pub, key, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{byte(id)}, ed25519.SeedSize)))
		require.NoError(t, err)
		keys[id], private[id] = pub, key
	}
	for id := uint64(1); id <= 3; id++ {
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
	var wire raftpb.Message
	e.dispatchFn = func(_ context.Context, req dispatchRequest) error {
		wire = req.msg
		return nil
	}
	t.Cleanup(func() { e.dispatchFn = nil })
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
	_, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	require.NoError(t, leader.checkMVCCPromotionPredecessor(t.Context(), f.request))
	wire, err = f.auth[2].signFrame(response, mvccPeerWireContext{AppliedIndex: 3})
	require.NoError(t, err)
	_, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
	require.NoError(t, err)
	wire, err = f.auth[2].signFrame(response, mvccPeerWireContext{AppliedIndex: 1})
	require.NoError(t, err)
	_, err = leader.unwrapMVCCPeerMessage(t.Context(), wire)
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
	require.Equal(t, index, requests[0].AddedIndex)
}
