package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

func mvccPromotionConfig(conf *raftpb.ConfState, index uint64) raftengine.NativeConfiguration {
	return raftengine.NativeConfiguration{Index: index, Voters: conf.GetVoters(), VotersOutgoing: conf.GetVotersOutgoing(),
		Learners: conf.GetLearners(), LearnersNext: conf.GetLearnersNext(), AutoLeave: conf.GetAutoLeave()}
}

func (e *Engine) captureMVCCConfigurationPredecessor() *raftengine.NativeConfiguration {
	progress := tracker.ProgressTracker{Config: e.applyNativeTrackerConfig()}
	index := e.nativeConfigurationIndex
	if reader, ok := e.fsm.(raftengine.AppliedConfigurationAware); ok {
		if applied := reader.AppliedConfigurationIndex(); applied != 0 && applied < index {
			index = applied
		}
	}
	before := mvccPromotionConfig(progress.ConfState(), index)
	return &before
}

func mvccPromotionSuccessor(before raftengine.NativeConfiguration, peer uint64) (raftengine.NativeConfiguration, bool) {
	if len(before.VotersOutgoing) != 0 || len(before.LearnersNext) != 0 || before.AutoLeave ||
		!slices.Contains(before.Learners, peer) || slices.Contains(before.Voters, peer) {
		return raftengine.NativeConfiguration{}, false
	}
	after := before
	after.Voters = append(slices.Clone(before.Voters), peer)
	after.Learners = slices.DeleteFunc(slices.Clone(before.Learners), func(id uint64) bool { return id == peer })
	return after, true
}

func mvccPromotionTransition(before *raftengine.NativeConfiguration, after raftengine.NativeConfiguration) *raftengine.MVCCLearnerPromotionTransition {
	if before == nil || before.Index == 0 || after.Index <= before.Index || len(after.Voters) != len(before.Voters)+1 {
		return nil
	}
	for _, peer := range before.Learners {
		expected, ok := mvccPromotionSuccessor(*before, peer)
		if !ok || !slices.Contains(after.Voters, peer) {
			continue
		}
		if want, got := raftengine.MVCCPromotionConfigurationDigest(expected), raftengine.MVCCPromotionConfigurationDigest(after); want == got {
			return &raftengine.MVCCLearnerPromotionTransition{Peer: peer, PredecessorIndex: before.Index,
				PredecessorDigest: raftengine.MVCCPromotionConfigurationDigest(*before), SuccessorDigest: got,
				PredecessorVoters: slices.Clone(before.Voters)}
		}
	}
	return nil
}

func (a *MVCCPeerAuthentication) promotionParticipant(id uint64, participation [32]byte) MVCCPromotionParticipant {
	participant := MVCCPromotionParticipant{ID: id, Participation: participation}
	copy(participant.PublicKey[:], a.peers[id])
	return participant
}

func (a *MVCCPeerAuthentication) promotionStatement(r raftengine.MVCCLearnerPromotionReceipt, issuer uint64) MVCCUnprotectedLearnerPromotion {
	return MVCCUnprotectedLearnerPromotion{Group: a.group, Lineage: a.lineage,
		Issuer: a.promotionParticipant(issuer, r.Voters[issuer]), Candidate: a.promotionParticipant(r.Peer, r.Participation),
		LearnerAdd: r.Add, Promotion: r.Promotion, PredecessorConfigIndex: r.PredecessorIndex,
		PredecessorConfigDigest: r.PredecessorDigest, SuccessorConfigDigest: r.SuccessorDigest}
}

func (e *Engine) verifyMVCCPromotion(ctx context.Context, view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest, proof []byte) error {
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	receipt, found, err := fsm.MVCCLearnerPromotionReceipt(ctx, request.Peer)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(proof) == 0 {
		return e.verifyProoflessMVCCVoter(ctx, fsm, view, request, found)
	}
	return e.verifyMVCCPromotionCertificate(ctx, fsm, view, request, receipt, found, proof)
}

func (e *Engine) verifyMVCCPromotionCertificate(ctx context.Context, fsm raftengine.MVCCLearnerPromotionStateMachine,
	view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest,
	receipt raftengine.MVCCLearnerPromotionReceipt, found bool, proof []byte,
) error {
	if mvccPeerCanVote(view.conf, request.Peer) {
		// The applied voter role authorizes the enrolled sender. Old and new
		// replicas may retain different add identities in their receipts.
		return nil
	}
	statement, err := ParseMVCCUnprotectedLearnerPromotionCertificate(proof)
	if err != nil {
		return err
	}
	if found {
		if !matchesMVCCPromotionRequest(receipt, request) {
			return errors.WithStack(errMVCCPromotionCertificate)
		}
		if statement.Promotion.Index <= receipt.Promotion.Index {
			return errors.WithStack(errMVCCPromotionCertificate)
		}
	}
	return e.verifyLaggingMVCCPromotion(ctx, fsm, view, request, statement, proof)
}

func (e *Engine) verifyProoflessMVCCVoter(ctx context.Context, fsm raftengine.MVCCLearnerPromotionStateMachine,
	view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest, hasReceipt bool,
) error {
	// The receiver's own applied configuration is sufficient authority once
	// the peer is already a voter here, including after replay of old logs.
	if mvccPeerCanVote(view.conf, request.Peer) {
		return nil
	}
	return e.verifyLegacyMVCCPeer(ctx, fsm, request, hasReceipt)
}

func (e *Engine) verifyLegacyMVCCPeer(ctx context.Context, fsm raftengine.MVCCLearnerPromotionStateMachine,
	request raftengine.LearnerSnapshotRequest, hasReceipt bool,
) error {
	if hasReceipt || !e.legacyMVCCSenderOrInstalledVoter(request) ||
		!mvccPeerCanVote(e.mvccPeerConf.Load(), request.Peer) {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	// Pre-receipt snapshots retain enrollment but neither the add identity
	// nor the promotion receipt. Their members use the signed-peer protocol.
	_, hasAdd, err := fsm.MVCCLearnerAddIdentity(ctx, request.Peer)
	if err == nil && !hasAdd {
		return nil
	}
	return errors.Join(errMVCCPromotionCertificate, err)
}

// A freshly provisioned learner records cutover zero before its first
// snapshot. Once the authenticated snapshot is installed, its voter roster
// can contain pre-receipt members with an enrollment index beyond zero.
func (e *Engine) legacyMVCCSenderOrInstalledVoter(request raftengine.LearnerSnapshotRequest) bool {
	return e.legacyMVCCSender(request) || (e.unprotectedLearnerIdentity &&
		e.awaitingMVCCLearner.Load() == nil && request.AddedIndex <= e.appliedIndex.Load())
}

// A replica can be behind the learner's add entry altogether. Its pinned
// predecessor voter attests to the committed transition so the new leader can
// send the missing log or a snapshot without first appearing in its roster.
func (e *Engine) verifyUnknownPromotedSender(view *mvccPeerParticipationView, sender uint64,
	participation [32]byte, wire []byte,
) error {
	if e.UsesProtectedMembership() || len(wire) == 0 || view.conf == nil ||
		nativeConfigurationContains(mvccPromotionConfig(view.conf, view.predecessor), sender) {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	proof, err := e.peerMVCCAuth.parsePinnedPromotion(wire)
	if err != nil {
		return err
	}
	statement := proof.statement
	if !e.validUnknownPromotedSender(view, statement, sender, participation) {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	return e.checkMVCCPromotionLog(statement)
}

func (e *Engine) validUnknownPromotedSender(view *mvccPeerParticipationView, statement MVCCUnprotectedLearnerPromotion,
	sender uint64, participation [32]byte,
) bool {
	return statement.Candidate.ID == sender && statement.Candidate.Participation == participation &&
		statement.LearnerAdd.Index > e.appliedIndex.Load() && statement.PredecessorConfigIndex > view.predecessor &&
		slices.Contains(view.conf.GetVoters(), statement.Issuer.ID) &&
		statement.Issuer.Participation == view.members[statement.Issuer.ID].Participation
}

func (e *Engine) verifyLaggingMVCCPromotion(ctx context.Context, fsm raftengine.MVCCLearnerPromotionStateMachine,
	view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest, statement MVCCUnprotectedLearnerPromotion, proof []byte,
) error {
	// A voter can have the promotion in its log while still applying the
	// predecessor. Take the commit assertion only from one of those voters.
	before := mvccPromotionConfig(view.conf, view.predecessor)
	after, ok := mvccPromotionSuccessor(before, request.Peer)
	if !ok || statement.Promotion.Index <= e.appliedIndex.Load() {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	add, found, err := fsm.MVCCLearnerAddIdentity(ctx, request.Peer)
	if err != nil {
		return errors.Join(errMVCCPromotionCertificate, err)
	}
	if e.useLegacyMVCCPromotionProof(request, statement, add, found) {
		return e.verifyLegacyMVCCPromotion(view, request, statement, proof)
	}
	if !found || add.Index != request.AddedIndex {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	issuer := statement.Issuer.ID
	// The local configuration may precede other membership changes that the
	// issuer applied before promoting this learner. In that case its signed
	// transition is the commit assertion; the old configuration can establish
	// the issuer's voter identity, but cannot reproduce the newer digest.
	predecessorIndex := before.Index
	predecessorDigest := raftengine.MVCCPromotionConfigurationDigest(before)
	successorDigest := raftengine.MVCCPromotionConfigurationDigest(after)
	if statement.PredecessorConfigIndex > before.Index {
		predecessorIndex = statement.PredecessorConfigIndex
		predecessorDigest = statement.PredecessorConfigDigest
		successorDigest = statement.SuccessorConfigDigest
	}
	expected := MVCCUnprotectedLearnerPromotion{Group: e.peerMVCCAuth.group, Lineage: e.peerMVCCAuth.lineage,
		Issuer:     e.peerMVCCAuth.promotionParticipant(issuer, view.members[issuer].Participation),
		Candidate:  e.peerMVCCAuth.promotionParticipant(request.Peer, request.Participation),
		LearnerAdd: add, Promotion: statement.Promotion, PredecessorConfigIndex: predecessorIndex,
		PredecessorConfigDigest: predecessorDigest, SuccessorConfigDigest: successorDigest}
	if err := VerifyMVCCUnprotectedLearnerPromotionCertificate(proof, MVCCUnprotectedLearnerPromotionTrust{
		Expected: expected, IssuerWasVoter: slices.Contains(before.Voters, issuer),
	}); err != nil {
		return err
	}
	return e.checkMVCCPromotionLog(statement)
}

func (e *Engine) useLegacyMVCCPromotionProof(request raftengine.LearnerSnapshotRequest,
	statement MVCCUnprotectedLearnerPromotion, add raftengine.AppliedEntryIdentity, found bool,
) bool {
	if !found {
		return e.legacyMVCCSender(request)
	}
	return add.Index == request.AddedIndex &&
		statement.LearnerAdd == (raftengine.AppliedEntryIdentity{Index: request.AddedIndex})
}

func (e *Engine) verifyLegacyMVCCPromotion(view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest,
	statement MVCCUnprotectedLearnerPromotion, proof []byte,
) error {
	// A pre-receipt snapshot cannot reconstruct the old add entry's digest.
	// Authenticate the newer voter's assertion with a pinned predecessor voter.
	if _, err := e.peerMVCCAuth.parsePinnedPromotion(proof); err != nil {
		return err
	}
	issuer := statement.Issuer.ID
	if statement.Candidate != e.peerMVCCAuth.promotionParticipant(request.Peer, request.Participation) ||
		statement.LearnerAdd.Index != request.AddedIndex || statement.PredecessorConfigIndex < view.predecessor ||
		!slices.Contains(view.conf.GetVoters(), issuer) ||
		statement.Issuer.Participation != view.members[issuer].Participation {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	return e.checkMVCCPromotionLog(statement)
}

func matchesMVCCPromotionRequest(receipt raftengine.MVCCLearnerPromotionReceipt, request raftengine.LearnerSnapshotRequest) bool {
	return receipt.Peer == request.Peer && receipt.Participation == request.Participation && receipt.Add.Index == request.AddedIndex
}

func (e *Engine) checkMVCCPromotionLog(statement MVCCUnprotectedLearnerPromotion) error {
	if e.storage == nil {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	index := statement.Promotion.Index
	last, err := e.storage.LastIndex()
	if err != nil {
		return errors.WithStack(err)
	}
	if index > last {
		// The predecessor voter's signature covers entries not replicated here yet.
		return nil
	}
	entries, err := e.storage.Entries(index, index+1, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	entry := entries[0]
	if entry.GetTerm() != statement.Promotion.Term {
		// An older, uncommitted suffix may still be overwritten by the leader.
		hardState, _, err := e.storage.InitialState()
		if err != nil || index <= hardState.GetCommit() {
			return errors.Join(errMVCCPromotionCertificate, err)
		}
		return nil
	}
	identity := raftengine.NewAppliedEntryIdentity(index, entry.GetTerm(), int32(entry.GetType()), entry.GetData())
	if identity != statement.Promotion || !isMVCCPromotionEntry(entry, statement.Candidate.ID) {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	return nil
}

func isMVCCPromotionEntry(entry *raftpb.Entry, peer uint64) bool {
	change, err := baselineConfChange(entry)
	return err == nil && isSimpleMVCCPromotion(change) && change.GetChanges()[0].GetNodeId() == peer
}

func isSimpleMVCCPromotion(change *raftpb.ConfChangeV2) bool {
	return change.GetTransition() == raftpb.ConfChangeTransitionAuto &&
		len(change.GetChanges()) == 1 && change.GetChanges()[0].GetType() == raftpb.ConfChangeAddNode
}

// An authenticated learner needs an enrollment from its committed add entry.
func (e *Engine) checkMVCCLearnerAddActivation() error {
	if e.peerMVCCAuth == nil || e.UsesProtectedMembership() {
		return nil
	}
	reader, ok := e.fsm.(interface {
		MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error)
	})
	if !ok {
		return errors.Wrap(errMVCCPromotionCertificate, "learner enrollment requires an activation reader")
	}
	activation, active, err := reader.MVCCSnapshotActivation()
	if err != nil {
		return errors.WithStack(err)
	}
	if !active || activation.Group != e.peerMVCCAuth.group || activation.Lineage != e.peerMVCCAuth.lineage {
		return errors.Wrap(errMVCCPromotionCertificate, "learner enrollment requires matching committed MVCC activation")
	}
	return nil
}

func (e *Engine) checkMVCCPromotionEnrollment(peer uint64) error {
	if e.peerMVCCAuth == nil || e.UsesProtectedMembership() {
		return nil
	}
	ctx := context.Background()
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return err
	}
	request, enrolled := view.members[peer]
	if !enrolled && (slices.Contains(view.conf.GetLearners(), peer) || slices.Contains(view.conf.GetLearnersNext(), peer)) {
		return errors.Wrap(errMVCCPromotionCertificate, "learner enrollment is missing")
	}
	if !enrolled || mvccPeerCanVote(view.conf, peer) {
		return nil
	}
	if err := e.checkLearnerSnapshotComplete(peer); err != nil {
		return err
	}
	return e.checkMVCCPromotionPredecessor(ctx, request)
}

func (e *Engine) checkMVCCPromotionPredecessor(ctx context.Context, request raftengine.LearnerSnapshotRequest) error {
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	before := e.captureMVCCConfigurationPredecessor()
	peer := request.Peer
	if !e.validMVCCPromotionPredecessor(before, request) {
		return errors.Wrap(errMVCCPromotionCertificate, "unsupported promotion predecessor")
	}
	if err := e.checkMVCCPromotionVoterApply(ctx, before); err != nil {
		return err
	}
	add, found, err := fsm.MVCCLearnerAddIdentity(ctx, peer)
	if err != nil || (found && (add.Index != request.AddedIndex || !validMVCCPromotionEntry(add))) ||
		(!found && !e.legacyMVCCSender(request)) {
		return errors.Wrap(errors.Join(errMVCCPromotionCertificate, err), "missing exact learner-add entry")
	}
	return nil
}

// A promoted leader needs every predecessor voter to know the learner's
// address before it can use that voter for catch-up. A signed response from
// after the configuration was applied is the durable readiness evidence.
func (e *Engine) checkMVCCPromotionVoterApply(ctx context.Context, before *raftengine.NativeConfiguration) error {
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return err
	}
	for _, voter := range before.Voters {
		if voter == e.nodeID {
			continue
		}
		report := e.mvccPeerApplied[voter]
		if report.index < before.Index || report.participation != view.members[voter].Participation {
			return errors.Wrapf(errMVCCPromotionCertificate, "predecessor voter %d has not confirmed applied configuration %d", voter, before.Index)
		}
	}
	return nil
}

func (e *Engine) validMVCCPromotionPredecessor(before *raftengine.NativeConfiguration, request raftengine.LearnerSnapshotRequest) bool {
	if before == nil {
		return false
	}
	_, valid := mvccPromotionSuccessor(*before, request.Peer)
	return valid && before.Index >= request.AddedIndex && slices.Contains(before.Voters, e.nodeID) &&
		len(e.peerMVCCAuth.peers[request.Peer]) == ed25519.PublicKeySize
}

type mvccStoredPromotionProof struct {
	statement MVCCUnprotectedLearnerPromotion
	wire      []byte
}

func (a *MVCCPeerAuthentication) parsePinnedPromotion(wire []byte) (mvccStoredPromotionProof, error) {
	statement, err := ParseMVCCUnprotectedLearnerPromotionCertificate(wire)
	if err != nil {
		return mvccStoredPromotionProof{}, err
	}
	if statement.Group != a.group || statement.Lineage != a.lineage ||
		statement.Issuer != a.promotionParticipant(statement.Issuer.ID, statement.Issuer.Participation) ||
		statement.Candidate != a.promotionParticipant(statement.Candidate.ID, statement.Candidate.Participation) ||
		!ed25519.Verify(a.peers[statement.Issuer.ID], wire[:mvccPromotionCertificateSignedSize], wire[mvccPromotionCertificateSignedSize:]) {
		return mvccStoredPromotionProof{}, errors.WithStack(errMVCCPromotionCertificate)
	}
	return mvccStoredPromotionProof{statement: statement, wire: wire}, nil
}

func (e *Engine) mvccPromotionProofPath(peer uint64) string {
	return filepath.Join(e.dataDir, fmt.Sprintf("mvcc-learner-promotion-%d", peer))
}

func (e *Engine) rememberMVCCPromotionProof(peer uint64, proof mvccStoredPromotionProof) {
	e.mvccPromotionProofs.Store(peer, proof)
}

func mvccPromotionProofValue(value any) (mvccStoredPromotionProof, error) {
	proof, ok := value.(mvccStoredPromotionProof)
	if !ok {
		return mvccStoredPromotionProof{}, errors.WithStack(errMVCCPromotionCertificate)
	}
	return proof, nil
}

func (e *Engine) loadMVCCPromotionProof(peer uint64) (mvccStoredPromotionProof, error) {
	if value, found := e.mvccPromotionProofs.Load(peer); found {
		return mvccPromotionProofValue(value)
	}
	root, err := os.OpenRoot(e.dataDir)
	if err != nil {
		return mvccStoredPromotionProof{}, errors.WithStack(err)
	}
	defer root.Close()
	file, err := root.Open(fmt.Sprintf("mvcc-learner-promotion-%d", peer))
	if errors.Is(err, os.ErrNotExist) {
		value, _ := e.mvccPromotionProofs.LoadOrStore(peer, mvccStoredPromotionProof{})
		return mvccPromotionProofValue(value)
	}
	if err != nil {
		return mvccStoredPromotionProof{}, errors.WithStack(err)
	}
	wire, err := io.ReadAll(io.LimitReader(file, int64(mvccPromotionCertificateSignedSize+ed25519.SignatureSize+1)))
	if err := errors.Join(err, file.Close()); err != nil {
		return mvccStoredPromotionProof{}, errors.WithStack(err)
	}
	proof, _ := e.peerMVCCAuth.parsePinnedPromotion(wire)
	if proof.statement.Candidate.ID != peer {
		proof = mvccStoredPromotionProof{}
	}
	value, _ := e.mvccPromotionProofs.LoadOrStore(peer, proof)
	return mvccPromotionProofValue(value)
}

// Proofs are fsynced before the commit-bearing message can reach RawNode.
// A received proof is only a hint until the local applied receipt corroborates
// it. The file lives beside the WAL and survives snapshot generation changes.
func (e *Engine) retainMVCCPromotionGrants(ctx context.Context, msg raftpb.Message, grants [][]byte) error {
	if e.UsesProtectedMembership() {
		return nil
	}
	e.mvccPromotionProofMu.Lock()
	defer e.mvccPromotionProofMu.Unlock()
	if e.isClosing() {
		return errors.WithStack(errClosed)
	}
	return e.retainMVCCPromotionGrantsLocked(ctx, msg, grants)
}

func (e *Engine) retainMVCCPromotionGrantsLocked(ctx context.Context, msg raftpb.Message, grants [][]byte) error {
	if !carriesMVCCPromotionGrants(msg.GetType()) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	view, err := e.mvccPromotionGrantsView(ctx)
	if err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	for _, wire := range grants {
		proof, err := e.peerMVCCAuth.parsePinnedPromotion(wire)
		if err != nil {
			continue
		}
		request := raftengine.LearnerSnapshotRequest{Peer: proof.statement.Candidate.ID}
		if view != nil {
			request = view.members[proof.statement.Candidate.ID]
			request.Peer = proof.statement.Candidate.ID
		}
		if msg.GetType() != raftpb.MsgSnap && !matchesMVCCGrantParticipation(request, proof.statement) {
			continue
		}
		if err := e.retainMVCCPromotionGrant(ctx, view, request, proof); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) mvccPromotionGrantsView(ctx context.Context) (*mvccPeerParticipationView, error) {
	if e.awaitingMVCCLearner.Load() != nil {
		return nil, nil
	}
	return e.mvccParticipationView(ctx)
}

func matchesMVCCGrantParticipation(request raftengine.LearnerSnapshotRequest, statement MVCCUnprotectedLearnerPromotion) bool {
	return request.Participation == statement.Candidate.Participation && request.AddedIndex == statement.LearnerAdd.Index
}

func (e *Engine) retainMVCCPromotionGrant(ctx context.Context, view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest,
	proof mvccStoredPromotionProof,
) error {
	current, err := e.loadMVCCPromotionProof(request.Peer)
	if err != nil {
		return err
	}
	retain, err := e.shouldRetainMVCCPromotionGrant(ctx, view, request, current, proof)
	if err != nil {
		return err
	}
	if !retain {
		return nil
	}
	return e.persistMVCCPromotionProof(proof)
}

func (e *Engine) persistMVCCPromotionProof(proof mvccStoredPromotionProof) error {
	peer := proof.statement.Candidate.ID
	if err := writeAndSyncFile(e.mvccPromotionProofPath(peer), proof.wire); err != nil {
		return err
	}
	e.rememberMVCCPromotionProof(peer, proof)
	return nil
}

func (e *Engine) shouldRetainMVCCPromotionGrant(ctx context.Context, view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest,
	current, incoming mvccStoredPromotionProof,
) (bool, error) {
	if len(current.wire) == 0 {
		return true, nil
	}
	if bytes.Equal(current.wire, incoming.wire) {
		return false, nil
	}
	// A late heartbeat can still carry the previous promotion's grant.
	// Never replace a newer durable hint with an older promotion.
	if incoming.statement.Promotion.Index < current.statement.Promotion.Index {
		return false, nil
	}
	if view == nil {
		return newerMVCCPromotionGrant(current, incoming), nil
	}
	return e.shouldRetainMVCCPromotionWithView(ctx, view, request, current, incoming)
}

func newerMVCCPromotionGrant(current, incoming mvccStoredPromotionProof) bool {
	return current.statement.Candidate != incoming.statement.Candidate ||
		incoming.statement.Promotion.Index > current.statement.Promotion.Index
}

func (e *Engine) shouldRetainMVCCPromotionWithView(ctx context.Context, view *mvccPeerParticipationView,
	request raftengine.LearnerSnapshotRequest, current, incoming mvccStoredPromotionProof,
) (bool, error) {
	if e.futureMVCCLearnerGrant(view, request, current, incoming) {
		return true, nil
	}
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		return false, errors.WithStack(errMVCCPromotionCertificate)
	}
	receipt, found, err := fsm.MVCCLearnerPromotionReceipt(ctx, request.Peer)
	if err != nil {
		return false, errors.WithStack(err)
	}
	if found && receipt.Promotion.Index <= e.appliedIndex.Load() && matchesMVCCPromotionRequest(receipt, request) {
		if e.proofMatchesMVCCPromotionReceipt(receipt, request, current) {
			return false, nil
		}
		return e.proofMatchesMVCCPromotionReceipt(receipt, request, incoming), nil
	}
	// Until the receipt is applied, a pinned issuer's newer grant is a hint.
	return newerMVCCPromotionGrant(current, incoming), nil
}

func (e *Engine) futureMVCCLearnerGrant(view *mvccPeerParticipationView, request raftengine.LearnerSnapshotRequest,
	current, incoming mvccStoredPromotionProof,
) bool {
	if view.conf == nil || !slices.Contains(view.conf.GetLearners(), request.Peer) ||
		incoming.statement.Promotion.Index <= current.statement.Promotion.Index ||
		!matchesMVCCGrantParticipation(request, incoming.statement) {
		return false
	}
	issuer := incoming.statement.Issuer.ID
	return slices.Contains(view.conf.GetVoters(), issuer) &&
		incoming.statement.Issuer.Participation == view.members[issuer].Participation
}

func carriesMVCCPromotionGrants(kind raftpb.MessageType) bool {
	return kind == raftpb.MsgApp || kind == raftpb.MsgHeartbeat || kind == raftpb.MsgSnap
}

func (e *Engine) committedMVCCPromotionProof(ctx context.Context, fsm raftengine.MVCCLearnerPromotionStateMachine,
	request raftengine.LearnerSnapshotRequest,
) ([]byte, error) {
	receipt, found, err := fsm.MVCCLearnerPromotionReceipt(ctx, request.Peer)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !found {
		return e.committedLegacyMVCCPromotionProof(request)
	}
	if receipt.Promotion.Index > e.appliedIndex.Load() || !matchesMVCCPromotionRequest(receipt, request) {
		return nil, nil
	}
	proof, err := e.loadMVCCPromotionProof(request.Peer)
	if err != nil {
		return nil, err
	}
	if e.proofMatchesMVCCPromotionReceipt(receipt, request, proof) {
		return proof.wire, nil
	}
	return e.issueMVCCPromotionProof(receipt)
}

func (e *Engine) proofMatchesMVCCPromotionReceipt(receipt raftengine.MVCCLearnerPromotionReceipt,
	request raftengine.LearnerSnapshotRequest, proof mvccStoredPromotionProof,
) bool {
	issuer := proof.statement.Issuer.ID
	if len(proof.wire) == 0 || !matchesMVCCPromotionRequest(receipt, request) ||
		!compatibleMVCCPromotionAdd(receipt.Add, proof.statement.LearnerAdd) ||
		(!validMVCCPromotionEntry(receipt.Add) && !e.legacyMVCCSender(request)) {
		return false
	}
	if _, voter := receipt.Voters[issuer]; !voter {
		return false
	}
	expected := e.peerMVCCAuth.promotionStatement(receipt, issuer)
	expected.LearnerAdd = proof.statement.LearnerAdd
	return expected == proof.statement
}

func compatibleMVCCPromotionAdd(local, signed raftengine.AppliedEntryIdentity) bool {
	if local == signed {
		return true
	}
	if local.Index != signed.Index || local.Index == 0 {
		return false
	}
	legacy := raftengine.AppliedEntryIdentity{Index: local.Index}
	return (local == legacy && validMVCCPromotionEntry(signed)) ||
		(signed == legacy && validMVCCPromotionEntry(local))
}

// A pre-receipt promotion can be restored from a compacted snapshot. The
// applied voter role and a durable grant from a pinned predecessor voter are
// sufficient to send to replicas that still list this member as a learner.
func (e *Engine) committedLegacyMVCCPromotionProof(request raftengine.LearnerSnapshotRequest) ([]byte, error) {
	if !mvccPeerCanVote(e.mvccPeerConf.Load(), request.Peer) {
		return nil, nil
	}
	proof, err := e.loadMVCCPromotionProof(request.Peer)
	if err != nil || len(proof.wire) == 0 {
		return nil, err
	}
	statement := proof.statement
	if statement.Candidate != e.peerMVCCAuth.promotionParticipant(request.Peer, request.Participation) ||
		statement.LearnerAdd.Index != request.AddedIndex || statement.Promotion.Index > e.appliedIndex.Load() {
		return nil, nil
	}
	return proof.wire, nil
}

func (e *Engine) issueMVCCPromotionProof(receipt raftengine.MVCCLearnerPromotionReceipt) ([]byte, error) {
	issuer := e.peerMVCCAuth.member
	if _, voter := receipt.Voters[issuer]; !voter {
		return nil, nil
	}
	if !validMVCCPromotionEntry(receipt.Add) && !e.legacyMVCCSender(raftengine.LearnerSnapshotRequest{
		Group: e.peerMVCCAuth.group, Lineage: e.peerMVCCAuth.lineage, Peer: receipt.Peer,
		AddedIndex: receipt.Add.Index, Participation: receipt.Participation,
	}) {
		return nil, errors.WithStack(errMVCCPromotionCertificate)
	}
	statement := e.peerMVCCAuth.promotionStatement(receipt, issuer)
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, e.peerMVCCAuth.key)
	if err != nil {
		return nil, err
	}
	// The issuer can reproduce this signature from its applied receipt after
	// restart. Only a candidate must persist a grant received from a voter.
	return wire, nil
}

func (e *Engine) captureMVCCPromotions(req *dispatchRequest) error {
	if e.UsesProtectedMembership() || e.awaitingMVCCLearner.Load() != nil {
		return nil
	}
	own := req.participation.From != [32]byte{}
	if !e.shouldCaptureMVCCPromotion(req.msg, own) {
		return nil
	}
	ctx := context.Background()
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return err
	}
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		if own {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		return nil
	}
	if own {
		if err := e.captureOwnMVCCPromotionProof(ctx, req, fsm, view); err != nil {
			return err
		}
	}
	return e.captureMVCCPromotionGrants(ctx, req, fsm, view)
}

func (e *Engine) shouldCaptureMVCCPromotion(msg raftpb.Message, enrolled bool) bool {
	return !isFollowerResponse(msg.GetType()) || (enrolled && mvccPeerCanVote(e.mvccPeerConf.Load(), msg.GetFrom()))
}

func (e *Engine) captureOwnMVCCPromotionProof(ctx context.Context, req *dispatchRequest, fsm raftengine.MVCCLearnerPromotionStateMachine,
	view *mvccPeerParticipationView,
) error {
	from := req.msg.GetFrom()
	proof, err := e.committedMVCCPromotionProof(ctx, fsm, view.members[from])
	if err != nil {
		return err
	}
	if len(proof) != 0 && mvccPeerCanVote(view.conf, from) {
		req.promotionProof = proof
		return nil
	}
	if len(proof) == 0 && mvccPeerCanVote(view.conf, from) {
		// A peer that replayed its promotion before receiving a grant can
		// still reach voters that have applied the same configuration. A
		// receiver that still lists it as a learner requires the grant.
		return nil
	}
	if isFollowerResponse(req.msg.GetType()) {
		return nil
	}
	return errors.WithStack(errMVCCPeerParticipation)
}

func (e *Engine) captureMVCCPromotionGrants(ctx context.Context, req *dispatchRequest, fsm raftengine.MVCCLearnerPromotionStateMachine,
	view *mvccPeerParticipationView,
) error {
	msg := req.msg
	if !carriesMVCCPromotionGrants(msg.GetType()) {
		return nil
	}
	if err := e.fenceMVCCPromotionDispatch(req, view); err != nil {
		return err
	}
	request, enrolled := view.members[msg.GetTo()]
	if !enrolled {
		return nil
	}
	proof, err := e.committedMVCCPromotionProof(ctx, fsm, request)
	if err != nil {
		return err
	}
	if len(proof) != 0 {
		req.promotionGrants = append(req.promotionGrants, proof)
	}
	return nil
}

func (e *Engine) fenceMVCCPromotionDispatch(req *dispatchRequest, view *mvccPeerParticipationView) error {
	msg := req.msg
	applied := e.appliedIndex.Load()
	if req.participation.To == [32]byte{} {
		return nil
	}
	if msg.GetType() == raftpb.MsgSnap {
		if msg.GetSnapshot().GetMetadata().GetIndex() > applied {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		return nil
	}
	// An append can carry entries ahead of our apply worker. Advertise only
	// the applied commit to enrolled learners until we can attach their grant.
	if !mvccPeerCanVote(view.conf, msg.GetTo()) && msg.GetCommit() > applied {
		req.msg.Commit = proto.Uint64(applied)
	}
	return nil
}
