package etcd

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"maps"
	"reflect"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// ProtectedLearnerCandidate authorizes the controller and resolves the
// candidate from independently configured pins for this group.
type ProtectedLearnerCandidate func(context.Context, string, string, uint64) (raftbootstrap.Member, error)

type protectedLearnerAdmin struct {
	intent    raftbootstrap.ProtectedLearnerIntent
	operation raftbootstrap.OperationID
	digest    [32]byte
}

func (e *Engine) UsesProtectedMembership() bool {
	return e != nil && e.recoveredIdentity != nil && !e.unprotectedLearnerIdentity
}

func hasUnprotectedLearnerWALIdentity(j *mvccWALJournal) bool {
	return j != nil && j.current.Enrollment.Peer != 0 && j.current.Protected == (WALIdentity{})
}

func (e *Engine) addProtectedLearner(ctx context.Context, id, address string, prevIndex uint64) (uint64, error) {
	if e.protectedLearnerCandidate == nil {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	member, err := e.protectedLearnerCandidate(ctx, id, address, prevIndex)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if member.ID != DeriveNodeID(id) || member.Address != address {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	intent := raftbootstrap.ProtectedLearnerIntent{PeerID: id, Candidate: member}
	op, err := intent.Operation(e.recoveredIdentity.Identity)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	for range 3 { // Reserve, ConfChange, read the reconciled durable result.
		result, err := e.submitAdminEx(ctx, adminRequest{action: adminActionAddLearner, prevIndex: prevIndex,
			protectedLearner: &protectedLearnerAdmin{intent: intent, operation: op}})
		if err != nil {
			return 0, err
		}
		if result.index != 0 {
			return result.index, nil
		}
	}
	return 0, errors.WithStack(raftengine.ErrLeadershipLost)
}

func (e *Engine) handleProtectedLearner(req adminRequest) error {
	fsm, ok := e.fsm.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || !e.protectedLearnerMembershipReady() {
		return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	policy, err := fsm.ProtectedLearnerPolicy(req.ctx, e.applied)
	if err != nil {
		return errors.WithStack(err)
	}
	index, err := protectedLearnerResult(req, fsm, policy)
	if err != nil {
		return err
	}
	if index != 0 {
		req.done <- adminResult{index: index}
		return nil
	}
	if err := e.checkProtectedLearnerCandidate(req, fsm, policy); err != nil {
		return err
	}
	slot, err := e.protectedLearnerProposalSlot()
	if err != nil {
		return err
	}
	return e.proposeProtectedLearner(req, policy, slot)
}

func (e *Engine) protectedLearnerMembershipReady() bool {
	return e.storagePipeline == nil && !e.admissionDirty && e.admissionPublished && hasMVCCWALJournal(e.persist)
}

func (e *Engine) checkProtectedLearnerCandidate(req adminRequest, fsm raftengine.ProtectedLearnerMembershipFSM, policy raftbootstrap.PolicyRecord) error {
	candidate := req.protectedLearner.intent.Candidate.ID
	if e.peerMVCCAuth == nil || e.peerMVCCAuth.lineage != policy.Identity.Cluster ||
		len(e.peerMVCCAuth.peers[candidate]) != ed25519.PublicKeySize {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	if req.prevIndex != 0 && req.prevIndex != policy.Configuration.Index {
		return errors.WithStack(errConfigIndexMismatch)
	}
	if err := e.ttlInlineMembershipAdmission(req, raftpb.ConfChangeAddLearnerNode, candidate); err != nil {
		return err
	}
	return errors.WithStack(fsm.CheckProtectedLearnerCandidate(req.ctx, policy, candidate))
}

func protectedLearnerResult(req adminRequest, fsm raftengine.ProtectedLearnerMembershipFSM, policy raftbootstrap.PolicyRecord) (uint64, error) {
	op := req.protectedLearner.operation
	if !slices.ContainsFunc(policy.TerminalOperations, func(t raftbootstrap.TerminalMembershipOperation) bool {
		return t.ID.OperationID == op && t.Outcome == raftbootstrap.MembershipCompleted
	}) {
		return 0, nil
	}
	intent := req.protectedLearner.intent
	r, found, err := fsm.ReadProtectedLearnerAddForMember(req.ctx, intent.Candidate.ID)
	if err != nil || !found || r.Change.ID.OperationID != op || r.Change.Candidate != intent.Candidate ||
		r.Change.PeerID != intent.PeerID || (req.prevIndex != 0 && req.prevIndex != r.Before.Index) {
		return 0, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return r.Entry.Index, nil
}

// The current-term committed prefix must cover every inherited entry before
// retry can propose. This also prevents etcd/raft silently replacing a
// ConfChange with a no-op while an inherited configuration is pending.
func (e *Engine) protectedLearnerProposalSlot() (uint64, error) {
	if err := e.reconcilePendingConfChangeFence(); err != nil {
		return 0, err
	}
	last, err := e.storage.LastIndex()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	basic := e.rawNode.BasicStatus()
	if e.hasPendingConfChange() || last != e.applied || basic.GetCommit() != last {
		return 0, errors.WithStack(raftengine.ErrMembershipChangePending)
	}
	term, err := e.storage.Term(last)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if term != basic.GetTerm() || basic.RaftState != etcdraft.StateLeader || basic.LeadTransferee != 0 {
		return 0, errors.WithStack(raftengine.ErrNotLeader)
	}
	return last + 1, nil
}

func (e *Engine) proposeProtectedLearner(req adminRequest, policy raftbootstrap.PolicyRecord, slot uint64) error {
	if policy.Reservation == nil {
		if e.raftCutoverIndex() < slot {
			return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
		}
		witness, err := policy.Witness()
		if err != nil {
			return errors.WithStack(err)
		}
		intent := req.protectedLearner.intent
		payload, err := raftbootstrap.EncodeProtectedLearnerReserve(witness, req.protectedLearner.operation, intent)
		if err != nil {
			return errors.WithStack(err)
		}
		if _, err := raftbootstrap.ReserveProtectedLearner(policy, raftbootstrap.GuardedCommand{
			Witness: witness, OperationID: req.protectedLearner.operation,
		}, slot, intent); err != nil {
			return errors.WithStack(err)
		}
		return e.submitProtectedLearnerProposal(req, policy, payload, func() error {
			return errors.WithStack(e.rawNode.Propose(encodeProposalEnvelope(req.id, payload)))
		})
	}
	if policy.Reservation.ID.OperationID != req.protectedLearner.operation {
		return errors.WithStack(raftengine.ErrMembershipChangePending)
	}
	change, err := req.protectedLearner.intent.ChangeContext(*policy.Reservation)
	if err != nil {
		return errors.WithStack(err)
	}
	payload, err := raftbootstrap.EncodeMembershipChangeContext(change)
	if err != nil {
		return errors.WithStack(err)
	}
	cc := &raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: uint64Ptr(change.Candidate.ID), Context: payload}
	if err := e.submitProtectedLearnerProposal(req, policy, payload, func() error {
		return errors.WithStack(e.rawNode.ProposeConfChange(cc))
	}); err != nil {
		return err
	}
	e.markPendingConfChange(slot)
	return nil
}

func (e *Engine) submitProtectedLearnerProposal(req adminRequest, policy raftbootstrap.PolicyRecord, payload []byte, submit func() error) error {
	admission, ok := e.nativeAdmission.(raftengine.ProtectedLearnerMembershipAdmission)
	if !ok {
		return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	policyDigest, err := raftbootstrap.PolicyDigest(policy)
	if err != nil {
		return errors.WithStack(err)
	}
	operation := raftengine.NativeMembershipReserve
	if policy.Reservation != nil {
		operation = raftengine.NativeMembership
	}
	digest := sha256.Sum256(payload)
	bound, err := admission.BindProtectedLearner(req.ctx, e.groupID, policyDigest, policy.Reservation != nil, digest)
	if err != nil {
		return errors.WithStack(err)
	}
	pending := *req.protectedLearner
	pending.digest = digest
	req.protectedLearner = &pending
	if err := e.storePendingConfig(req); err != nil {
		return err
	}
	if err := e.withNative(bound, &raftengine.NativeRequest{Operation: operation, Payload: payload, PayloadDigest: digest}, submit); err != nil {
		e.cancelPendingConfig(req.id)
		return errors.WithStack(err)
	}
	return nil
}

func (e *Engine) resolveProtectedLearnerReserve(data []byte, response any) {
	receipt, ok := response.(raftbootstrap.GuardedReceipt)
	if !ok || receipt.Kind != raftbootstrap.ControlReserve {
		return
	}
	id, payload, ok := decodeProposalEnvelope(data)
	if !ok {
		return
	}
	e.resolveProtectedLearnerProposal(receipt.OperationID, sha256.Sum256(payload), id, receipt.Verdict == raftbootstrap.GuardedReceiptApplied)
}

func (e *Engine) resolveProtectedLearnerProposal(op raftbootstrap.OperationID, digest [32]byte, id uint64, applied bool) {
	e.pending.Lock()
	defer e.pending.Unlock()
	for key, req := range e.pendingConfigs {
		if req.protectedLearner == nil || req.protectedLearner.operation != op || req.protectedLearner.digest != digest || (id != 0 && key != id) {
			continue
		}
		delete(e.pendingConfigs, key)
		result := adminResult{}
		if !applied {
			result.err = errors.WithStack(raftengine.ErrNativeAdmissionDenied)
		}
		req.done <- result // Caller re-enters the owner after reconciliation.
	}
}

func (e *Engine) applyProtectedLearner(entry raftpb.Entry, cc raftpb.ConfChangeI, nodeID uint64, raw []byte) error {
	ctx := context.Background()
	change, err := raftbootstrap.ParseMembershipChangeContext(raw)
	if err != nil || !validProtectedLearnerChange(change, nodeID) {
		return errors.Join(raftengine.ErrNativeAdmissionDenied, err)
	}
	fsm, ok := e.fsm.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok {
		return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	e.invalidateAdmission()
	peer := Peer{ID: change.PeerID, NodeID: nodeID, Address: change.Candidate.Address}
	pre, post, plan, err := e.planProtectedLearner(entry.GetIndex(), cc, peer)
	if err != nil {
		return err
	}
	if e.persist == nil {
		return errors.New("protected learner membership requires committed native WAL")
	}
	if err := e.persist.Sync(); err != nil {
		return errors.Wrap(err, "sync committed protected learner change")
	}
	identity := raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), entry.GetData())
	if err := fsm.ApplyProtectedLearnerAdd(ctx, identity, change, pre, post); err != nil {
		return errors.WithStack(err)
	}
	if err := e.publishProtectedLearnerConfig(cc, peer, plan); err != nil {
		return err
	}
	e.resolveProtectedLearnerProposal(change.ID.OperationID, sha256.Sum256(raw), 0, true)
	return nil
}

func validProtectedLearnerChange(change raftbootstrap.MembershipChangeContext, nodeID uint64) bool {
	return change.Transition == raftbootstrap.TransitionAddLearner && change.Candidate.ID == nodeID && DeriveNodeID(change.PeerID) == nodeID
}

func (e *Engine) planProtectedLearner(index uint64, cc raftpb.ConfChangeI, peer Peer) (raftengine.NativeConfiguration, raftengine.NativeConfiguration, configApplyPlan, error) {
	if err := e.ensureSnapshotConfigurationHistory(); err != nil {
		return raftengine.NativeConfiguration{}, raftengine.NativeConfiguration{}, configApplyPlan{}, err
	}
	preState := e.protectedNativeConfState()
	pre := protectedNativeConfiguration(e.nativeConfigurationIndex, preState, e.peers)
	p := tracker.MakeProgressTracker(1, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: index}, preState)
	if err != nil {
		return pre, raftengine.NativeConfiguration{}, configApplyPlan{}, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	if err := baselineApplyConfChange(&p, cc.AsV2(), index); err != nil {
		return pre, raftengine.NativeConfiguration{}, configApplyPlan{}, err
	}
	state := p.ConfState()
	peers := maps.Clone(e.peers)
	peers[peer.NodeID] = peer
	inventory, err := snapshotPeerInventory(peers, state)
	return pre, protectedNativeConfiguration(index, state, peers),
		configApplyPlan{index: index, confState: *state, peers: inventory}, err
}

func (e *Engine) protectedNativeConfState() *raftpb.ConfState {
	p := tracker.ProgressTracker{Config: e.rawNode.Status().Config}
	return p.ConfState()
}

func protectedNativeConfiguration(index uint64, state *raftpb.ConfState, peers map[uint64]Peer) raftengine.NativeConfiguration {
	native := raftengine.NativeConfiguration{Index: index, Voters: state.GetVoters(), VotersOutgoing: state.GetVotersOutgoing(),
		Learners: state.GetLearners(), LearnersNext: state.GetLearnersNext(), AutoLeave: state.GetAutoLeave()}
	for _, id := range namespaceApplyMembers(*state) {
		native.Members = append(native.Members, raftengine.NativeConfigurationMember{ID: id, Address: peers[id].Address})
	}
	return native
}

func (e *Engine) publishProtectedLearnerConfig(cc raftpb.ConfChangeI, peer Peer, plan configApplyPlan) error {
	native, err := e.applyNativeConfChange(cc, plan.index)
	if err != nil {
		return err
	}
	if !baselineSameConfState(native, &plan.confState) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if plan.index > e.persistedPeersIndex {
		if err := writeCurrentPersistedPeers(e.dataDir, plan.index, plan.peers); err != nil {
			return err
		}
		e.persistedPeersIndex = plan.index
	}
	if err := e.recordSnapshotConfiguration(plan); err != nil {
		return err
	}
	e.upsertPeer(peer)
	e.refreshVoterCache(plan.confState)
	e.refreshConfigServers(plan.confState)
	e.setConfigIndex(plan.index)
	e.invalidateTTLInlineRecoveryProof()
	e.clearPendingConfChange(plan.index)
	e.setApplied(plan.index)
	return nil
}

// ReadProtectedLearnerAdd returns immutable applied evidence for catch-up.
// The caller must still fence it with a current-term applied read and check
// current policy and session authority before authorizing any traffic.
func (e *Engine) ReadProtectedLearnerAdd(ctx context.Context, index uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	fsm, ok := e.fsm.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || !e.UsesProtectedMembership() || index > e.AppliedIndex() {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	receipt, found, err := fsm.ReadProtectedLearnerAdd(ctx, index)
	return receipt, found, errors.WithStack(err)
}

func (e *Engine) ReadProtectedLearnerAddForMember(ctx context.Context, member uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	fsm, ok := e.fsm.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || !e.UsesProtectedMembership() {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	r, found, err := fsm.ReadProtectedLearnerAddForMember(ctx, member)
	if found && r.Entry.Index > e.AppliedIndex() {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	return r, found, errors.WithStack(err)
}

// When Pebble is ahead of the selected snapshot, a committed suffix entry
// and its exact FSM receipt prove the pre-add configuration index. A peers
// file can be ahead after a crash and cannot supply this proof by itself.
func (e *Engine) recoverProtectedLearnerSnapshotIndex(snapshot *raftpb.Snapshot, original error) (uint64, error) {
	fsm, ok := e.fsm.(raftengine.ProtectedLearnerMembershipFSM)
	indexed, hasIndex := e.fsm.(raftengine.AppliedConfigurationAware)
	base := snapshot.GetMetadata().GetIndex()
	if !ok || !hasIndex || e.storage == nil || indexed.AppliedConfigurationIndex() <= base {
		return 0, original
	}
	hardState, _, err := e.storage.InitialState()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	entry, err := firstProtectedLearnerReplayEntry(e.storage, base, hardState.GetCommit())
	if err != nil || entry == nil {
		return 0, errors.Join(original, err)
	}
	return verifyProtectedLearnerSnapshotIndex(fsm, snapshot, entry, original)
}

func firstProtectedLearnerReplayEntry(storage *etcdraft.MemoryStorage, base, commit uint64) (*raftpb.Entry, error) {
	const replayReadBytes = 1 << 20
	for lo := base + 1; lo <= commit; {
		entries, err := storage.Entries(lo, commit+1, replayReadBytes)
		if err != nil || len(entries) == 0 {
			return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
		}
		for _, entry := range entries {
			if entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2 {
				return entry, nil
			}
			lo = entry.GetIndex() + 1
		}
	}
	return nil, nil
}

func verifyProtectedLearnerSnapshotIndex(fsm raftengine.ProtectedLearnerMembershipFSM, snapshot *raftpb.Snapshot,
	entry *raftpb.Entry, original error,
) (uint64, error) {
	base := snapshot.GetMetadata().GetIndex()
	r, found, err := fsm.ReadProtectedLearnerAdd(context.Background(), entry.GetIndex())
	if err != nil || !found || r.Before.Index == 0 || r.Before.Index > base {
		return 0, errors.Join(original, err)
	}
	if !protectedLearnerReceiptMatchesEntry(r, entry) {
		return 0, errors.Join(original, raftbootstrap.ErrInconsistent)
	}
	before := &raftpb.ConfState{Voters: r.Before.State.Voters, VotersOutgoing: r.Before.State.VotersOutgoing,
		Learners: r.Before.State.Learners, LearnersNext: r.Before.State.LearnersNext,
		AutoLeave: &r.Before.State.AutoLeave}
	if !baselineSameConfState(snapshot.GetMetadata().GetConfState(), before) {
		return 0, errors.Join(original, raftbootstrap.ErrInconsistent)
	}
	return r.Before.Index, nil
}

// Persisted peers may be ahead of the selected snapshot only if a committed
// protected learner receipt supplies that exact configuration.
func verifyProtectedLearnerPeerInventory(cfg OpenConfig, disk *diskState, persisted persistedPeers) error {
	denied := errors.New("protected peers metadata is ahead of recovered snapshot")
	fsm, ok := cfg.StateMachine.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || cfg.NativeIdentity == nil || !hasMVCCWALJournal(disk.Persist) {
		return denied
	}
	return verifyProtectedLearnerPeerReceipt(cfg, disk, persisted, fsm, denied)
}

func verifyProtectedLearnerPeerReceipt(cfg OpenConfig, disk *diskState, persisted persistedPeers,
	fsm raftengine.ProtectedLearnerMembershipFSM, denied error,
) error {
	entry, err := protectedLearnerInventoryEntry(disk, persisted.Index)
	if err != nil {
		return errors.Join(denied, err)
	}
	r, found, err := fsm.ReadProtectedLearnerAdd(context.Background(), persisted.Index)
	if err != nil || !found || !protectedLearnerReceiptMatchesEntry(r, entry) ||
		!protectedLearnerEntryMatchesChange(entry, r.Change) || !matchesProtectedLearnerInventory(r, persisted.Peers) {
		return errors.Join(denied, err)
	}
	if err := verifyPostReceiveProtectedLearnerReserve(cfg.StateMachine, disk, r, cfg); err != nil {
		return errors.Join(denied, err)
	}
	return nil
}

func protectedLearnerInventoryEntry(disk *diskState, index uint64) (*raftpb.Entry, error) {
	hardState, _, err := disk.Storage.InitialState()
	if err != nil || index > hardState.GetCommit() || index > coldStartApplied(disk) {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	entries, err := disk.Storage.Entries(index, index+1, 0)
	if err != nil || len(entries) != 1 {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return entries[0], nil
}

func matchesProtectedLearnerInventory(r raftengine.ProtectedLearnerAdd, peers []Peer) bool {
	if len(peers) != len(r.After.Members) {
		return false
	}
	for _, peer := range peers {
		if !matchesProtectedLearnerPersistedPeer(r, peer) {
			return false
		}
	}
	return true
}

func protectedLearnerReceiptMatchesEntry(r raftengine.ProtectedLearnerAdd, entry *raftpb.Entry) bool {
	if entry.GetType() != raftpb.EntryConfChange && entry.GetType() != raftpb.EntryConfChangeV2 {
		return false
	}
	identity := raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), entry.GetData())
	return r.Entry.Index == identity.Index && r.Entry.Term == identity.Term && r.Entry.Digest == identity.Digest
}

func protectedLearnerEntryMatchesChange(entry *raftpb.Entry, expected raftbootstrap.MembershipChangeContext) bool {
	contextBytes, ok := protectedLearnerEntryContext(entry, expected.Candidate.ID)
	if !ok {
		return false
	}
	actual, err := raftbootstrap.ParseMembershipChangeContext(contextBytes)
	return err == nil && reflect.DeepEqual(actual, expected) && validProtectedLearnerChange(actual, expected.Candidate.ID)
}

func protectedLearnerEntryContext(entry *raftpb.Entry, nodeID uint64) ([]byte, bool) {
	contextBytes, actualNode, ok := protectedLearnerEntryContextAndNode(entry)
	return contextBytes, ok && actualNode == nodeID
}

func protectedLearnerEntryContextAndNode(entry *raftpb.Entry) ([]byte, uint64, bool) {
	switch entry.GetType() {
	case raftpb.EntryConfChange:
		var cc raftpb.ConfChange
		if proto.Unmarshal(entry.GetData(), &cc) != nil || cc.GetType() != raftpb.ConfChangeAddLearnerNode {
			return nil, 0, false
		}
		return cc.GetContext(), cc.GetNodeId(), true
	case raftpb.EntryConfChangeV2:
		return protectedLearnerV2Context(entry.GetData())
	case raftpb.EntryNormal:
		return nil, 0, false
	}
	return nil, 0, false
}

func protectedLearnerV2Context(data []byte) ([]byte, uint64, bool) {
	var cc raftpb.ConfChangeV2
	if proto.Unmarshal(data, &cc) != nil || cc.GetTransition() != raftpb.ConfChangeTransitionAuto ||
		len(cc.GetChanges()) != 1 || cc.GetChanges()[0].GetType() != raftpb.ConfChangeAddLearnerNode {
		return nil, 0, false
	}
	return cc.GetContext(), cc.GetChanges()[0].GetNodeId(), true
}

func matchesProtectedLearnerPersistedPeer(r raftengine.ProtectedLearnerAdd, peer Peer) bool {
	member := slices.ContainsFunc(r.After.Members, func(m raftbootstrap.Member) bool {
		return peer.NodeID == m.ID && peer.Address == m.Address
	})
	voter := slices.Contains(r.After.State.Voters, peer.NodeID)
	if peer.NodeID == r.Change.Candidate.ID && peer.ID != r.Change.PeerID {
		return false
	}
	return member && (voter && peer.Suffrage == SuffrageVoter || !voter && peer.Suffrage == SuffrageLearner)
}
