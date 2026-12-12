package etcd

import (
	"context"
	"log/slog"
	"reflect"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// A data snapshot is not a configuration entry. Only the ordered FSM record,
// restored and checked against that snapshot's membership, supplies its epoch.
func (e *Engine) recoverProtectedConfigurationIndex(prepared preparedOpenState) error {
	if prepared.cfg.RecoveredAdmission == nil {
		return nil
	}
	snapshotIndex := prepared.disk.LocalSnap.GetMetadata().GetIndex()
	if snapshotIndex == 0 {
		e.configIndex.Store(0) // Committed bootstrap ConfChanges will replay.
		return nil
	}
	// The authenticated received-generation receipt can bind a committed
	// configuration in the suffix after the snapshot base. The FSM was already
	// reconciled with that final ConfState above; do not compare its final
	// configuration index against the earlier snapshot base.
	final := prepared.cfg.receivedConfiguration
	aware, _ := e.fsm.(raftengine.AppliedConfigurationAware)
	if final != nil && (final.Index > snapshotIndex || (aware != nil && aware.AppliedConfigurationIndex() > snapshotIndex)) {
		index, err := e.recoverReceivedProtectedConfigurationIndex(prepared, final)
		if err != nil {
			return err
		}
		e.configIndex.Store(index)
		return nil
	}
	index, err := e.provenSnapshotConfigurationIndex(snapshotIndex)
	if err != nil {
		index, err = e.recoverProtectedLearnerSnapshotIndex(&prepared.disk.LocalSnap, err)
		if err != nil {
			return err
		}
	}
	e.configIndex.Store(index)
	return nil
}

func (e *Engine) recoverReceivedProtectedConfigurationIndex(prepared preparedOpenState,
	final *receivedSnapshotConfiguration,
) (uint64, error) {
	denied := errors.New("protected received configuration differs from authenticated suffix")
	aware, ok := e.fsm.(raftengine.AppliedConfigurationAware)
	if !ok || final.Index > prepared.cfg.receivedCommit {
		return 0, denied
	}
	index := aware.AppliedConfigurationIndex()
	if index < final.Index {
		return 0, denied
	}
	if index > final.Index {
		if err := verifyPostReceiveProtectedLearnerChain(e.fsm, prepared, final, index); err != nil {
			return 0, errors.Wrap(err, denied.Error())
		}
	}
	return index, nil
}

// A later committed learner add may advance the FSM beyond the received
// generation's authenticated configuration. Follow its durable receipts back
// to that configuration; each link must be an applied, committed WAL entry.
func verifyPostReceiveProtectedLearnerChain(fsm StateMachine, prepared preparedOpenState,
	base *receivedSnapshotConfiguration, finalIndex uint64,
) error {
	if prepared.peersIndex != finalIndex {
		return raftbootstrap.ErrInconsistent
	}
	receipts, err := postReceiveProtectedLearnerReceipts(fsm, prepared.disk, base, finalIndex, prepared.cfg)
	if err != nil {
		return err
	}
	if !matchesProtectedLearnerInventory(receipts[0], prepared.peers) {
		return raftbootstrap.ErrInconsistent
	}
	return nil
}

// Receipts are returned newest first. A reservation may change the policy
// digest between consecutive additions without changing the configuration.
func postReceiveProtectedLearnerReceipts(fsm StateMachine, disk *diskState,
	base *receivedSnapshotConfiguration, finalIndex uint64, cfg OpenConfig,
) ([]raftengine.ProtectedLearnerAdd, error) {
	reader, ok := fsm.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || finalIndex <= base.Index {
		return nil, raftbootstrap.ErrInconsistent
	}
	receipts := make([]raftengine.ProtectedLearnerAdd, 0)
	var next *raftengine.ProtectedLearnerAdd
	for index := finalIndex; index > base.Index; {
		r, err := readPostReceiveProtectedLearnerReceipt(reader, disk, index, base.Index)
		if err != nil {
			return nil, err
		}
		if next != nil && !reflect.DeepEqual(r.After, next.Before) {
			return nil, raftbootstrap.ErrInconsistent
		}
		if err := verifyPostReceiveProtectedLearnerReserve(fsm, disk, r, cfg); err != nil {
			return nil, err
		}
		receipts = append(receipts, r)
		next = &r
		index = r.Before.Index
	}
	if next == nil || !matchesReceivedProtectedConfiguration(next.Before, base) {
		return nil, raftbootstrap.ErrInconsistent
	}
	return receipts, nil
}

func verifyPostReceiveProtectedLearnerReserve(fsm StateMachine, disk *diskState,
	r raftengine.ProtectedLearnerAdd, cfg OpenConfig,
) error {
	index := r.Change.ID.ReserveIndex
	if index <= r.Before.Index || index >= r.Entry.Index {
		return raftbootstrap.ErrInconsistent
	}
	if index <= disk.LocalSnap.GetMetadata().GetIndex() {
		verifier, ok := fsm.(raftengine.ProtectedLearnerSnapshotReservationVerifier)
		if !ok {
			return raftbootstrap.ErrInconsistent
		}
		return errors.WithStack(verifier.VerifyProtectedLearnerSnapshotReservation(context.Background(),
			disk.LocalSnap.GetMetadata().GetIndex(), r.Change))
	}
	return verifyPostReceiveProtectedLearnerReserveWAL(fsm, disk, r, cfg)
}

func verifyPostReceiveProtectedLearnerReserveWAL(fsm StateMachine, disk *diskState,
	r raftengine.ProtectedLearnerAdd, cfg OpenConfig,
) error {
	index := r.Change.ID.ReserveIndex
	entry, err := protectedLearnerInventoryEntry(disk, index)
	if err != nil {
		return err
	}
	if entry.GetType() != raftpb.EntryNormal {
		return raftbootstrap.ErrInconsistent
	}
	payload, ok, err := coldStartNormalPayload(entry, cfg)
	if err != nil || !ok || !matchesProtectedLearnerReservePayload(payload, r.Change) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	verifier, ok := fsm.(raftengine.ProtectedLearnerReservationVerifier)
	if !ok {
		return raftbootstrap.ErrInconsistent
	}
	identity := raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), payload)
	return errors.WithStack(verifier.VerifyProtectedLearnerReservation(context.Background(), identity, r.Change))
}

func matchesProtectedLearnerReservePayload(payload []byte, change raftbootstrap.MembershipChangeContext) bool {
	var intent raftbootstrap.ProtectedLearnerIntent
	command, matched, err := raftbootstrap.ParseGuardedCommand(payload, func(kind raftbootstrap.ControlKind, inner []byte) error {
		if kind != raftbootstrap.ControlReserve {
			return raftbootstrap.ErrInconsistent
		}
		parsed, found, parseErr := raftbootstrap.ParseProtectedLearnerIntent(inner)
		if !found {
			return raftbootstrap.ErrInconsistent
		}
		intent = parsed
		return errors.WithStack(parseErr)
	})
	return matched && err == nil && command.Kind == raftbootstrap.ControlReserve &&
		command.OperationID == change.ID.OperationID && command.Witness == change.Expected &&
		intent.PeerID == change.PeerID && intent.Candidate == change.Candidate
}

func recoverPostReceiveProtectedLearnerPeers(fsm StateMachine, disk *diskState,
	base *receivedSnapshotConfiguration, finalIndex uint64, cfg OpenConfig,
) ([]Peer, error) {
	receipts, err := postReceiveProtectedLearnerReceipts(fsm, disk, base, finalIndex, cfg)
	if err != nil {
		return nil, err
	}
	peers := slices.Clone(base.Peers)
	for i := len(receipts) - 1; i >= 0; i-- {
		r := receipts[i]
		member := r.Change.Candidate
		if _, exists := makeSnapshotPeerMap(peers)[member.ID]; exists {
			return nil, raftbootstrap.ErrInconsistent
		}
		peers = append(peers, Peer{ID: r.Change.PeerID, NodeID: member.ID, Address: member.Address, Suffrage: SuffrageLearner})
		state := r.After.State
		peers, err = snapshotPeerInventory(makeSnapshotPeerMap(peers), &raftpb.ConfState{
			Voters: state.Voters, VotersOutgoing: state.VotersOutgoing, Learners: state.Learners,
			LearnersNext: state.LearnersNext, AutoLeave: &state.AutoLeave,
		})
		if err != nil || !matchesProtectedLearnerInventory(r, peers) {
			return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
		}
	}
	return peers, nil
}

func sameProtectedPeerInventory(a, b []Peer) bool {
	if len(a) != len(b) {
		return false
	}
	byNode := makeSnapshotPeerMap(b)
	for _, peer := range a {
		want, found := byNode[peer.NodeID]
		if !found || peer != want {
			return false
		}
	}
	return true
}

func readPostReceiveProtectedLearnerReceipt(reader raftengine.ProtectedLearnerMembershipFSM,
	disk *diskState, index, base uint64,
) (raftengine.ProtectedLearnerAdd, error) {
	entry, err := protectedLearnerInventoryEntry(disk, index)
	if err != nil {
		return raftengine.ProtectedLearnerAdd{}, err
	}
	r, found, err := reader.ReadProtectedLearnerAdd(context.Background(), index)
	if err != nil || !found {
		return raftengine.ProtectedLearnerAdd{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	if !validPostReceiveLearnerReceipt(r, entry, index, base) {
		return raftengine.ProtectedLearnerAdd{}, raftbootstrap.ErrInconsistent
	}
	digest, err := raftbootstrap.ConfigurationDigest(r.After)
	if err != nil || digest != r.Change.TargetDigest {
		return raftengine.ProtectedLearnerAdd{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return r, nil
}

func validPostReceiveLearnerReceipt(r raftengine.ProtectedLearnerAdd, entry *raftpb.Entry, index, base uint64) bool {
	if !protectedLearnerReceiptMatchesEntry(r, entry) || r.After.Index != index || r.Before.Index < base || r.Before.Index >= index {
		return false
	}
	return validProtectedLearnerChange(r.Change, r.Change.Candidate.ID) && protectedLearnerEntryMatchesChange(entry, r.Change)
}

func matchesReceivedProtectedConfiguration(config raftbootstrap.Configuration, base *receivedSnapshotConfiguration) bool {
	if config.Index != base.Index || base.State == nil || !baselineSameConfState(base.State, &raftpb.ConfState{
		Voters: config.State.Voters, VotersOutgoing: config.State.VotersOutgoing,
		Learners: config.State.Learners, LearnersNext: config.State.LearnersNext,
		AutoLeave: &config.State.AutoLeave,
	}) || len(config.Members) != len(base.Peers) {
		return false
	}
	peers := makeSnapshotPeerMap(base.Peers)
	for _, member := range config.Members {
		peer, ok := peers[member.ID]
		if !ok || peer.Address != member.Address {
			return false
		}
	}
	return true
}

// The caller must first restore the FSM and reconcile its namespace membership
// against this exact snapshot's ConfState.
func (e *Engine) provenSnapshotConfigurationIndex(snapshotIndex uint64) (uint64, error) {
	if _, ok := e.fsm.(raftengine.NamespaceConfigurationAware); !ok {
		return 0, errors.New("protected snapshot lacks namespace configuration proof")
	}
	aware, ok := e.fsm.(raftengine.AppliedConfigurationAware)
	if !ok {
		return 0, errors.New("protected snapshot lacks applied configuration proof")
	}
	index := aware.AppliedConfigurationIndex()
	if index == 0 || index > snapshotIndex {
		return 0, errors.New("protected snapshot configuration index is inconsistent")
	}
	return index, nil
}

func (e *Engine) receivedSnapshotConfigurationIndex(snapshotIndex uint64) (uint64, error) {
	if e.recoveredAdmission == nil && e.admissionChanged == nil {
		return snapshotIndex, nil
	}
	index, err := e.provenSnapshotConfigurationIndex(snapshotIndex)
	if err != nil {
		return 0, err
	}
	return e.receivedSnapshotConfigurationIndexFromProof(snapshotIndex, index)
}

func (e *Engine) receivedSnapshotConfigurationIndexFromProof(snapshotIndex, index uint64) (uint64, error) {
	if index == 0 || index > snapshotIndex {
		return 0, errors.New("protected snapshot configuration index is inconsistent")
	}
	if index < e.currentConfigIndex() {
		return 0, errors.New("protected snapshot configuration index regressed")
	}
	return index, nil
}

func (e *Engine) resolveReceivedSnapshotConfigurationIndex(snapshotIndex uint64, baseConfigurationIndex *uint64) (uint64, error) {
	if baseConfigurationIndex != nil && *baseConfigurationIndex != 0 {
		if *baseConfigurationIndex > snapshotIndex {
			return 0, errors.New("protected snapshot base configuration is ahead of its data index")
		}
		if *baseConfigurationIndex < e.currentConfigIndex() {
			return 0, errors.New("protected snapshot base configuration regressed")
		}
		return *baseConfigurationIndex, nil
	}
	return e.receivedSnapshotConfigurationIndex(snapshotIndex)
}

// RecoveredState is minted at a native post-persist/post-apply boundary.
// A zero value has no verified identity. Accessors return independent copies.
// It proves this recovery prefix, not future admission or historical data equality.
type RecoveredState struct {
	selected                    raftengine.ReceivedSnapshotReader
	cut                         SnapshotCut
	identity                    *WALIdentity
	hardState                   *raftpb.HardState
	confState                   *raftpb.ConfState
	applied, configurationIndex uint64
	peers                       []Peer
	waiting                     *mvccWaitingLearner
	learnerEnrollment           raftengine.LearnerSnapshotRequest
}

// VerifyPreparation must precede initial (floor-zero) policy publication. The
// digest is the complete independently accepted BaselineManifestDigest. A v1
// identity may recover activated policy, but cannot prove initial preparation.
func (s RecoveredState) VerifyPreparation(expected raftbootstrap.Digest) error {
	if expected == (raftbootstrap.Digest{}) || s.identity == nil || s.identity.PreparationDigest != expected {
		return errors.WithStack(ErrWALIdentity)
	}
	return nil
}

func (s RecoveredState) Identity() (WALIdentity, bool) {
	if s.identity == nil {
		return WALIdentity{}, false
	}
	return *s.identity, true
}
func (s RecoveredState) SelectedSnapshotReader() raftengine.ReceivedSnapshotReader { return s.selected }
func (s RecoveredState) SnapshotCut() SnapshotCut                                  { return s.cut }
func (s RecoveredState) AppliedIndex() uint64                                      { return s.applied }
func (s RecoveredState) ConfigurationIndex() uint64                                { return s.configurationIndex }
func (s RecoveredState) HardState() *raftpb.HardState {
	if s.hardState == nil {
		return nil
	}
	copy, _ := proto.Clone(s.hardState).(*raftpb.HardState)
	return copy
}
func (s RecoveredState) ConfState() *raftpb.ConfState {
	if s.confState == nil {
		return nil
	}
	copy, _ := proto.Clone(s.confState).(*raftpb.ConfState)
	return copy
}
func (s RecoveredState) Peers() []Peer { return slices.Clone(s.peers) }

// WaitingMVCCLearner is present only after startup authentication and
// synchronization of a protected learner's initial WAL and empty FSM.
func (s RecoveredState) WaitingMVCCLearner() (raftengine.LearnerSnapshotRequest, raftengine.ProtectedLearnerSnapshotScope, bool) {
	if w := s.waiting; w != nil && w.protected.PolicyActivationIndex != 0 {
		return w.request, w.protected, true
	}
	return raftengine.LearnerSnapshotRequest{}, raftengine.ProtectedLearnerSnapshotScope{}, false
}

func (s RecoveredState) MVCCLearnerEnrollment() raftengine.LearnerSnapshotRequest {
	if s.waiting != nil {
		return s.waiting.request
	}
	return s.learnerEnrollment
}

func (e *Engine) publishRecoveredAdmission() error {
	return e.publishRecoveredAdmissionFrom(nil)
}

func (e *Engine) publishRecoveredAdmissionFrom(selected raftengine.ReceivedSnapshotReader) error {
	if e.startupAdmissionReplay {
		return errors.New("protected startup replay has not reached the committed configuration")
	}
	if e.recoveredAdmission == nil {
		return nil
	}
	return e.withRecoveredState(func(state RecoveredState) error {
		state.selected = selected
		return e.recoveredAdmission(state)
	}, true)
}
func (e *Engine) validateReceivedState() error {
	if e.validateRecovered == nil {
		if e.persist != nil && (e.recoveredAdmission != nil || e.admissionChanged != nil) {
			return errors.New("missing protected received recovery validator")
		}
		return nil
	}
	return e.withRecoveredState(e.validateRecovered, false)
}
func (e *Engine) withRecoveredState(consume func(RecoveredState) error, publish bool) error {
	if e.recoveredIdentity == nil {
		return errors.WithStack(ErrWALIdentity)
	}
	state, err := e.admissionRecoveryImage()
	if err != nil {
		return err
	}
	// Seed A from actual native authority only after the durable recovery prefix
	// has been verified, and release A before policy/owner publication callbacks.
	if publish {
		if err := e.withNative(context.Background(), nil, func() error { return nil }); err != nil {
			return err
		}
	}
	return errors.WithStack(consume(state))
}

func (e *Engine) admissionRecoveryImage() (RecoveredState, error) {
	if w := e.awaitingMVCCLearner.Load(); w != nil && e.applied == 0 {
		return RecoveredState{identity: copyWALIdentity([]*WALIdentity{e.recoveredIdentity}), waiting: w}, nil
	}
	return e.recoveredAdmissionState()
}

func (e *Engine) recoveredAdmissionState() (RecoveredState, error) {
	e.storage.Lock()
	hardState, confState, err := e.storage.InitialState()
	if err == nil {
		hardState, _ = proto.Clone(hardState).(*raftpb.HardState)
		confState, _ = proto.Clone(confState).(*raftpb.ConfState)
	}
	e.storage.Unlock()
	if err != nil {
		return RecoveredState{}, errors.WithStack(err)
	}
	ref, err := installedSnapshotReference(e.storage)
	if err != nil {
		return RecoveredState{}, errors.WithStack(err)
	}
	if hasMVCCWALJournal(e.persist) {
		confState = e.protectedNativeConfState()
	}
	if !validRecoveryPrefix(hardState, confState, e.applied, e.currentConfigIndex(), ref.metadata.GetIndex()) {
		return RecoveredState{}, errors.New("native recovery admission prefix is not reconciled")
	}
	peers, err := snapshotPeerInventory(e.peers, confState)
	if err != nil {
		return RecoveredState{}, err
	}
	state := RecoveredState{cut: SnapshotCut{Index: ref.metadata.GetIndex(), Term: ref.metadata.GetTerm()}, identity: copyWALIdentity([]*WALIdentity{e.recoveredIdentity}),
		hardState: hardState, confState: confState,
		applied: e.applied, configurationIndex: e.currentConfigIndex(), peers: peers,
		// Admission verifies the owner's applied prefix before the snapshot
		// transition publishes that index to concurrent completion readers.
		learnerEnrollment: e.durableLearnerInstallAt(e.applied).Request}
	state.hardState, state.confState = state.HardState(), state.ConfState()
	return state, nil
}

func validRecoveryPrefix(hardState *raftpb.HardState, confState *raftpb.ConfState, applied, configIndex, snapshotIndex uint64) bool {
	return hardState != nil && confState != nil && hardState.GetTerm() != 0 && applied >= hardState.GetCommit() &&
		configIndex <= applied && snapshotIndex <= applied
}

func recoveredRawNodeForOpen(prepared preparedOpenState) (*etcdraft.RawNode, uint64, uint64, error) {
	if prepared.cfg.RecoveredAdmission != nil && prepared.disk.VerifiedIdentity == nil {
		return nil, 0, 0, errors.Wrap(ErrWALIdentity, "recovery admission requires native identity")
	}
	initialApplied := coldStartApplied(prepared.disk)
	rawApplied, err := rawNodeAppliedForOpen(prepared.disk.Storage, initialApplied, prepared.cfg)
	if err != nil {
		return nil, 0, 0, err
	}
	node, err := newRawNode(prepared.cfg, prepared.disk.Storage, rawApplied)
	return node, initialApplied, rawApplied, err
}

func protectedStartupReplayRequired(cfg OpenConfig, rawApplied, fsmApplied, committed uint64) bool {
	return cfg.RecoveredAdmission != nil && !cfg.asyncMVCCStorage &&
		(rawApplied < fsmApplied || fsmApplied < committed)
}

// Called without e.mu or transport locks. Reconciliation, not this callback,
// owns reopening Control/Data after a native authority change.
func (e *Engine) invalidateAdmission() {
	e.invalidateNativeAdmission()
	e.admissionDirty = true
	if e.admissionChanged != nil {
		e.admissionChanged()
	}
}

func (e *Engine) invalidateNativeAuthority() {
	basic := e.rawNode.BasicStatus()
	e.mu.RLock()
	before := e.status
	e.mu.RUnlock()
	if before.Term != basic.GetTerm() || before.State != translateState(basic.RaftState) || before.Leader != e.leaderInfo(basic.Lead) {
		e.invalidateAdmission()
	}
}

// RecoveredAdmission must revalidate policy and publish IdentityReady only.
// A failed callback keeps admission closed and prevents Ready dispatch.
func (e *Engine) reconcileIdentityAdmission() error {
	return e.reconcileIdentityAdmissionFrom(nil)
}

func (e *Engine) reconcileIdentityAdmissionFrom(selected raftengine.ReceivedSnapshotReader) error {
	if e.admissionPublished && !e.admissionDirty {
		return nil
	}
	if e.recoveredAdmission != nil {
		if err := e.confirmRecoveryAppliedIndex(selected); err != nil {
			e.invalidateAdmission()
			return err
		}
	}
	if err := e.publishRecoveredAdmissionFrom(selected); err != nil {
		e.invalidateAdmission()
		return err
	}
	e.admissionPublished = true
	e.admissionDirty = false
	return nil
}

func (e *Engine) confirmRecoveryAppliedIndex(selected raftengine.ReceivedSnapshotReader) error {
	if selected == nil {
		return e.persistStartupAppliedIndex()
	}
	// The candidate synced this exact commit before the receipt. Admission
	// must only confirm it, even if an incorrect caller supplies a later cut.
	index, known, err := selected.LastAppliedIndex()
	if err != nil || !known || index != e.applied {
		return errors.Join(errors.New("received snapshot applied marker differs from verified commit"), err)
	}
	return nil
}

// During startup RawNode may replay configuration entries after the selected
// snapshot even though their indexes are durable in the FSM. Verify the
// replayed bytes at their WAL positions. Normal apply still skips durable
// changes, and the check never grants access beyond the confirmed commit.
func (e *Engine) readyVerificationCursor(rd etcdraft.Ready) uint64 {
	if !e.admissionPublished && len(rd.CommittedEntries) != 0 {
		first := rd.CommittedEntries[0].GetIndex()
		if first != 0 && first <= e.applied {
			return first - 1
		}
	}
	return e.applied
}

func (e *Engine) applyAndDispatchReady(rd etcdraft.Ready) error {
	if err := authorizeMVCCApply(e.persist, e.readyVerificationCursor(rd), rd.CommittedEntries); err != nil {
		return err
	}
	// Protected admission callbacks read the canonical store. The staged
	// prefix cannot publish identity or dispatch Raft traffic before exchange.
	if e.startupReplayCleanup != nil {
		return e.applyCommitted(entryValues(rd.CommittedEntries))
	}
	if err := e.checkRemovalNotificationTransport(rd.CommittedEntries); err != nil {
		return err
	}
	recoveryDispatch := e.requiresRecoveryDispatch(rd)
	if e.admissionChanged == nil && !recoveryDispatch && !e.startupAdmissionReplay {
		if err := e.applyUnprotectedReady(rd); err != nil {
			return err
		}
		return e.releaseSyncCommitReplies()
	}
	return e.applyProtectedReady(rd)
}

// A direct Open can supply only the recovery publication callback. Fence its
// snapshot installation and every outbound dispatch. A purely local Ready
// still uses the startup publication boundary for this configuration.
func (e *Engine) requiresRecoveryDispatch(rd etcdraft.Ready) bool {
	return e.recoveredAdmission != nil && (len(e.syncReplies) != 0 || len(rd.Messages) != 0 || !etcdraft.IsEmptySnap(rd.Snapshot))
}

func (e *Engine) applyProtectedReady(rd etcdraft.Ready) error {
	if err := e.applyCommitted(entryValues(rd.CommittedEntries)); err != nil {
		return err
	}
	// A recovered FSM may already be at D2 while RawNode replays D1 and D2
	// in separate Ready batches. Keep both admission and dispatch closed until
	// the native configuration catches up at the end of startup.
	if e.startupAdmissionReplay {
		return nil
	}
	// Advance the apply page with admission still closed. A later Ready
	// publishes the complete prefix and releases the saved messages.
	if len(e.syncReplies) > 0 && e.applied < e.syncReplies[0].index && len(rd.Messages) == 0 {
		return nil
	}
	// Protected dispatch waits for durable native state and fresh policy
	// reconciliation. The callback may reopen Identity only, not Control/Data.
	e.refreshStatus()
	if err := e.reconcileIdentityAdmission(); err != nil {
		return err
	}
	if err := e.sendReadyMessages(rd); err != nil {
		return err
	}
	return e.releaseSyncCommitReplies()
}

func (e *Engine) applyUnprotectedReady(rd etcdraft.Ready) error {
	// The detached removal dial has no participation signer. Queue signed
	// traffic on the normal dispatcher while the peer is still a member.
	var err error
	if e.peerMVCCAuth != nil {
		err = e.sendMessages(messageValues(e.readProbeDispatchMessages(rd)))
	} else {
		err = e.sendReadyMessages(rd)
	}
	if err != nil {
		return err
	}
	return e.applyCommitted(entryValues(rd.CommittedEntries))
}

// A transport can have sessions even when Open has no native admission
// callback. A detached removal notification uses a plaintext connection.
func (e *Engine) checkRemovalNotificationTransport(entries []*raftpb.Entry) error {
	if e.transport == nil || len(entries) == 0 {
		return nil
	}
	removed, err := committedRemovalIndexes(entries)
	if err != nil || len(removed) == 0 {
		return err
	}
	t := e.transport
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.peerSession != nil {
		return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	t.peerSessionConfigFrozen = true
	return nil
}

// Capture the address before persistence or apply can retire the dispatcher.
type syncCommitReply struct {
	index         uint64
	route         removedLeaderRoute
	dispatcher    *peerQueues
	message       raftpb.Message
	participation mvccPeerParticipation
}

func (e *Engine) holdSyncCommitReplies(rd etcdraft.Ready) etcdraft.Ready {
	index := max(e.followerCommit, rd.GetCommit())
	if index <= e.applied || e.transport == nil {
		return rd
	}
	var keep []*raftpb.Message
	for i, msg := range rd.Messages {
		if isFollowerResponse(msg.GetType()) && msg.GetTo() != e.nodeID {
			if keep == nil {
				keep = make([]*raftpb.Message, 0, len(rd.Messages))
				keep = append(keep, rd.Messages[:i]...)
			}
			e.holdSyncCommitReply(msg, index)
		} else if keep != nil {
			keep = append(keep, msg)
		}
	}
	if keep != nil {
		rd.Messages = keep
	}
	return rd
}

func (e *Engine) holdSyncCommitReply(msg *raftpb.Message, index uint64) {
	route := e.captureRemovedLeaderRoute(msg, e.applied, index)
	reply := syncCommitReply{index: index, route: route, dispatcher: e.peerDispatchers[msg.GetTo()], message: cloneDispatchMessage(*msg)}
	if e.peerMVCCAuth != nil {
		participation, err := e.captureMVCCParticipation(*msg)
		if err != nil {
			e.dispatchDropCount.Add(1)
			return
		}
		reply.participation = participation
	}
	e.syncReplies = append(e.syncReplies, reply)
}

func (e *Engine) releaseSyncCommitReplies() error {
	for len(e.syncReplies) > 0 {
		reply := e.syncReplies[0]
		if reply.index > e.applied {
			break
		}
		e.syncReplies[0] = syncCommitReply{}
		e.syncReplies = e.syncReplies[1:]
		if err := e.releaseSyncCommitReply(reply); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) releaseSyncCommitReply(reply syncCommitReply) error {
	pd := e.peerDispatchers[reply.message.GetTo()]
	if pd == nil || pd != reply.dispatcher {
		if peer := reply.route.take(reply.dispatcher, reply.index); peer.NodeID != 0 {
			e.sendRemovedLeaderReply(peer, dispatchRequest{msg: reply.message})
		}
		return nil
	}
	if e.peerMVCCAuth != nil {
		current, err := e.captureMVCCParticipation(reply.message)
		if err != nil {
			return err
		}
		if current != reply.participation {
			return nil
		}
	}
	return e.sendMessages([]raftpb.Message{reply.message})
}

type removedLeaderRoute struct {
	peer  Peer
	after uint64 // native commit before the advancing Ready
}

func (route removedLeaderRoute) take(dispatcher *peerQueues, index uint64) Peer {
	if route.peer.NodeID == 0 || dispatcher == nil || dispatcher.removedAt <= route.after || dispatcher.removedAt > index {
		return Peer{}
	}
	dispatcher.removedAt = 0
	return route.peer
}

func (e *Engine) captureRemovedLeaderRoute(msg *raftpb.Message, after, index uint64) removedLeaderRoute {
	if after >= index || msg.GetReject() || e.peerMVCCAuth != nil {
		return removedLeaderRoute{}
	}
	return removedLeaderRoute{e.plaintextLeaderRoute(msg), after}
}

func (e *Engine) plaintextLeaderRoute(msg *raftpb.Message) Peer {
	if !isFollowerResponse(msg.GetType()) || e.transport == nil || e.rawNode == nil || e.nativeAdmission != nil || e.admissionChanged != nil || e.recoveredAdmission != nil {
		return Peer{}
	}
	basic := e.rawNode.BasicStatus()
	if basic.Lead != msg.GetTo() || basic.GetTerm() != msg.GetTerm() {
		return Peer{}
	}
	return e.transport.plaintextReplyPeer(msg.GetTo())
}

func (t *GRPCTransport) plaintextReplyPeer(to uint64) Peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.peerSession != nil {
		return Peer{}
	}
	peer, ok := t.peers[to]
	if ok {
		t.peerSessionConfigFrozen = true
	}
	return peer
}

func (e *Engine) sendRemovedLeaderReply(peer Peer, request dispatchRequest) {
	ctx := e.dispatchCtx
	if ctx == nil {
		ctx = context.Background()
	}
	e.dispatchWG.Add(1)
	go func() {
		defer e.dispatchWG.Done()
		defer closeDispatchRequest(request)
		err := dispatchRemovalNotification(ctx, removalNotification{peer: peer, messages: []raftpb.Message{request.msg}})
		if err != nil {
			slog.Warn("etcd raft removed leader reply failed", "to", peer.NodeID, "err", err)
		}
	}()
}

func (e *Engine) invalidateChangedStatus(before, after raftengine.Status) {
	if before.Term != after.Term || before.State != after.State || before.Leader != after.Leader ||
		before.ConfigurationIndex != after.ConfigurationIndex {
		e.invalidateAdmission()
	}
}

func (e *Engine) beforeConfigurationChange() error {
	e.invalidateAdmission()
	// No exact applied-policy transition context is implemented at this native
	// boundary yet. Reject before mutating RawNode, including replayed entries.
	if e.recoveredAdmission != nil || e.admissionChanged != nil {
		return errors.New("protected configuration change requires exact policy context")
	}
	return nil
}
