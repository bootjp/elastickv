package etcd

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const mvccReceivedWALDir = ".mvcc-received-wal"

func (e *Engine) installReceivedMVCCReady(rd etcdraft.Ready) error {
	e.readFenceGeneration.Add(1)
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	native, ok := e.persist.(*nativeRaftStorage)
	restorer, canRestore := e.fsm.(raftengine.SnapshotGenerationRestorer)
	if !ok || !canRestore {
		return errors.WithStack(errMVCCSnapshotGenerationRequired)
	}
	if !isSnapshotToken(rd.Snapshot.GetData()) {
		snapshot, err := e.stageInlineMVCCSnapshot(rd.Snapshot)
		if err != nil {
			return err
		}
		rd.Snapshot = snapshot
	}
	ctx := context.Background()
	// Project the committed configuration from the same accepted entry slice
	// used to construct the candidate WAL and FSM.
	changes, err := projectReceivedSnapshotConfiguration(rd, e.peers)
	if err != nil {
		return err
	}
	if final := changes.final(); final != nil && final.Index < e.currentConfigIndex() {
		return errors.New("received snapshot configuration regressed")
	}
	// The accepted snapshot can replace the applied policy even when the Raft
	// term has not changed. Retire the pre-snapshot projection before exchanging
	// the durable generations, and require re-publication after recovery sync.
	if e.recoveredAdmission != nil {
		e.invalidateAdmission()
	}
	var baseConfigurationIndex uint64
	err = e.restoreReceivedMVCCReadyOrInvalidate(ctx, native, restorer, rd, changes, &baseConfigurationIndex)
	if err != nil {
		return err
	}
	return e.finishReceivedMVCCReadyOrInvalidate(rd, changes.final())
}

func (e *Engine) restoreReceivedMVCCReadyOrInvalidate(ctx context.Context, native *nativeRaftStorage,
	restorer raftengine.SnapshotGenerationRestorer, rd etcdraft.Ready, changes receivedSnapshotChanges,
	baseConfigurationIndex *uint64,
) error {
	selected := false
	err := e.installReadySnapshotLockedWithProof(rd.Snapshot, func() error {
		return e.restoreMVCCSnapshotGeneration(ctx, native, restorer, rd, changes, baseConfigurationIndex, &selected)
	}, baseConfigurationIndex, false)
	if err != nil && selected {
		return e.invalidateReceivedMVCCSnapshotRuntime(err)
	}
	return err
}

func (e *Engine) finishReceivedMVCCReadyOrInvalidate(rd etcdraft.Ready, configuration *receivedSnapshotConfiguration) error {
	err := e.finishReceivedMVCCReady(rd, configuration)
	if err == nil {
		return nil
	}
	return e.invalidateReceivedMVCCSnapshotRuntime(err)
}

func (e *Engine) invalidateReceivedMVCCSnapshotRuntime(err error) error {
	if invalidator, ok := e.fsm.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.Join(err, invalidator.InvalidateSnapshotRuntime())
	}
	return err
}

func (e *Engine) finishReceivedMVCCReady(rd etcdraft.Ready, configuration *receivedSnapshotConfiguration) error {
	if err := e.applyReadyEntries(rd.Entries); err != nil {
		return err
	}
	if err := e.applyReadyHardState(rd.HardState); err != nil {
		return err
	}
	if err := e.restoreReceivedVolatileTail(rd); err != nil {
		return err
	}
	e.applied = rd.GetCommit()
	if err := e.publishReceivedConfiguration(configuration); err != nil {
		return err
	}
	raw, err := e.rebuildSnapshotRawNode(rd.Snapshot, configuration)
	if err != nil {
		return err
	}
	if err := syncStartupRecovery(e.persist, e.fsm, e.dataDir); err != nil {
		return err
	}
	if err := e.refreshMVCCSenderCutoverAfterSnapshot(context.Background()); err != nil {
		return err
	}
	if err := e.reconcilePendingConfChangeFenceAt(e.applied); err != nil {
		return err
	}
	return e.publishReceivedMVCCNode(raw)
}

func (e *Engine) publishReceivedMVCCNode(raw *etcdraft.RawNode) error {
	// No Ready or storage responses from the old RawNode are advanced.
	e.rawNode = raw
	if e.storagePipeline == nil {
		e.releaseProtectedReceivedFSMSnapshotsUpToLocked(e.applied)
	}
	e.mvccPeerView.Store(nil)
	e.mvccPeerApplied = nil
	// Refresh can invalidate the old leadership/configuration projection.
	// Reconcile afterwards so that it cannot suspend the new generation.
	e.refreshStatus()
	if e.recoveredAdmission != nil {
		if err := e.reconcileIdentityAdmission(); err != nil {
			return err
		}
	}
	e.appliedIndex.Store(e.applied)
	e.awaitingMVCCLearner.Store(nil)
	e.snapshotRestoring.Store(false)
	e.refreshStatus()
	return nil
}

func (e *Engine) restoreReceivedVolatileTail(rd etcdraft.Ready) error {
	for _, entry := range receivedCommittedTail(rd) {
		if entry.GetType() == raftpb.EntryNormal {
			if receipt := executeNormalApply(e.prepareNormalApply(*entry, true)); receipt.err != nil {
				return receipt.err
			}
		}
	}
	return nil
}

func (e *Engine) rebuildSnapshotRawNode(snapshot *raftpb.Snapshot, config *receivedSnapshotConfiguration) (*etcdraft.RawNode, error) {
	cfg := e.snapshotRawConfig
	cfg.receivedConfiguration = config
	p := e.storagePipeline
	if p == nil {
		return newRawNode(cfg, e.storage, e.applied)
	}
	if err := e.resetPipelineSnapshotConfiguration(snapshot); err != nil {
		return nil, err
	}
	if config != nil {
		if err := e.recordPipelineReceivedConfiguration(config); err != nil {
			return nil, err
		}
	}
	p.snapshotView.publish(snapshot, true)
	cfg.asyncSnapshotView = p.snapshotView
	raw, err := newStorageRawNode(cfg, e.storage, e.applied)
	if err != nil {
		return nil, err
	}
	// Both worker queues have drained, including all local responses. The
	// next actor submission transfers these new cursors to the apply worker.
	p.applyCursor, p.receivedApplyFloor = e.applied, e.applied
	p.publishedSnapshotFloor = e.applied
	p.configurationEpoch.Add(1)
	p.ledger.releaseEpoch()
	e.failPending(raftengine.ErrLeadershipLost)
	return raw, nil
}

func (e *Engine) restoreMVCCSnapshotGeneration(ctx context.Context, native *nativeRaftStorage,
	restorer raftengine.SnapshotGenerationRestorer, rd etcdraft.Ready, changes receivedSnapshotChanges,
	baseConfigurationIndex *uint64, generationSelected *bool,
) (err error) {
	request, err := e.expectedLearnerInstall(ctx, rd.Snapshot, changes)
	if err != nil {
		return err
	}
	peers, err := snapshotPeerInventory(e.peers, rd.Snapshot.GetMetadata().GetConfState())
	if err != nil {
		return err
	}
	stamp, err := native.prepareReceivedSnapshot(ctx, rd, peers, changes.final(), request)
	if err != nil {
		return err
	}
	reader, err := openBaselineSnapshotPayload(e.dataDir, rd.Snapshot)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	complete := func() error {
		return native.reopenReceivedWAL(ctx, e.recoveredIdentity)
	}
	if err := e.restoreReceivedSnapshotCandidate(reader, restorer, rd, changes, request, stamp, native.bindReceivedSnapshotEncryption,
		baseConfigurationIndex, complete); err != nil {
		return errors.WithStack(err)
	}
	*generationSelected = true
	if *baseConfigurationIndex == 0 && e.recoveredAdmission != nil {
		*baseConfigurationIndex, err = e.provenSnapshotConfigurationIndex(snapshotIndex(rd.Snapshot))
		if err != nil {
			return err
		}
	}
	selected := *rd.Snapshot
	if final := changes.final(); final != nil {
		selected.Metadata = &raftpb.SnapshotMetadata{Index: proto.Uint64(rd.GetCommit()), ConfState: final.State}
	} else {
		// Without a verified configuration in the tail, retain the normal
		// monotonic check against the receiver's current configuration.
		*baseConfigurationIndex = 0
	}
	return errors.Wrap(recoverNamespaceConfiguration(e.fsm, selected), "recover received snapshot configuration")
}

func (e *Engine) restoreReceivedSnapshotCandidate(r io.Reader, base raftengine.SnapshotGenerationRestorer, rd etcdraft.Ready,
	changes receivedSnapshotChanges, request *raftengine.LearnerSnapshotRequest, stamp []byte,
	bindEncryption func([]byte, *encryption.PreparedSnapshotEncryption) ([]byte, error), baseConfigurationIndex *uint64,
	complete func() error,
) error {
	index, commit := snapshotIndex(rd.Snapshot), rd.GetCommit()
	waiting := e.awaitingMVCCLearner.Load()
	if index == commit && waiting == nil && request == nil && !e.hasAuthenticatedMVCCActivation() {
		return errors.WithStack(base.RestoreRaftSnapshotGeneration(r, index, stamp, complete))
	}
	withTail, ok := base.(raftengine.SnapshotGenerationTailRestorer)
	if !ok {
		return errors.New("FSM cannot apply a committed tail in a snapshot candidate")
	}
	err := withTail.RestoreRaftSnapshotGenerationTail(r, index, commit, stamp, func(candidate StateMachine) error {
		if encrypted, ok := candidate.(interface {
			BindSnapshotCandidateEncryption(func(*encryption.PreparedSnapshotEncryption) ([]byte, error))
		}); ok {
			encrypted.BindSnapshotCandidateEncryption(func(prepared *encryption.PreparedSnapshotEncryption) ([]byte, error) {
				return bindEncryption(stamp, prepared)
			})
		}
		return e.verifyAndApplyReceivedCandidate(candidate, rd, changes, waiting, request, baseConfigurationIndex)
	}, complete)
	return errors.WithStack(err)
}

func (e *Engine) verifyAndApplyReceivedCandidate(candidate StateMachine, rd etcdraft.Ready,
	changes receivedSnapshotChanges, waiting *mvccWaitingLearner, request *raftengine.LearnerSnapshotRequest, baseConfigurationIndex *uint64,
) error {
	index, commit := snapshotIndex(rd.Snapshot), rd.GetCommit()
	if waiting != nil {
		native := candidateNativeConfiguration(candidate, rd.Snapshot.GetMetadata().GetConfState(), e.peers)
		if err := waiting.verifyCandidate(candidate, index, native); err != nil {
			return err
		}
	}
	if err := verifyReceivedLearnerParticipation(candidate, request); err != nil {
		return err
	}
	if err := e.applyReceivedCandidateTail(candidate, rd, changes, baseConfigurationIndex); err != nil {
		return err
	}
	if err := e.verifyReceivedCandidateMVCCActivation(candidate); err != nil {
		return err
	}
	if commit == index {
		return nil
	}
	return e.verifyReceivedCandidateAtCommit(candidate, rd, changes, waiting, request)
}

func (e *Engine) hasAuthenticatedMVCCActivation() bool {
	native, ok := e.persist.(*nativeRaftStorage)
	return ok && native.mvccJournal != nil && native.mvccJournal.certificate.receipt.Activation.Index != 0
}

func (e *Engine) verifyReceivedCandidateMVCCActivation(candidate StateMachine) error {
	if !e.hasAuthenticatedMVCCActivation() {
		return nil
	}
	native, ok := e.persist.(*nativeRaftStorage)
	if !ok {
		return errors.New("authenticated MVCC snapshot requires native Raft storage")
	}
	reader, ok := candidate.(interface {
		MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error)
	})
	if !ok {
		return errors.New("received MVCC snapshot cannot expose its activation")
	}
	activation, present, err := reader.MVCCSnapshotActivation()
	if err != nil {
		return errors.WithStack(err)
	}
	receipt := native.mvccJournal.certificate.receipt
	if !present || !matchesReceivedMVCCActivation(activation, receipt) {
		return errors.New("received MVCC snapshot activation differs from authenticated Raft receipt")
	}
	return nil
}

func matchesReceivedMVCCActivation(activation raftengine.MVCCActivationIdentity, receipt mvccWALRecoveryReceipt) bool {
	return activation.Group == receipt.Binding.Group && activation.Lineage == receipt.Binding.Lineage &&
		activation.Index == receipt.Activation.Index && activation.Term == receipt.Activation.Term &&
		activation.Digest == receipt.Activation.Digest
}

func (e *Engine) verifyReceivedCandidateAtCommit(candidate StateMachine, rd etcdraft.Ready,
	changes receivedSnapshotChanges, waiting *mvccWaitingLearner, request *raftengine.LearnerSnapshotRequest,
) error {
	if err := verifyReceivedLearnerParticipation(candidate, request); err != nil {
		return err
	}
	if waiting == nil || waiting.protected.PolicyActivationIndex == 0 {
		return nil
	}
	conf, peers := rd.Snapshot.GetMetadata().GetConfState(), e.peers
	if latest := changes.final(); latest != nil {
		conf, peers = latest.State, makeSnapshotPeerMap(latest.Peers)
	}
	return waiting.verifyCandidate(candidate, rd.GetCommit(), candidateNativeConfiguration(candidate, conf, peers))
}

func receivedCommittedTail(rd etcdraft.Ready) []*raftpb.Entry {
	return rd.Entries[:rd.GetCommit()-snapshotIndex(rd.Snapshot)]
}

func (e *Engine) applyReceivedCandidateTail(candidate StateMachine, rd etcdraft.Ready, changes receivedSnapshotChanges,
	baseConfigurationIndex *uint64,
) error {
	if err := recoverNamespaceConfiguration(candidate, *rd.Snapshot); err != nil {
		return err
	}
	conf := candidateNativeConfiguration(candidate, rd.Snapshot.GetMetadata().GetConfState(), e.peers)
	if err := e.validateReceivedBaseConfiguration(conf, snapshotIndex(rd.Snapshot)); err != nil {
		return err
	}
	*baseConfigurationIndex = conf.Index
	for _, entry := range receivedCommittedTail(rd) {
		if change := changes[entry.GetIndex()]; change != nil {
			next := candidateNativeConfiguration(candidate, change.State, makeSnapshotPeerMap(change.Peers))
			next.Index = change.Index
			err := e.applyReceivedCandidateConfiguration(candidate, *entry, conf, next)
			if err != nil {
				return err
			}
			conf = next
			continue
		}
		input := e.prepareNormalApply(*entry, false)
		input.fsm, input.nativeConfig, input.beforeApply = candidate, &conf, nil
		if receipt := executeNormalApply(input); receipt.err != nil {
			return receipt.err
		}
	}
	return nil
}

func (e *Engine) validateReceivedBaseConfiguration(conf raftengine.NativeConfiguration, snapshotIndex uint64) error {
	// A newly enrolled learner can have a WAL identity before a protected
	// membership policy exists. Its initial snapshot is authenticated by the
	// enrollment request, but it has no configuration epoch to carry yet.
	if e.unprotectedWaitingLearner() {
		return nil
	}
	if e.UsesProtectedMembership() && (conf.Index == 0 || conf.Index > snapshotIndex ||
		conf.Index < e.currentConfigIndex()) {
		return errors.New("received snapshot has no protected base configuration proof")
	}
	return nil
}

func (e *Engine) unprotectedWaitingLearner() bool {
	waiting := e.awaitingMVCCLearner.Load()
	return waiting != nil && waiting.protected.PolicyActivationIndex == 0
}

func (e *Engine) applyReceivedCandidateConfiguration(candidate StateMachine, entry raftpb.Entry,
	before, after raftengine.NativeConfiguration,
) error {
	if e.UsesProtectedMembership() && !e.unprotectedWaitingLearner() {
		contextBytes, nodeID, ok := protectedLearnerEntryContextAndNode(&entry)
		if !ok {
			return raftengine.ErrNativeAdmissionDenied
		}
		change, err := raftbootstrap.ParseMembershipChangeContext(contextBytes)
		if err != nil || !validProtectedLearnerChange(change, nodeID) ||
			!protectedLearnerEntryMatchesChange(&entry, change) {
			return errors.Join(raftengine.ErrNativeAdmissionDenied, err)
		}
		fsm, ok := candidate.(raftengine.ProtectedLearnerMembershipFSM)
		if !ok {
			return raftengine.ErrNativeAdmissionDenied
		}
		identity := raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), entry.GetData())
		return errors.WithStack(fsm.ApplyProtectedLearnerAdd(context.Background(), identity, change, before, after))
	}
	return e.recordReceivedMVCCConfiguration(candidate, entry, before, after)
}

func (e *Engine) recordReceivedMVCCConfiguration(candidate StateMachine, entry raftpb.Entry, before, after raftengine.NativeConfiguration) error {
	clear := (&Engine{fsm: candidate}).deliverApplyIdentity(entry, entry.GetData())
	defer clear()
	var promotion *raftengine.MVCCLearnerPromotionTransition
	if e.peerMVCCAuth != nil && !e.UsesProtectedMembership() {
		promotion = mvccPromotionTransition(&before, after)
		if promotion != nil && !isMVCCPromotionEntry(&entry, promotion.Peer) {
			promotion = nil
		}
	}
	return recordNamespaceConfigurationWithPromotion(candidate, after.Index, raftpb.ConfState{
		Voters: after.Voters, VotersOutgoing: after.VotersOutgoing, Learners: after.Learners,
		LearnersNext: after.LearnersNext, AutoLeave: &after.AutoLeave,
	}, promotion)
}

func candidateNativeConfiguration(fsm StateMachine, conf *raftpb.ConfState, peers map[uint64]Peer) raftengine.NativeConfiguration {
	native := raftengine.NativeConfiguration{
		Voters: conf.GetVoters(), VotersOutgoing: conf.GetVotersOutgoing(), Learners: conf.GetLearners(),
		LearnersNext: conf.GetLearnersNext(), AutoLeave: conf.GetAutoLeave(),
	}
	if reader, ok := fsm.(raftengine.AppliedConfigurationAware); ok {
		native.Index = reader.AppliedConfigurationIndex()
	}
	for _, id := range namespaceApplyMembers(confStateValue(conf)) {
		native.Members = append(native.Members, raftengine.NativeConfigurationMember{ID: id, Address: peers[id].Address})
	}
	return native
}

func (e *Engine) stageInlineMVCCSnapshot(snapshot *raftpb.Snapshot) (*raftpb.Snapshot, error) {
	index := snapshotIndex(snapshot)
	crc, err := writeFSMSnapshotFile(mvccInlineSnapshot{bytes.NewReader(snapshot.GetData())}, e.fsmSnapDir, index)
	if err != nil {
		return nil, err
	}
	normalized := &raftpb.Snapshot{Metadata: proto.CloneOf(snapshot.GetMetadata()), Data: encodeSnapshotToken(index, crc)}
	return normalized, nil
}

type mvccInlineSnapshot struct{ io.WriterTo }

func (mvccInlineSnapshot) Close() error { return nil }

// This record travels with the candidate FSM. Only the record inside the
// canonical FSM directory selects a WAL. A staged record never authorizes
// either a canonical WAL write or an applied-index change.
type mvccSnapshotGeneration struct {
	Previous       mvccWALRecoveryReceipt
	Next           mvccWALRecoveryReceipt
	Tag            [sha256.Size]byte
	SnapshotPeers  []Peer                                 `json:",omitempty"`
	Configuration  *receivedSnapshotConfiguration         `json:",omitempty"`
	LearnerInstall *raftengine.LearnerSnapshotCompletion  `json:",omitempty"`
	Encryption     *encryption.PreparedSnapshotEncryption `json:",omitempty"`
}

func (g mvccSnapshotGeneration) tag(key [sha256.Size]byte) ([sha256.Size]byte, error) {
	g.Tag = [sha256.Size]byte{}
	body, err := json.Marshal(g)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte("elastickv/mvcc/received-snapshot-generation/v1\x00"))
	_, _ = mac.Write(body)
	return [sha256.Size]byte(mac.Sum(nil)), nil
}

func (g mvccSnapshotGeneration) authenticate(c mvccStartupCertificate) error {
	tag, err := g.tag(c.key)
	if err != nil {
		return err
	}
	if !hmac.Equal(tag[:], g.Tag[:]) || !g.validExchangeBoundary() {
		return errors.New("invalid authenticated snapshot generation exchange")
	}
	for _, receipt := range []mvccWALRecoveryReceipt{g.Previous, g.Next} {
		if !receipt.matchesEnrollment(c.receipt) {
			return errors.New("snapshot exchange changed the independently provisioned WAL admission")
		}
		binding := c.binding
		binding.Generation = receipt.Binding.Generation
		if err := receipt.verify(c.keyID, c.key, binding, c.receipt.Activation, receipt.Boundary); err != nil {
			return err
		}
	}
	return g.verifySnapshotGenerationContents()
}

func (g mvccSnapshotGeneration) verifySnapshotGenerationContents() error {
	if g.LearnerInstall != nil && !g.validLearnerInstall() {
		return errors.New("learner install differs from the authenticated snapshot generation")
	}
	if g.Encryption != nil {
		if err := g.Encryption.Validate(g.Next.Boundary.SnapshotIndex, g.Next.Boundary.Commit); err != nil {
			return errors.WithStack(err)
		}
	}
	if g.Configuration != nil {
		return g.Configuration.validate(g.Next.Boundary.SnapshotIndex, g.Next.Boundary.Commit)
	}
	return nil
}

func (g mvccSnapshotGeneration) validExchangeBoundary() bool {
	return g.Next.Sequence == 0 && g.Next.PreparedTag == [32]byte{} &&
		g.Previous.Binding.Generation != g.Next.Binding.Generation &&
		g.Next.Boundary.SnapshotIndex > g.Previous.Boundary.Commit &&
		g.Next.Boundary.SnapshotIndex <= g.Next.Boundary.Commit
}

func (s *nativeRaftStorage) prepareReceivedSnapshot(ctx context.Context, rd etcdraft.Ready,
	peers []Peer, config *receivedSnapshotConfiguration, request *raftengine.LearnerSnapshotRequest,
) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.mvccJournal
	if j.pending {
		return nil, errors.New("WAL journal has an unresolved preparation")
	}
	if err := validateMVCCReceivedReady(j.current.Boundary, rd); err != nil {
		return nil, err
	}
	if err := j.loadCurrentWAL(ctx); err != nil {
		return nil, err
	}
	if err := s.persistRaftSnapshotFile(rd.Snapshot); err != nil {
		return nil, err
	}
	observed, err := j.stageReceivedWAL(ctx, rd)
	if err != nil {
		return nil, err
	}
	return j.sealSnapshotGeneration(observed, peers, config, request)
}

func (j *mvccWALJournal) sealSnapshotGeneration(observed mvccWALRecoveryBoundary, peers []Peer,
	config *receivedSnapshotConfiguration, request *raftengine.LearnerSnapshotRequest,
) ([]byte, error) {
	var err error
	g := mvccSnapshotGeneration{Previous: j.current, Next: j.current, SnapshotPeers: peers, Configuration: config}
	g.Next.Sequence, g.Next.PreparedTag, g.Next.Boundary = 0, [32]byte{}, observed
	if _, err := rand.Read(g.Next.Binding.Generation[:]); err != nil {
		return nil, errors.WithStack(err)
	}
	g.Next.Tag, err = g.Next.tag(j.certificate.key)
	if err != nil {
		return nil, err
	}
	if request != nil {
		g.LearnerInstall = g.learnerInstallFor(*request, j.received)
	}
	return j.encodeSnapshotGeneration(g)
}

func (j *mvccWALJournal) encodeSnapshotGeneration(g mvccSnapshotGeneration) ([]byte, error) {
	var err error
	g.Tag, err = g.tag(j.certificate.key)
	if err != nil {
		return nil, err
	}
	if err := g.authenticate(j.certificate); err != nil {
		return nil, err
	}
	body, err := json.Marshal(g)
	if len(body) > maxMVCCWALJournalBytes {
		return nil, errors.New("snapshot generation record exceeds size limit")
	}
	return body, errors.WithStack(err)
}

func validateMVCCReceivedReady(before mvccWALRecoveryBoundary, rd etcdraft.Ready) error {
	index := snapshotIndex(rd.Snapshot)
	term := rd.Snapshot.GetMetadata().GetTerm()
	if !validMVCCSnapshotBoundary(before, rd, index, term) {
		return errors.New("received snapshot requires a fixed HardState at or above the accepted snapshot index and a durable payload")
	}
	if rd.GetTerm() == before.Term && before.Vote != 0 && rd.GetVote() != before.Vote {
		return errors.New("received snapshot regresses the recorded vote")
	}
	for _, entry := range rd.Entries {
		if entry.GetTerm() < term || entry.GetTerm() > rd.GetTerm() {
			return errors.New("received snapshot tail term is outside its accepted Raft term range")
		}
		term = entry.GetTerm()
	}
	return validateWALReplayBoundary(index, rd.GetCommit(), rd.Entries)
}

func validMVCCSnapshotBoundary(before mvccWALRecoveryBoundary, rd etcdraft.Ready, index, term uint64) bool {
	return index > before.Commit && term != 0 && rd.GetCommit() >= index &&
		rd.GetTerm() >= term && rd.GetTerm() >= before.Term &&
		rd.Snapshot.GetMetadata().GetConfState() != nil && isSnapshotToken(rd.Snapshot.GetData())
}

func (j *mvccWALJournal) stageReceivedWAL(ctx context.Context, rd etcdraft.Ready) (mvccWALRecoveryBoundary, error) {
	walDir := filepath.Join(j.dir, walDirName)
	source, err := readActiveMVCCWAL(walDir, j.current.Boundary.FirstSegment)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	expected, err := expectedReceivedWAL(ctx, j.dir, source.metadata, rd)
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	stage := filepath.Join(j.dir, mvccReceivedWALDir)
	if _, err := os.Lstat(stage); !os.IsNotExist(err) {
		return mvccWALRecoveryBoundary{}, errors.Join(errors.New("an unresolved received WAL exists"), err)
	}
	if err := writeReceivedWAL(stage, source.metadata, rd); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	if err := syncDir(j.dir); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	observed, _, err := readMVCCWALAt(ctx, j.dir, stage)
	if err != nil {
		return observed, err
	}
	if observed.logical() != expected {
		return observed, errors.New("received WAL differs from the accepted Raft input")
	}
	return observed, nil
}

func expectedReceivedWAL(ctx context.Context, dir string, metadata []byte, rd etcdraft.Ready) (mvccWALRecoveryBoundary, error) {
	index := snapshotIndex(rd.Snapshot)
	expected := mvccWALRecoveryBoundary{
		SnapshotIndex: index, SnapshotTerm: rd.Snapshot.GetMetadata().GetTerm(),
		Commit: rd.GetCommit(), Term: rd.GetTerm(), Vote: rd.GetVote(), Last: index,
	}
	var err error
	expected.BaseDigest, err = digestMVCCWALBase(ctx, dir, metadata, rd.Snapshot)
	if err != nil {
		return expected, err
	}
	expected.HardStateDigest, err = digestMVCCWALHardState(rd.HardState)
	if err != nil {
		return expected, err
	}
	return expected, expected.hashEntries(ctx, rd.Entries)
}

func writeReceivedWAL(stage string, metadata []byte, rd etcdraft.Ready) (err error) {
	w, err := wal.Create(zap.NewNop(), stage, metadata)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	if err := w.SaveSnapshot(raftSnapshotMarker(rd.Snapshot)); err != nil {
		return errors.WithStack(err)
	}
	if err := w.Save(rd.HardState, rd.Entries); err != nil {
		return errors.WithStack(err)
	}
	if err := w.Sync(); err != nil {
		return errors.WithStack(err)
	}
	return syncDir(stage)
}

// recoverReceivedSnapshot resolves the two WAL names using the generation
// inside the already-exchanged FSM directory. This runs with the group locked,
// and with the old WAL writer closed.
func (j *mvccWALJournal) recoverReceivedSnapshot(ctx context.Context) (mvccWALRecoveryBinding, error) {
	binding := j.certificate.binding
	var g mvccSnapshotGeneration
	err := readMVCCWALJournalRecord(filepath.Join(j.dir, "fsm.db"), atomicdir.SnapshotGenerationFile, &g)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return binding, nil
	}
	if err != nil {
		return binding, err
	}
	if err := g.authenticate(j.certificate); err != nil {
		return binding, err
	}
	var current mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current); err != nil {
		return binding, err
	}
	if current.Binding == g.Next.Binding {
		j.received = &g
		return g.Next.Binding, nil
	}
	if current != g.Previous {
		return binding, errors.New("FSM snapshot generation does not extend the current WAL receipt")
	}
	if err := j.publishReceivedWAL(ctx, g.Next); err != nil {
		return binding, err
	}
	j.received = &g
	return g.Next.Binding, nil
}

func (j *mvccWALJournal) publishReceivedWAL(ctx context.Context, next mvccWALRecoveryReceipt) error {
	if err := syncDir(j.dir); err != nil {
		return err
	}
	canonical := filepath.Join(j.dir, walDirName)
	active, _, err := readMVCCWALAt(ctx, j.dir, canonical)
	if err != nil || active != next.Boundary {
		stage := filepath.Join(j.dir, mvccReceivedWALDir)
		candidate, _, stageErr := readMVCCWALAt(ctx, j.dir, stage)
		if stageErr != nil || candidate != next.Boundary {
			return errors.Join(errors.New("selected FSM has no authenticated WAL generation"), err, stageErr)
		}
		if err := atomicdir.Exchange(canonical, stage); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := syncDir(j.dir); err != nil {
		return err
	}
	active, _, err = readMVCCWALAt(ctx, j.dir, canonical)
	if err != nil || active != next.Boundary {
		return errors.Join(errors.New("published WAL differs from the selected FSM generation"), err)
	}
	return writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, next)
}

func (s *nativeRaftStorage) reopenReceivedWAL(ctx context.Context, identity *WALIdentity) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.Storage.Close(); err != nil {
		return errors.WithStack(err)
	}
	s.Storage, s.w = nil, nil
	j := s.mvccJournal
	if err := j.recover(ctx, identity); err != nil {
		return err
	}
	b := j.current.Boundary
	start := walpb.Snapshot{Index: proto.Uint64(b.SnapshotIndex), Term: proto.Uint64(b.SnapshotTerm)}
	w, _, _, err := openAndReadWAL(s.logger, filepath.Join(j.dir, walDirName), start, identity)
	if err != nil {
		return err
	}
	s.w = w
	s.Storage = etcdstorage.NewStorage(s.logger, w, snap.New(s.logger, s.snapDir))
	return nil
}

// The authenticated directory exchange already installed this FSM. Restore
// the process-local state from the verified snapshot header and let startup
// replay only the remaining committed entries.
func recoverSelectedMVCCSnapshot(fsm StateMachine, selected *walRestoreState, commit uint64,
	fsmSnapDir string, boundary mvccWALRecoveryBoundary,
) (uint64, error) {
	snap := &selected.snapshot
	index := snapshotIndex(snap)
	if index != boundary.SnapshotIndex || snap.GetMetadata().GetTerm() != boundary.SnapshotTerm || commit != boundary.Commit {
		return 0, errors.New("Raft recovery did not select the authenticated snapshot boundary")
	}
	have, err := selectedMVCCAppliedIndex(fsm, index, commit)
	if err != nil {
		return 0, err
	}
	token, err := decodeSnapshotToken(snap.GetData())
	if err != nil || token.Index != index {
		return 0, errors.Join(ErrFSMSnapshotTokenInvalid, err)
	}
	if err := applyHeaderStateOnSkip(fsm, fsmSnapPath(fsmSnapDir, index), token.CRC32C); err != nil {
		return 0, err
	}
	return have, nil
}

func selectedMVCCAppliedIndex(fsm StateMachine, index, commit uint64) (uint64, error) {
	reader, ok := fsm.(raftengine.AppliedIndexReader)
	if !ok {
		return 0, errors.New("snapshot generation recovery requires the durable FSM index")
	}
	have, present, err := reader.LastAppliedIndex()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if !present || have < index || have > commit {
		return 0, errors.New("FSM applied index is outside the authenticated snapshot generation")
	}
	return have, nil
}
