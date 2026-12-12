package etcd

import (
	"context"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.uber.org/zap"
)

// SnapshotMembers returns the membership from the pinned native checkpoint.
func (p *ReceivedSnapshotOpen) SnapshotMembers() []uint64 {
	return namespaceApplyMembers(confStateValue(p.selected.snapshot.GetMetadata().GetConfState()))
}

func (p *ReceivedSnapshotOpen) openDisk(cfg OpenConfig) (*diskState, error) {
	dir := cfg.DataDir
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	if err := p.prepareClaimedDirectories(dir, fsmDir); err != nil {
		return nil, err
	}
	s := p.selected
	if err := guardReceivedMarker(cfg.StateMachine, s.hardState.GetCommit()); err != nil {
		return nil, err
	}
	image, err := readNamespaceRecoveryImage(filepath.Join(dir, walDirName), cfg.namespaceRecovery)
	if err != nil {
		return nil, err
	}
	applied, origin, err := p.recoverSelectedFSM(cfg, image, fsmDir)
	if err != nil {
		return nil, err
	}
	if err = guardReceivedMarker(cfg.StateMachine, p.CommitIndex()); err != nil {
		return nil, err
	}
	if err := p.verifyPaths(); err != nil {
		return nil, err
	}
	disk, err := diskFromReceivedSelection(zap.NewNop(), s, filepath.Join(dir, snapDirName), applied, origin)
	s.w = nil // diskFromReceivedSelection consumes or closes the writer
	return disk, err
}

func (p *ReceivedSnapshotOpen) prepareClaimedDirectories(dir, fsmDir string) error {
	if !p.claimed {
		return errors.New("received WAL has not been claimed")
	}
	if err := p.verifyPaths(); err != nil {
		return err
	}
	if p.Pending() || p.preservedQuarantine {
		return nil
	}
	return prepareDataDirs(dir, filepath.Join(dir, snapDirName), fsmDir)
}

func (p *ReceivedSnapshotOpen) recoverSelectedFSM(cfg OpenConfig, image *baselineWALImage, fsmDir string) (uint64, bool, error) {
	p.selected.payload = p.payload
	if !p.Pending() {
		if j := cfg.mvccWALJournal; j != nil && j.current.Binding != j.certificate.binding {
			return p.selected.recoverPinnedMVCCGeneration(cfg, image, p.walMetadata, j.current.Boundary)
		}
		return recoverWALSnapshot(zap.NewNop(), p.selected, image, filepath.Join(cfg.DataDir, walDirName), fsmDir,
			cfg.StateMachine, cfg.ColdStartObserver, cfg.namespaceRecovery, nil, authenticatedMVCCStartupReceipt(cfg), p.CommitIndex())
	}
	if err := p.restoreSelectedPending(cfg, fsmDir); err != nil {
		return 0, false, err
	}
	index, handled, err := recoverVerifiedNamespace(p.selected, image, cfg.DataDir, cfg.namespaceRecovery)
	if err != nil {
		return 0, false, err
	}
	// A handled boundary has already been reconstructed by the namespace verifier.
	if handled {
		return index, false, nil
	}
	return p.SnapshotIndex(), false, nil
}

func (s *walRestoreState) recoverPinnedMVCCGeneration(cfg OpenConfig, image *baselineWALImage, walMetadata []byte, boundary mvccWALRecoveryBoundary) (uint64, bool, error) {
	if err := s.verifyPinnedMVCCBoundary(walMetadata, boundary); err != nil {
		return 0, false, err
	}
	index, handled, err := recoverVerifiedNamespace(s, image, cfg.DataDir, cfg.namespaceRecovery)
	if err != nil {
		return 0, false, err
	}
	if handled {
		return index, false, s.payload.verifyPath()
	}
	index, err = s.restorePinnedMVCCHeader(cfg.StateMachine, boundary)
	return index, false, err
}

func (s *walRestoreState) verifyPinnedMVCCBoundary(walMetadata []byte, boundary mvccWALRecoveryBoundary) error {
	if snapshotCut(&s.snapshot) != (SnapshotCut{Index: boundary.SnapshotIndex, Term: boundary.SnapshotTerm}) || s.hardState.GetCommit() != boundary.Commit {
		return errors.New("Raft recovery did not select the authenticated snapshot boundary")
	}
	base, err := digestPinnedMVCCWALBase(context.Background(), walMetadata, &s.snapshot, s.payload)
	if err != nil || base != boundary.BaseDigest {
		return errors.Join(errors.New("pinned snapshot differs from authenticated WAL base"), err)
	}
	return s.payload.verifyPath()
}

func (s *walRestoreState) restorePinnedMVCCHeader(fsm StateMachine, boundary mvccWALRecoveryBoundary) (uint64, error) {
	if _, err := snapshotTokenForMetadata(&s.snapshot); err != nil {
		return 0, err
	}
	if s.payload.file == nil {
		return 0, errors.New("authenticated snapshot generation requires a pinned file")
	}
	have, err := selectedMVCCAppliedIndex(fsm, boundary.SnapshotIndex, boundary.Commit)
	if err != nil {
		return 0, err
	}
	if err := s.payload.verifyPath(); err != nil {
		return 0, err
	}
	if err := applyVerifiedSnapshotHeader(fsm, s.payload.file, s.payload.size); err != nil {
		return 0, err
	}
	if err := s.payload.verifyPath(); err != nil {
		return 0, err
	}
	return have, nil
}

func (p *ReceivedSnapshotOpen) restoreSelectedPending(cfg OpenConfig, fsmDir string) error {
	if err := p.validatePendingConfig(cfg); err != nil {
		return err
	}
	marker, err := readExternalRestoreOrigin(cfg.DataDir)
	if err != nil {
		return err
	}
	if marker != nil {
		if err = validateNativeAfterExternalRestore(p.selected, marker, fsmDir); err != nil {
			return err
		}
	}
	if cfg.StateMachine == nil {
		return errors.New("received full restore requires FSM")
	}
	if p.restoredFSM == nil {
		if err = restoreSnapshotAt(cfg.StateMachine, p.SnapshotIndex(), p.payload.reader()); err != nil {
			return errors.Wrap(err, "full pending received restore")
		}
	}
	return guardReceivedMarker(cfg.StateMachine, p.CommitIndex())
}

func (p *ReceivedSnapshotOpen) validatePendingConfig(cfg OpenConfig) error {
	if cfg.RecoveredAdmission != nil || cfg.AdmissionChanged != nil || cfg.NativeIdentity != nil || cfg.namespaceRecovery != nil {
		if cfg.ValidateReceivedSnapshot == nil || cfg.ValidateRecovered == nil || cfg.RecoveredAdmission == nil {
			return errors.New("protected pending validation unavailable")
		}
		if err := requireReceivedMarker(cfg.StateMachine); err != nil {
			return err
		}
	}
	if cfg.ValidateReceivedSnapshot != nil {
		return errors.WithStack(cfg.ValidateReceivedSnapshot(p.Peers(), p.SnapshotCut(), p.payload.reader()))
	}
	return nil
}

func restorePinnedSnapshot(fsm StateMachine, s *walRestoreState, target uint64, obs raftengine.ColdStartObserver, logger *zap.Logger) (uint64, error) {
	index := snapshotIndex(&s.snapshot)
	if fsm == nil || index == 0 || len(s.snapshot.Data) == 0 {
		return 0, nil
	}
	p := s.payload
	if p.file == nil {
		return restoreFullPinnedSnapshot(fsm, index, p)
	}
	decision, have, err := decideSkipOutcome(fsm, index)
	if err != nil {
		return 0, err
	}
	if have > target {
		return 0, errors.Errorf("durable applied index %d exceeds recovered commit %d", have, target)
	}
	if decision == coldStartSkip {
		if err := applyVerifiedSnapshotHeader(fsm, p.file, p.size); err != nil {
			return 0, err
		}
		reportColdStart(obs, logger, decision, index, target, have)
		return have, nil
	}
	if _, err := restoreFullPinnedSnapshot(fsm, index, p); err != nil {
		return 0, errors.WithStack(err)
	}
	reportColdStart(obs, logger, decision, index, target, have)
	return index, nil
}

func restoreFullPinnedSnapshot(fsm StateMachine, index uint64, p *receivedPayload) (uint64, error) {
	if err := restoreSnapshotAt(fsm, index, p.reader()); err != nil {
		return 0, errors.WithStack(err)
	}
	return index, nil
}

// ValidateSnapshotSuffrage compares a stable received roster with the locally
// authenticated roles. A two-role inventory cannot attest a joint state.
func ValidateSnapshotSuffrage(peers []Peer, state raftbootstrap.ConfState) error {
	if len(state.VotersOutgoing) != 0 || len(state.LearnersNext) != 0 || state.AutoLeave {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "stable snapshot roster cannot attest joint configuration")
	}
	for _, peer := range peers {
		voter := slices.Contains(state.Voters, peer.NodeID)
		learner := slices.Contains(state.Learners, peer.NodeID)
		if (voter && (peer.Suffrage == SuffrageVoter || peer.Suffrage == "")) || (learner && peer.Suffrage == SuffrageLearner) {
			continue
		}
		return errors.Wrap(raftbootstrap.ErrInconsistent, "snapshot peer suffrage differs from activation configuration")
	}
	return nil
}
