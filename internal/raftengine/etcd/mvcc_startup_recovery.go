package etcd

import (
	"bytes"
	"context"
	"io"
	"log/slog"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

func prepareAuthenticatedMVCCStartup(cfg OpenConfig) (func() error, error) {
	if err := recoverAuthenticatedMVCCWAL(cfg); err != nil {
		return nil, err
	}
	if err := validateMVCCStartupAppliedIndex(cfg); err != nil {
		return nil, err
	}
	if err := checkMVCCStartupReplayRecord(cfg); err != nil {
		return nil, err
	}
	return beginMVCCStartupReplay(cfg)
}

func abandonStartupReplay(cleanup func() error, guard *baselineEngineLease) {
	if cleanup != nil && !guard.transferred {
		_ = cleanup()
	}
}

func closeStartupReplay(cleanup func() error) {
	if cleanup != nil {
		if err := cleanup(); err != nil {
			slog.Error("clean up isolated MVCC startup replay", "error", err)
		}
	}
}

func cleanFailedStartupReplay(cleanup func() error, err error) error {
	if err != nil && cleanup != nil {
		return errors.Join(err, cleanup())
	}
	return err
}

// validateMVCCStartupAppliedIndex runs under directory ownership immediately
// after WAL authentication. A snapshot restore could overwrite the local
// applied index, erasing evidence that the FSM is ahead of the committed cut.
func validateMVCCStartupAppliedIndex(cfg OpenConfig) error {
	receipt := authenticatedMVCCStartupReceipt(cfg)
	if cfg.mvccWALJournal != nil && receipt.waitingLearner() {
		return verifyWaitingLearnerFSM(cfg.StateMachine, cfg.mvccWALJournal.certificate.waitingFSMEnrollmentBinding())
	}
	if receipt == nil {
		return nil
	}
	if receipt.Enrollment.Peer != 0 {
		return nil // Learner generation selection validates its own FSM.
	}
	reader, ok := cfg.StateMachine.(raftengine.AppliedIndexReader)
	if !ok {
		return nil // The applied-index reader is optional for FSM wrappers.
	}
	have, present, err := reader.LastAppliedIndex()
	if err != nil {
		return errors.Wrap(err, "read FSM applied index before authenticated MVCC recovery")
	}
	if present && have > receipt.Boundary.Commit {
		return errors.WithStack(errors.Newf("FSM applied index is ahead of the authenticated WAL commit (applied=%d commit=%d)", have, receipt.Boundary.Commit))
	}
	return nil
}

func verifyWaitingLearnerFSM(fsm StateMachine, binding [32]byte) error {
	verify, ok := fsm.(interface{ VerifyMVCCWaitingFSM([32]byte) error })
	if !ok {
		return errors.New("waiting learner has no FSM enrollment verifier")
	}
	return errors.WithStack(verify.VerifyMVCCWaitingFSM(binding))
}

// Begin before the selected snapshot can overwrite the canonical v1 base.
// openDiskState applies the existing rewind or token-skip policy to the
// checkpoint, while both owners continue to use their ordered replay paths.
func beginMVCCStartupReplay(cfg OpenConfig) (func() error, error) {
	receipt := authenticatedMVCCStartupReceipt(cfg)
	if receipt == nil || receipt.Enrollment.Peer != 0 || receipt.Boundary.Commit <= receipt.Activation.Index ||
		receipt.Boundary.SnapshotIndex >= receipt.Activation.Index {
		return nil, nil
	}
	base, required, err := preActivationStartupBase(cfg.StateMachine, *receipt)
	if err != nil || !required {
		return nil, err
	}
	ready, err := startupReplayHasStableEncryption(cfg, base, receipt.Boundary.Commit)
	if err != nil || !ready {
		return nil, err
	}
	return startIsolatedMVCCReplay(cfg.StateMachine, receipt.Activation)
}

func preActivationStartupBase(fsm StateMachine, receipt mvccWALRecoveryReceipt) (uint64, bool, error) {
	reader, ok := fsm.(raftengine.AppliedIndexReader)
	if !ok {
		return 0, false, errors.New("authenticated MVCC startup cannot read the local FSM base")
	}
	have, present, err := reader.LastAppliedIndex()
	if err != nil || have >= receipt.Activation.Index {
		return 0, false, errors.WithStack(err)
	}
	snapshot := receipt.Boundary.SnapshotIndex
	if !present && snapshot == 0 {
		return 0, false, errors.New("authenticated MVCC startup has no durable FSM or snapshot base")
	}
	if snapshot != 0 {
		have = min(have, snapshot)
	}
	return have, true, nil
}

func startIsolatedMVCCReplay(fsm StateMachine, activation raftengine.AppliedEntryIdentity) (func() error, error) {
	replay, ok := fsm.(interface {
		BeginMVCCStartupReplay(raftengine.AppliedEntryIdentity) (func() error, error)
	})
	if !ok {
		return nil, errors.New("authenticated MVCC startup cannot isolate the local FSM base")
	}
	cleanup, err := replay.BeginMVCCStartupReplay(activation)
	return cleanup, errors.WithStack(err)
}

// The isolated store can reseal data using a recovered DEK. Replaying an
// encryption control requires the existing startup path, which can update
// the registry and sidecar before the following entry is decoded.
func startupReplayHasStableEncryption(cfg OpenConfig, base, commit uint64) (bool, error) {
	entries, err := startupReplayWAL(cfg)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.GetIndex() <= base || entry.GetIndex() > commit || !entryTypeIsNormal(entry) {
			continue
		}
		if startupReplayNeedsEncryptionControls(entry, cfg) {
			return false, nil
		}
	}
	return true, nil
}

func startupReplayNeedsEncryptionControls(entry *raftpb.Entry, cfg OpenConfig) bool {
	payload, ok, err := coldStartNormalPayload(entry, cfg)
	return err != nil || (ok && isMVCCStartupEncryptionControl(payload))
}

func startupReplayWAL(cfg OpenConfig) ([]*raftpb.Entry, error) {
	if cfg.mvccWALJournal != nil {
		return cfg.mvccWALJournal.log, nil
	}
	_, entries, err := readMVCCWALRecoveryBoundary(context.Background(), cfg.DataDir)
	return entries, err
}

func isMVCCStartupEncryptionControl(payload []byte) bool {
	return len(payload) != 0 && payload[0] >= fsmwire.OpEncryptionMin && payload[0] <= fsmwire.OpEncryptionMax &&
		!raftengine.IsFixedCASDataFrame(payload) && !raftengine.IsGenerationOnePhaseFrame(payload) &&
		!raftengine.IsRouteScopedMigrationActivationFrame(payload) && !raftengine.IsMigrationDrainPublicationFrame(payload)
}

func authenticatedMVCCStartupReceipt(cfg OpenConfig) *mvccWALRecoveryReceipt {
	if cfg.mvccWALJournal != nil {
		return &cfg.mvccWALJournal.current
	}
	if cfg.mvccStartupCertificate != nil {
		return &cfg.mvccStartupCertificate.receipt
	}
	return nil
}

func requiresStartupReplay(fsm StateMachine) bool {
	replay, ok := fsm.(interface{ MVCCStartupReplayActive() bool })
	return ok && replay.MVCCStartupReplayActive()
}

func isMigratedInlineSnapshot(snapshot *raftpb.Snapshot, receipt *mvccWALRecoveryReceipt) bool {
	return receipt != nil && receipt.Enrollment.Peer == 0 && len(snapshot.GetData()) != 0 &&
		!isSnapshotToken(snapshot.GetData()) && snapshotIndex(snapshot) == receipt.Boundary.SnapshotIndex
}

// The authenticated WAL receipt covers the entire inline snapshot body.
// After conversion, an older inline base contributes only its runtime header.
func recoverMigratedInlineSnapshotHeader(fsm StateMachine, snapshot raftpb.Snapshot, commit uint64, receipt *mvccWALRecoveryReceipt) (uint64, error) {
	if !isMigratedInlineSnapshot(&snapshot, receipt) {
		return 0, nil
	}
	reuse, ok := fsm.(interface {
		CanReuseAuthenticatedInlineBase(raftengine.AppliedEntryIdentity, uint64) (bool, error)
	})
	if !ok {
		return 0, nil
	}
	allowed, err := reuse.CanReuseAuthenticatedInlineBase(receipt.Activation, commit)
	if err != nil || !allowed {
		return 0, errors.WithStack(err)
	}
	header, ok := fsm.(interface {
		RestoreSnapshotHeader(io.Reader) error
		raftengine.AppliedIndexReader
	})
	if !ok {
		return 0, errors.New("migrated FSM cannot recover the authenticated inline snapshot header")
	}
	index, _, err := header.LastAppliedIndex()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(snapshot.Data) == 0 {
		return index, nil
	}
	return index, errors.WithStack(header.RestoreSnapshotHeader(bytes.NewReader(snapshot.Data)))
}

// A configuration applied on the startup candidate can advance the local
// peer inventory only after the recovered FSM and WAL have been synced.
func (e *Engine) stageStartupReplayPeers(plan configApplyPlan) bool {
	if e.startupReplayCleanup == nil {
		return false
	}
	if plan.index > e.persistedPeersIndex {
		e.startupReplayPeers = &plan
	}
	return true
}

func publishStartupReplayPeers(dir string, plan *configApplyPlan) error {
	if plan == nil {
		return nil
	}
	return errors.Wrap(writeCurrentPersistedPeers(dir, plan.index, plan.peers), "publish recovered peer inventory")
}

func (e *Engine) finishStartupReplayPeers() {
	if e.startupReplayPeers != nil {
		e.persistedPeersIndex = e.startupReplayPeers.index
		e.startupReplayPeers = nil
	}
	e.startupReplayCleanup = nil
}

func checkMVCCStartupReplayRecord(cfg OpenConfig) error {
	receipt := authenticatedMVCCStartupReceipt(cfg)
	check, ok := cfg.StateMachine.(interface {
		CheckRaftMVCCStartupReplay(context.Context, uint64, [16]byte, raftengine.AppliedEntryIdentity, uint64, [32]byte) error
	})
	if !ok || receipt == nil || receipt.Enrollment.Peer != 0 {
		return nil
	}
	return errors.Wrap(check.CheckRaftMVCCStartupReplay(context.Background(), receipt.Binding.Group,
		receipt.Binding.Lineage, receipt.Activation, receipt.Boundary.Commit, receipt.Tag), "verify MVCC startup replay record")
}

func finishStartupReplayPublication(fsm StateMachine, dir string, peers *configApplyPlan) error {
	if err := publishStartupReplayPeers(dir, peers); err != nil {
		return err
	}
	if commit, ok := fsm.(interface{ CommitRaftMVCCStartupReplay() error }); ok {
		return errors.Wrap(commit.CommitRaftMVCCStartupReplay(), "commit MVCC startup replay publication")
	}
	return nil
}
