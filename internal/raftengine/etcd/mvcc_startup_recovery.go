package etcd

import (
	"bytes"
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

func prepareAuthenticatedMVCCStartup(cfg OpenConfig) error {
	if err := recoverAuthenticatedMVCCWAL(cfg); err != nil {
		return err
	}
	if err := validateMVCCStartupAppliedIndex(cfg); err != nil {
		return err
	}
	return checkMVCCStartupReplayRecord(cfg)
}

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
func authenticatedMVCCStartupReceipt(cfg OpenConfig) *mvccWALRecoveryReceipt {
	if cfg.mvccWALJournal != nil {
		return &cfg.mvccWALJournal.current
	}
	if cfg.mvccStartupCertificate != nil {
		return &cfg.mvccStartupCertificate.receipt
	}
	return nil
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
