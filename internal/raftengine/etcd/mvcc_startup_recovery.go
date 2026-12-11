package etcd

import (
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// validateMVCCStartupAppliedIndex runs under directory ownership immediately
// after WAL authentication. A snapshot restore could overwrite the local
// applied index, erasing evidence that the FSM is ahead of the committed cut.
func validateMVCCStartupAppliedIndex(cfg OpenConfig) error {
	var receipt mvccWALRecoveryReceipt
	switch {
	case cfg.mvccWALJournal != nil:
		receipt = cfg.mvccWALJournal.current
	case cfg.mvccStartupCertificate != nil:
		receipt = cfg.mvccStartupCertificate.receipt
	default:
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
