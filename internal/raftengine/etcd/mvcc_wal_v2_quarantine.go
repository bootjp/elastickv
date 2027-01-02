package etcd

import (
	"context"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type walV2Quarantine struct {
	err error
}

// quarantineWALV2 latches the failure and wakes the Ready owner. The caller
// may hold the storage lock. Only the owner invokes callbacks or joins workers.
func (e *Engine) quarantineWALV2(err error) {
	if err == nil {
		return
	}
	fault := &walV2Quarantine{err: errors.Wrap(err, "MVCC WAL v2 quarantine")}
	if e.latchWALV2Fault(fault) {
		e.readinessFailed.Store(true)
		e.requestShutdown()
	}
}

func (e *Engine) walV2QuarantineError() error {
	if fault := e.walV2Fault.Load(); fault != nil {
		return fault.err
	}
	return nil
}

// The inspection timer itself may be stuck behind a writer in Sync.
// Read the monotonic deadline without touching the storage mutex.
func (e *Engine) walV2AdmissionPaused() bool {
	deadline := e.walV2Deadline.Load()
	return e.walV2Checking.Load() || (deadline != nil && time.Until(*deadline) <= 0)
}

func (e *Engine) walV2AdmissionError() error {
	if err := e.walV2QuarantineError(); err != nil {
		return err
	}
	if e.walV2AdmissionPaused() {
		return errors.WithStack(status.Error(codes.Unavailable, "MVCC WAL v2 verification in progress"))
	}
	return nil
}

func (e *Engine) checkWALV2ClientAdmission(ctx context.Context) error {
	if err := contextErr(ctx); err != nil {
		return err
	}
	if e == nil {
		return errors.WithStack(errNilEngine)
	}
	return e.walV2AdmissionError()
}

// Serialize an async fault with disk-fence retirement. This lock never
// covers callbacks, RawNode operations, storage access, or worker joins.
func (e *Engine) latchWALV2Fault(fault *walV2Quarantine) bool {
	p := e.storagePipeline
	if p == nil {
		return e.walV2Fault.CompareAndSwap(nil, fault)
	}
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if !e.walV2Fault.CompareAndSwap(nil, fault) {
		return false
	}
	_ = p.firstFailureLocked(fault.err)
	return true
}

func (e *Engine) finishWALV2Proposal(ctx context.Context, result proposalResult) (*raftengine.ProposalResult, error) {
	if result.err != nil {
		return nil, result.err
	}
	res, err := e.nativeProposalResult(ctx, result)
	if fault := e.walV2ResultError(); fault != nil {
		return nil, fault
	}
	return res, err
}

// A dispatched mutation may already have committed. A latched fault makes
// the outcome ambiguous, even without a native admission provider.
func (e *Engine) walV2ResultError() error {
	if fault := e.walV2QuarantineError(); fault != nil {
		return errors.WithStack(errors.Join(raftengine.ErrLeadershipLost, fault))
	}
	return nil
}
