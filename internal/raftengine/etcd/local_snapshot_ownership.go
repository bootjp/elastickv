package etcd

import (
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// Request copies share this identity across the queue and worker. Only the
// pending identity may be exported or closed, always under snapshotMu.
type localSnapshotCapture struct{ Snapshot }

func (e *Engine) captureLocalSnapshot() (Snapshot, error) {
	if e.fsmSnapDir == "" || e.storagePipeline != nil {
		snapshot, err := e.fsm.Snapshot()
		return snapshot, errors.WithStack(err)
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if e.snapshotCloseErr != nil {
		return nil, e.snapshotCloseErr
	}
	if e.pendingLocalSnapshot != nil {
		return nil, errors.New("local snapshot capture already pending")
	}
	capture := e.fsm.Snapshot
	if fsm, ok := e.fsm.(raftengine.OwnerSnapshotCapturer); ok {
		capture = fsm.CaptureOwnerSnapshot
	}
	snapshot, err := capture()
	if err != nil {
		return nil, err
	}
	if snapshot == nil {
		return nil, errors.New("local snapshot capture returned a nil handle")
	}
	e.pendingLocalSnapshot = &localSnapshotCapture{snapshot}
	return e.pendingLocalSnapshot, nil
}

func (e *Engine) localSnapshotExportReadyLocked(req snapshotRequest) (bool, error) {
	if capture, ok := req.snapshot.(*localSnapshotCapture); ok && capture != e.pendingLocalSnapshot {
		return false, e.snapshotCloseErr
	}
	select {
	case <-e.snapshotStopCh:
		return false, e.closeLocalSnapshotLocked(req.snapshot)
	default:
	}
	current, err := e.storage.Snapshot()
	if err != nil {
		return false, errors.Join(errors.WithStack(err), e.closeLocalSnapshotLocked(req.snapshot))
	}
	if req.index <= current.GetMetadata().GetIndex() || e.protectedReceivedFSMSnaps[req.index] > 0 {
		return false, e.closeLocalSnapshotLocked(req.snapshot)
	}
	return true, nil
}

func (e *Engine) closeLocalSnapshotLocked(snapshot Snapshot) error {
	if capture, ok := snapshot.(*localSnapshotCapture); ok {
		if capture != e.pendingLocalSnapshot {
			return e.snapshotCloseErr
		}
		e.pendingLocalSnapshot = nil
		snapshot = capture.Snapshot
		capture.Snapshot = nil
	}
	if snapshot != nil {
		if err := snapshot.Close(); err != nil {
			// A failed Close does not establish that the source can be
			// replaced. Remember it even if shutdown discards the result.
			e.snapshotCloseErr = errors.Join(e.snapshotCloseErr, err)
		}
	}
	return e.snapshotCloseErr
}

func (e *Engine) retireLocalSnapshotLocked() error {
	if e.pendingLocalSnapshot != nil {
		return e.closeLocalSnapshotLocked(e.pendingLocalSnapshot)
	}
	return e.snapshotCloseErr
}

// The Raft owner has stopped admitting requests and the worker has joined.
// Finish every close attempt. stopSnapshotWorker returns the accumulated error.
func (e *Engine) drainLocalSnapshots() {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	for len(e.snapshotReqCh) > 0 {
		req := <-e.snapshotReqCh
		_ = e.closeLocalSnapshotLocked(req.snapshot)
	}
	_ = e.retireLocalSnapshotLocked()
}

// The worker has joined before callers read this error. Its result may have
// been discarded on stop or left unread in snapshotResCh, but is still fatal.
func (e *Engine) snapshotShutdownError() error {
	if e.snapshotWorkerErr == nil {
		return e.snapshotCloseErr
	}
	if e.snapshotCloseErr == nil || errors.Is(e.snapshotWorkerErr, e.snapshotCloseErr) {
		return e.snapshotWorkerErr
	}
	return errors.Join(e.snapshotWorkerErr, e.snapshotCloseErr)
}
