package etcd

import (
	"io"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// Request copies share this identity across the queue and worker. Only the
// pending identity may be exported or closed, always under snapshotMu.
type localSnapshotCapture struct {
	Snapshot
	index     uint64
	leaseDone chan struct{}
}

func (s *localSnapshotCapture) wakePublisher() {
	if s.leaseDone != nil {
		close(s.leaseDone)
		s.leaseDone = nil
	}
}

// Return holding snapshotMu. While the owner decides an inspected Step, the
// worker may neither publish a different predecessor nor block a shutdown join.
func (e *Engine) lockLocalSnapshotPublication(capture *localSnapshotCapture) bool {
	e.snapshotMu.Lock()
	for {
		done := e.receivedStepDone
		if done == nil {
			if capture == nil || capture != e.pendingLocalSnapshot || e.protectedReceivedFSMSnaps[capture.index] == 0 {
				return true
			}
			// Keep the original capture until the stream relinquishes its
			// destination, even if the owner has not selected its Step yet.
			if capture.leaseDone == nil {
				capture.leaseDone = make(chan struct{})
			}
			done = capture.leaseDone
		}
		e.snapshotMu.Unlock()
		select {
		case <-done:
			e.snapshotMu.Lock()
		case <-e.snapshotStopCh:
			e.snapshotMu.Lock()
			return false
		}
	}
}

// The inline spool calls WriteTo and Close outside snapshotMu. Share the
// pending identity with receive and shutdown, including after dequeue.
type inlineSnapshotCapture struct {
	engine *Engine
	handle *localSnapshotCapture
	index  uint64
}

func (s *inlineSnapshotCapture) WriteTo(w io.Writer) (int64, error) {
	e := s.engine
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if s.handle == e.pendingLocalSnapshot {
		n, err := s.handle.WriteTo(w)
		return n, errors.WithStack(err)
	}
	if e.snapshotCloseErr != nil {
		return 0, e.snapshotCloseErr
	}
	current, err := installedSnapshotReference(e.publishedStorage())
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if current.metadata.GetIndex() < s.index {
		return 0, errors.New("inline snapshot retired before publication")
	}
	// The installed index also fences the subsequent inline publication.
	return 0, nil
}

func (s *inlineSnapshotCapture) Close() error {
	s.engine.snapshotMu.Lock()
	defer s.engine.snapshotMu.Unlock()
	return s.engine.closeLocalSnapshotLocked(s.handle)
}

func (e *Engine) captureLocalSnapshot(index uint64) (Snapshot, error) {
	if e.storagePipeline != nil {
		snapshot, err := captureSnapshotAt(e.fsm, index, e.fsm.Snapshot)
		return snapshot, errors.WithStack(err)
	}
	if e.fsmSnapDir == "" {
		if _, indexed := indexedOwner(e.fsm); !indexed {
			snapshot, err := e.fsm.Snapshot()
			return snapshot, errors.WithStack(err)
		}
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
	snapshot, err := captureSnapshotAt(e.fsm, index, capture)
	if err != nil {
		return nil, err
	}
	if snapshot == nil {
		return nil, errors.New("local snapshot capture returned a nil handle")
	}
	e.pendingLocalSnapshot = &localSnapshotCapture{Snapshot: snapshot, index: index}
	if e.fsmSnapDir == "" {
		return &inlineSnapshotCapture{e, e.pendingLocalSnapshot, index}, nil
	}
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
	current, err := installedSnapshotReference(e.publishedStorage())
	if err != nil {
		return false, errors.Join(errors.WithStack(err), e.closeLocalSnapshotLocked(req.snapshot))
	}
	if req.index <= current.metadata.GetIndex() || e.protectedReceivedFSMSnaps[req.index] > 0 {
		return false, e.closeLocalSnapshotLocked(req.snapshot)
	}
	return true, nil
}

func (e *Engine) closeLocalSnapshotLocked(snapshot Snapshot) error {
	if inline, ok := snapshot.(*inlineSnapshotCapture); ok {
		snapshot = inline.handle
	}
	if capture, ok := snapshot.(*localSnapshotCapture); ok {
		if capture != e.pendingLocalSnapshot {
			return e.snapshotCloseErr
		}
		e.pendingLocalSnapshot = nil
		capture.wakePublisher()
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
