package etcd

import (
	"context"
	"sync"

	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

type receivedSnapshotHandler struct {
	abort func()
	done  chan struct{}
	stop  chan struct{}
}

type transportCloseResult struct {
	done chan struct{}
	err  error
}

// doneCh closes after the old engine has joined its handlers and workers and
// released storage ownership. A direct transport Close alone proves less.
func (t *GRPCTransport) prepareEngineBindingLocked() error {
	if t.ownerDone != nil {
		select {
		case <-t.ownerDone:
		default:
			return errors.New("raft transport still belongs to a running engine")
		}
	}
	if t.closed && t.peerSession != nil {
		return errors.WithStack(errClosed)
	}
	if t.closeResult != nil || len(t.snapshotHandlers) != 0 {
		return errors.New("raft transport teardown or snapshot receive in progress")
	}
	if t.closed {
		t.lifecycleCtx, t.lifecycleCancel = context.WithCancel(context.Background())
		t.closed = false
	}
	return nil
}

// Freeze registration and the startup-only peer-session choice together.
// Shutdown must join an installed receiver even if its spool path changed.
func (t *GRPCTransport) closeSnapshotIngress(e *Engine) (protected bool, plaintext []*receivedSnapshotHandler) {
	if t == nil {
		return false, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.syncSnapshotReceiver != e && (t.ownerDone == nil || t.ownerDone != e.doneCh) {
		return false, nil
	}
	t.closed = true
	if t.syncSnapshotReceiver == e && t.peerSession != nil {
		return true, nil
	}
	for handler := range t.snapshotHandlers {
		plaintext = append(plaintext, handler)
	}
	return false, plaintext
}

// The owner's event loop normally drains Ready between snapshot Steps. Keep
// that boundary explicit, including for a subsequent lease-free unary Step.
func (e *Engine) selectReceivedSnapshot(lease *receivedSnapshotLease) bool {
	if e.rawNode == nil || e.isClosing() {
		e.finishReceivedLease(lease, false)
		return false
	}
	if e.rawNode.HasReady() {
		if err := e.drainReady(); err != nil {
			e.finishReceivedLease(lease, false)
			e.fail(err)
			return false
		}
	}
	e.steppedLease = lease
	return true
}

// Capture callbacks and reserve their lifetime in the same critical section
// as bindEngine. No receiver can register against a later engine's lifetime.
func (t *GRPCTransport) beginSnapshotReceive(ctx context.Context) (snapshotReceive, *receivedSnapshotHandler, error) {
	// Capture authenticates the physical connection under the session owner's
	// lock. Only the protected receiver requires that capability.
	abort, abortErr := peersession.CaptureServerTransportAbort(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return snapshotReceive{}, nil, errors.WithStack(errClosed)
	}
	r := t.snapshotReceiveLocked()
	if !r.joinPlaintext && r.engine == nil {
		return r, nil, nil
	}
	h := &receivedSnapshotHandler{done: make(chan struct{})}
	if r.engine != nil {
		if abortErr != nil {
			return snapshotReceive{}, nil, errors.WithStack(abortErr)
		}
		h.abort = abort
	} else {
		h.stop = make(chan struct{})
		h.abort = sync.OnceFunc(func() { close(h.stop) })
	}
	if t.snapshotHandlers == nil {
		t.snapshotHandlers = make(map[*receivedSnapshotHandler]struct{})
	}
	t.snapshotHandlers[h] = struct{}{}
	return r, h, nil
}

func (t *GRPCTransport) finishSnapshotHandler(h *receivedSnapshotHandler) {
	if h == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.snapshotHandlers, h)
	close(h.done)
}

func (t *GRPCTransport) finishSnapshotDelivery(h *receivedSnapshotHandler) {
	if t.snapshotReceiveSem != nil {
		<-t.snapshotReceiveSem
	}
	t.finishSnapshotHandler(h)
}

// Plaintext has no authenticated connection-abort capability. Returning the
// RPC on shutdown lets gRPC cancel a blocked Recv. Keep ownership registered
// until both the RPC and the file-backed delivery have finished.
func (t *GRPCTransport) deliverPlaintextSnapshot(stream pb.EtcdRaft_SendSnapshotServer, receive *snapshotReceive, h *receivedSnapshotHandler) error {
	abandoned := make(chan struct{})
	result := make(chan error)
	go func() {
		err := t.deliverSnapshotStream(stream, receive)
		select {
		case result <- err:
			// The RPC now owns the slot through SendAndClose.
		case <-abandoned:
			t.finishSnapshotDelivery(h)
		}
	}()
	select {
	case <-h.stop:
		close(abandoned)
		return errors.WithStack(errClosed)
	case err := <-result:
		defer t.finishSnapshotDelivery(h)
		if err != nil {
			return err
		}
		return errors.WithStack(stream.SendAndClose(&pb.EtcdRaftAck{}))
	}
}

// The synchronous consumer has stopped and all lease producers have joined.
// A failed Step/Ready may already have published recoverable disk state.
func (e *Engine) abandonReceivedSnapshots() {
	e.finishReceivedLease(e.steppedLease, true)
	e.steppedLease = nil
	for _, queue := range []chan protectedStep{e.protectedPriorityStepCh, e.protectedStepCh} {
		for range len(queue) {
			e.finishReceivedLease((<-queue).lease, false)
		}
	}
	if request := e.pendingProtectedStep; request != nil {
		e.finishReceivedLease(request.lease, false)
		e.pendingProtectedStep = nil
	}
}
