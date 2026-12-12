package etcd

import (
	"context"
	"sync"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type receivedSnapshotHandler struct {
	abort    func()
	done     chan struct{}
	stop     chan struct{}
	heldSlot <-chan struct{}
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
	if r.engine != nil && abortErr != nil {
		return snapshotReceive{}, nil, errors.WithStack(abortErr)
	}
	if t.snapshotHeaderSlots == nil {
		t.snapshotHeaderSlots = make(chan struct{}, snapshotHeaderLimit)
	}
	select {
	case t.snapshotHeaderSlots <- struct{}{}:
	default:
		return snapshotReceive{}, nil, errors.WithStack(status.Error(codes.ResourceExhausted, "etcd raft snapshot preflight busy"))
	}
	h := &receivedSnapshotHandler{done: make(chan struct{}), heldSlot: t.snapshotHeaderSlots}
	if r.engine != nil {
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

func (t *GRPCTransport) finishSnapshotDelivery(h *receivedSnapshotHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	<-h.heldSlot
	delete(t.snapshotHandlers, h)
	close(h.done)
}

type snapshotHeader struct {
	metadata raftpb.Message
	first    *pb.EtcdRaftSnapshotChunk
	err      error
}

// Returning the RPC interrupts a real gRPC Recv. Until Recv (or verification)
// returns, the reader owns the header slot and registration. Only the RPC can
// start payload delivery, after the reader hands back the authenticated header.
func (t *GRPCTransport) awaitSnapshotHeader(stream pb.EtcdRaft_SendSnapshotServer, receive *snapshotReceive,
	h *receivedSnapshotHandler,
) (snapshotHeader, plaintextSnapshotPin, error) {
	ctx, cancel := context.WithTimeout(stream.Context(), snapshotHeaderTimeout)
	defer cancel()
	ready := make(chan snapshotHeader)
	abandoned := make(chan struct{})
	defer close(abandoned)
	go func() {
		metadata, first, err := receive.preflightSnapshotStream(ctx, stream)
		select {
		case ready <- snapshotHeader{metadata, first, err}:
		case <-abandoned:
			t.finishSnapshotDelivery(h)
		}
	}()
	select {
	case <-ctx.Done():
		return snapshotHeader{}, plaintextSnapshotPin{}, errors.WithStack(status.FromContextError(ctx.Err()).Err())
	case <-h.stop:
		return snapshotHeader{}, plaintextSnapshotPin{}, errors.WithStack(errClosed)
	case header := <-ready:
		pin, err := t.admitSnapshotPayload(ctx, h, header.err)
		if err != nil {
			t.finishSnapshotDelivery(h)
		}
		return header, pin, err
	}
}

func (t *GRPCTransport) admitSnapshotPayload(ctx context.Context, h *receivedSnapshotHandler, headerErr error) (plaintextSnapshotPin, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return plaintextSnapshotPin{}, errors.WithStack(errClosed)
	}
	if err := ctx.Err(); err != nil {
		return plaintextSnapshotPin{}, errors.WithStack(status.FromContextError(err).Err())
	}
	// The timer's notification can lag the absolute deadline.
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return plaintextSnapshotPin{}, errors.WithStack(status.Error(codes.DeadlineExceeded, "etcd raft snapshot header timeout"))
	}
	if headerErr != nil {
		return plaintextSnapshotPin{}, headerErr
	}
	if t.snapshotReceiveSem == nil {
		t.snapshotReceiveSem = make(chan struct{}, 1)
	}
	select {
	case t.snapshotReceiveSem <- struct{}{}:
		<-h.heldSlot
		h.heldSlot = t.snapshotReceiveSem
		return plaintextSnapshotPin{owner: t.plaintextSnapshotOwner}, nil
	default:
		return plaintextSnapshotPin{}, errors.WithStack(status.Error(codes.ResourceExhausted, "etcd raft snapshot receive busy"))
	}
}

// Plaintext has no authenticated connection-abort capability. Returning the
// RPC on shutdown lets gRPC cancel a blocked Recv. Keep ownership registered
// until both the RPC and the file-backed delivery have finished.
func (t *GRPCTransport) deliverPlaintextSnapshot(stream pb.EtcdRaft_SendSnapshotServer, h *receivedSnapshotHandler, deliver func() error) error {
	abandoned := make(chan struct{})
	result := make(chan error)
	go func() {
		err := deliver()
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
