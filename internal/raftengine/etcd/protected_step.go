package etcd

import (
	"context"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

type protectedStep struct {
	message raftpb.Message
	receipt *peersession.Receipt
	lease   *receivedSnapshotLease
}

// Installed before startup. Only scalar observations leave the owner, outside
// both admission scopes. Observers have no access to receipts or message data.
type syncRaftObserver struct {
	// An optional completion observes the same owner turn after both scopes
	// return, including when admission denies the selected message.
	beforeStep  func(from uint64, kind raftpb.MessageType, index uint64, reject bool) func()
	appendBytes func(to, first, last uint64, bytes int, preclone bool)
}

func (o *syncRaftObserver) observeReady(messages []*raftpb.Message) {
	for _, msg := range messages {
		o.observeAppend(msg, false)
	}
}

func (o *syncRaftObserver) observeAppend(m *raftpb.Message, preclone bool) {
	if m.GetType() != raftpb.MsgApp || len(m.Entries) == 0 {
		return
	}
	var size int
	for _, entry := range m.Entries {
		size += len(entry.Data)
	}
	o.appendBytes(m.GetTo(), m.Entries[0].GetIndex(), m.Entries[len(m.Entries)-1].GetIndex(), size, preclone)
}

func (e *Engine) enqueueProtectedStep(ctx context.Context, msg raftpb.Message, receipt *peersession.Receipt, receive *snapshotReceive) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := receipt.Check(ctx); err != nil {
		return errors.WithStack(err)
	}
	request := protectedStep{message: msg, receipt: receipt}
	var closing <-chan struct{}
	if receive != nil {
		if receive.engine != e || !receive.lease.matches(msg.Snapshot) {
			return errors.WithStack(errSnapshotMetadataNil)
		}
		request.lease = receive.lease
		closing = e.closeCh
	}
	if err := e.sendProtectedStep(ctx, request, closing); err != nil {
		return err
	}
	if receive != nil {
		receive.lease = nil // the successful send transferred ownership
	}
	return nil
}

func (e *Engine) sendProtectedStep(ctx context.Context, request protectedStep, closing <-chan struct{}) error {
	queue := e.protectedStepCh
	if isInboundPriorityMsg(request.message.GetType()) {
		queue = e.protectedPriorityStepCh
	}
	select {
	case queue <- request:
		return nil
	default:
		e.stepQueueFullCount.Add(1)
	}
	if !isBlockingInboundStepMsg(request.message.GetType()) {
		return errors.WithStack(errStepQueueFull)
	}
	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return e.currentErrorOrClosed()
	case <-closing:
		return e.currentErrorOrClosed()
	case queue <- request:
		return nil
	}
}

func (e *Engine) handleProtectedStep(request protectedStep) bool {
	var observedSnapshot func()
	if o := e.syncObserver; o != nil {
		m := &request.message
		if complete := o.beforeStep(m.GetFrom(), m.GetType(), m.GetIndex(), m.GetReject()); complete != nil {
			if m.GetType() == raftpb.MsgSnap {
				observedSnapshot = complete
			} else {
				defer complete()
			}
		}
	}
	// The apply loop owns Step and invalidation ordering. The RPC may already
	// have completed; retain session generation, not the RPC's short lifetime.
	operation := raftengine.NativePeerStep
	if request.receipt.Message().Traffic == peersession.Catchup {
		operation = raftengine.NativeLearnerCatchupStep
	}
	nativeRequest := &raftengine.NativeRequest{Operation: operation, SessionGeneration: request.receipt.LocalGeneration()}
	return e.stepReceivedObserved(request.message, request.lease, nativeRequest, func(action func() error) error {
		return request.receipt.WithAdmission(context.Background(), action)
	}, observedSnapshot)
}
