package etcd

import (
	"context"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

type protectedBatchEventKind uint8

const (
	protectedBatchRead protectedBatchEventKind = iota
	protectedBatchAdmin
	protectedBatchTick
	protectedBatchProposal
)

type protectedBatchEvent struct {
	kind     protectedBatchEventKind
	read     readRequest
	admin    adminRequest
	proposal proposalRequest
}

// Unbuffered reads/admin sends and synchronous Go timers report len zero even
// when ready. Capture at most one input without servicing it ahead of Ready.
func (e *Engine) captureProtectedBatchEvent(tick <-chan time.Time) bool {
	select {
	case request := <-e.readCh:
		e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchRead, read: request}
	case request := <-e.adminCh:
		e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchAdmin, admin: request}
	case <-tick:
		e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchTick}
	default:
		return false
	}
	return true
}

// Only the owner calls this after draining the previous Ready. Reuse the normal
// handlers so cancellation, admission and native invalidation remain unchanged.
func (e *Engine) handlePendingProtectedBatchEvent(tick <-chan time.Time) (bool, error) {
	event := e.pendingProtectedBatchEvent
	e.pendingProtectedBatchEvent = nil
	switch event.kind {
	case protectedBatchRead:
		e.handleReadQueueWithTick(event.read, tick)
	case protectedBatchAdmin:
		e.handleAdmin(event.admin)
	case protectedBatchProposal:
		e.handleProposal(event.proposal)
	case protectedBatchTick:
		if err := e.withNative(context.Background(), nil, func() error { e.rawNode.Tick(); return nil }); err != nil {
			return false, err
		}
	default:
		return false, errors.New("invalid protected batch event")
	}
	return true, nil
}

func (e *Engine) failPendingProtectedBatchEvent(err error) {
	event := e.pendingProtectedBatchEvent
	if event == nil {
		return
	}
	switch event.kind {
	case protectedBatchRead:
		e.pendingProtectedBatchEvent = nil
		event.read.done <- readResult{err: err}
	case protectedBatchAdmin:
		e.pendingProtectedBatchEvent = nil
		event.admin.done <- adminResult{err: err}
	case protectedBatchProposal:
		e.pendingProtectedBatchEvent = nil
		// This request has not reached handleProposal or RawNode.Propose.
		// Do not give it the ambiguous verdict of already-issued proposals.
		if errors.Is(err, raftengine.ErrLeadershipLost) {
			err = errors.WithStack(raftengine.ErrNotLeader)
		}
		event.proposal.done <- proposalResult{err: err}
	case protectedBatchTick:
		// Leadership loss cancels API waiters, not the owner's next Tick.
	}
}
