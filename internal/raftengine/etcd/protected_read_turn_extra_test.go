package etcd

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestProtectedReadTurnYieldsToNewPriorityStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, guard := newReadTurnEngine(t, true)
		e.readCh = make(chan readRequest) // Production senders rendezvous with the owner.
		e.protectedPriorityStepCh = make(chan protectedStep, 1)
		stop := make(chan struct{})
		defer close(stop)
		callers := map[context.Context]bool{}
		for range 2 {
			req, _ := newTurnRead(t, e, guard, raftadmission.Data)
			callers[req.ctx] = true
			go func() {
				select {
				case e.readCh <- req:
				case <-stop:
				}
			}()
		}
		synctest.Wait()

		issued := 0
		overtookPriority := false
		guard.boundary = func(ctx context.Context) {
			if !callers[ctx] {
				return
			}
			issued++
			if issued == 1 {
				// Only queue readiness matters here. Peer admission is separate.
				e.protectedPriorityStepCh <- protectedStep{message: raftpb.Message{Type: raftpb.MsgHeartbeat.Enum()}}
			} else if len(e.protectedPriorityStepCh) != 0 {
				overtookPriority = true
			}
		}
		ok, err := e.handleEvent(nil)
		require.NoError(t, err)
		require.True(t, ok)
		require.Positive(t, issued)
		require.False(t, overtookPriority, "the second read overtook a waiting priority step")
	})
}

// Notify the test when the owner has sampled Err. The owner's next role lookup
// takes e.mu.RLock, so the test can hold it there until caller cleanup finishes.
type readTurnObservedContext struct {
	context.Context
	armed   atomic.Bool
	checked chan struct{}
}

func (c *readTurnObservedContext) Err() error {
	err := c.Context.Err()
	if c.armed.Swap(false) {
		close(c.checked)
	}
	return err
}

func TestProtectedReadTurnCancelBeforePendingRegistration(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	read, _ := newTurnRead(t, e, guard, raftadmission.Data)
	ctx, cancel := context.WithCancel(read.ctx)
	defer cancel()
	result := make(chan error, 1)
	observed := &readTurnObservedContext{Context: ctx, checked: make(chan struct{})}
	go func() { result <- e.VerifyLeader(observed) }()
	req := <-e.readCh
	observed.armed.Store(true)

	e.mu.Lock()
	finished := make(chan struct{})
	go func() {
		e.handleReadQueue(req)
		close(finished)
	}()
	<-observed.checked
	cancel()
	callerErr := <-result
	e.mu.Unlock()
	<-finished

	require.ErrorIs(t, callerErr, context.Canceled)
	_, pending := e.pendingRead(req.id)
	require.False(t, pending, "the owner registered the read after its caller finished cancellation")
}
