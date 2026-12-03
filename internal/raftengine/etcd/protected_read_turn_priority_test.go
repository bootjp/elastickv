package etcd

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/stretchr/testify/require"
)

func TestProtectedReadTurnCapturesControlBeforeNextRead(t *testing.T) {
	for _, kind := range []protectedBatchEventKind{protectedBatchAdmin, protectedBatchTick} {
		t.Run(map[protectedBatchEventKind]string{protectedBatchAdmin: "admin", protectedBatchTick: "tick"}[kind], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, guard := newReadTurnEngine(t, true)
				e.readCh = make(chan readRequest)
				e.adminCh = make(chan adminRequest)
				ticks := make(chan time.Time, 1)
				stop := make(chan struct{})
				defer close(stop)
				callers := make(map[context.Context]bool)
				for range 2 {
					read, _ := newTurnRead(t, e, guard, raftadmission.Data)
					callers[read.ctx] = true
					go func() {
						select {
						case e.readCh <- read:
						case <-stop:
						}
					}()
				}
				synctest.Wait()
				issued := 0
				guard.boundary = func(ctx context.Context) {
					if !callers[ctx] {
						return
					}
					issued++
					if issued != 1 {
						return
					}
					makeReadTurnControlReady(e, kind, ticks, stop)
				}
				ok, err := e.handleEvent(ticks)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, 1, issued)
				require.NotNil(t, e.pendingProtectedBatchEvent)
				require.Equal(t, kind, e.pendingProtectedBatchEvent.kind)
				require.True(t, e.rawNode.HasReady(), "defer the captured event until the issued reads' Ready is drained")
			})
		})
	}
}

func makeReadTurnControlReady(e *Engine, kind protectedBatchEventKind, ticks chan<- time.Time, stop <-chan struct{}) {
	if kind == protectedBatchTick {
		ticks <- time.Unix(1, 0)
		return
	}
	go func() {
		select {
		case e.adminCh <- adminRequest{}:
		case <-stop:
		}
	}()
	synctest.Wait()
}

func TestProtectedDeferredReadTurnPreservesTick(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	first, _ := newTurnRead(t, e, guard, raftadmission.Data)
	second, _ := newTurnRead(t, e, guard, raftadmission.Data)
	e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchRead, read: first}
	e.readCh <- second
	ticks := make(chan time.Time, 1)
	ticks <- time.Unix(1, 0)
	ok, err := e.handleEvent(ticks)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.pendingReads, 1)
	require.Contains(t, e.pendingReads, first.id)
	require.Len(t, e.readCh, 1)
	require.NotNil(t, e.pendingProtectedBatchEvent)
	require.Equal(t, protectedBatchTick, e.pendingProtectedBatchEvent.kind)
}
