package etcd

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestProtectedProposalTurnDefersRendezvousSingly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		fatal   bool
	}{
		{"unknown", "unknown", false},
		{"over-budget", "data-" + strings.Repeat("x", (128<<10)-6), false},
		{"fatal", "control", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, a := newProposalTurnEngine(t)
				e.proposeCh = make(chan proposalRequest)
				first, _ := turnProposal(t, e, a, "data-first")
				deferred, _ := turnProposal(t, e, a, tc.payload)
				third, _ := turnProposal(t, e, a, "data-third")
				stop := make(chan struct{})
				defer close(stop)
				for _, req := range []proposalRequest{first, deferred, third} {
					queueTurnInput(e.proposeCh, req, stop)
				}
				turnOwnerEvent(t, e)
				event := e.pendingProtectedBatchEvent
				require.NotNil(t, event)
				require.Equal(t, protectedBatchProposal, event.kind)
				require.Equal(t, deferred.id, event.proposal.id)
				require.True(t, deferred.ctx == event.proposal.ctx)
				require.Len(t, e.pendingProposals, 1)
				require.Empty(t, deferred.done)
				if tc.fatal {
					e.failPending(errClosed)
					require.Nil(t, e.pendingProtectedBatchEvent)
					require.Len(t, deferred.done, 1)
					require.ErrorIs(t, (<-deferred.done).err, errClosed)
					require.Empty(t, third.done)
					return
				}
				require.NoError(t, e.drainReady())
				base, err := e.storage.LastIndex()
				require.NoError(t, err)
				require.Equal(t, uint64(3), base)
				turnOwnerEvent(t, e)
				require.Nil(t, e.pendingProtectedBatchEvent)
				require.Contains(t, e.pendingProposals, deferred.id)
				require.NotContains(t, e.pendingProposals, third.id)
				require.NoError(t, e.drainReady())
				entries, err := e.storage.Entries(4, 5, ^uint64(0))
				require.NoError(t, err)
				require.Equal(t, encodeProposalEnvelope(deferred.id, deferred.payload), entries[0].GetData())
				turnOwnerEvent(t, e)
				require.Contains(t, e.pendingProposals, third.id)
			})
		})
	}
}

func TestProtectedProposalTurnCapturesControl(t *testing.T) {
	for _, kind := range []protectedBatchEventKind{protectedBatchRead, protectedBatchAdmin, protectedBatchTick} {
		name := map[protectedBatchEventKind]string{protectedBatchRead: "read", protectedBatchAdmin: "admin", protectedBatchTick: "tick"}[kind]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, a := newProposalTurnEngine(t)
				first, _ := turnProposal(t, e, a, "data-first")
				second, _ := turnProposal(t, e, a, "data-second")
				ticks := make(chan time.Time)
				stop := make(chan struct{})
				defer close(stop)
				queue, verify := proposalTurnControl(t, kind, e, a, ticks, stop)
				a.boundary = func(ctx context.Context) {
					if ctx == first.ctx {
						queue()
					}
				}
				e.proposeCh <- first
				e.proposeCh <- second
				ok, err := e.handleEvent(ticks)
				require.NoError(t, err)
				require.True(t, ok)
				require.Len(t, e.proposeCh, 1)
				require.NotNil(t, e.pendingProtectedBatchEvent)
				require.Equal(t, kind, e.pendingProtectedBatchEvent.kind)
				require.NoError(t, e.drainReady())
				turnOwnerEvent(t, e)
				require.Nil(t, e.pendingProtectedBatchEvent)
				require.Len(t, e.proposeCh, 1)
				verify()
			})
		})
	}
}

func queueTurnInput[T any](ch chan<- T, input T, stop <-chan struct{}) {
	go func() {
		select {
		case ch <- input:
		case <-stop:
		}
	}()
	synctest.Wait()
}

func proposalTurnControl(t *testing.T, kind protectedBatchEventKind, e *Engine, a *readTurnAdmission, ticks chan time.Time, stop <-chan struct{}) (queue, verify func()) {
	t.Helper()
	switch kind {
	case protectedBatchRead:
		e.readCh = make(chan readRequest)
		read, _ := newTurnRead(t, e, a, raftadmission.Recovery)
		return func() { queueTurnInput(e.readCh, read, stop) }, func() { require.Contains(t, e.pendingReads, read.id) }
	case protectedBatchAdmin:
		e.adminCh = make(chan adminRequest)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		admin := adminRequest{ctx: ctx, done: make(chan adminResult, 1)}
		return func() { queueTurnInput(e.adminCh, admin, stop) }, func() {
			require.Len(t, admin.done, 1)
			require.ErrorIs(t, (<-admin.done).err, context.Canceled)
		}
	case protectedBatchTick:
		// The captured tick must be the one that issues the heartbeat.
		for range defaultHeartbeatTick - 1 {
			e.rawNode.Tick()
		}
		require.False(t, e.rawNode.HasReady())
		return func() { queueTurnInput(ticks, time.Unix(1, 0), stop) }, func() { require.True(t, e.rawNode.HasReady()) }
	case protectedBatchProposal:
		t.Fatal("expected a control event")
	}
	return nil, nil
}

func TestProtectedProposalTurnYieldsBetweenMembers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *Engine)
	}{
		{"role-term", func(t *testing.T, e *Engine) {
			require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(2), Term: uint64Ptr(3)}))
		}},
		{"configuration", func(t *testing.T, e *Engine) {
			_, err := e.applyNativeConfChange(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: uint64Ptr(4)}, 3)
			require.NoError(t, err)
			e.setConfigIndex(3)
		}},
		{"pending-conf", func(_ *testing.T, e *Engine) { e.pendingConfChangeIndex.Store(3) }},
		{"joint", func(_ *testing.T, e *Engine) { e.redisFenceGCJointConfig = true }},
		{"configuration-transition", func(_ *testing.T, e *Engine) { e.configurationTransition.Store(true) }},
		{"transfer", func(_ *testing.T, e *Engine) { e.rawNode.TransferLeader(2) }},
		{"snapshot-transition", func(_ *testing.T, e *Engine) { e.snapshotTransition.Store(true) }},
		{"snapshot-result", func(_ *testing.T, e *Engine) {
			e.snapshotResCh = make(chan snapshotResult, 1)
			e.snapshotResCh <- snapshotResult{}
		}},
		{"dispatch", func(_ *testing.T, e *Engine) {
			e.dispatchReportCh = make(chan dispatchReport, 1)
			e.dispatchReportCh <- dispatchReport{}
		}},
		{"step", func(_ *testing.T, e *Engine) { e.stepCh = make(chan raftpb.Message, 1); e.stepCh <- raftpb.Message{} }},
		{"priority-step", func(_ *testing.T, e *Engine) {
			e.priorityStepCh = make(chan raftpb.Message, 1)
			e.priorityStepCh <- raftpb.Message{}
		}},
		{"protected-step", func(_ *testing.T, e *Engine) {
			e.protectedStepCh = make(chan protectedStep, 1)
			e.protectedStepCh <- protectedStep{}
		}},
		{"protected-priority", func(_ *testing.T, e *Engine) {
			e.protectedPriorityStepCh = make(chan protectedStep, 1)
			e.protectedPriorityStepCh <- protectedStep{}
		}},
		{"pending-step", func(_ *testing.T, e *Engine) { e.pendingProtectedStep = &protectedStep{} }},
		{"pending-event", func(_ *testing.T, e *Engine) {
			e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchTick}
		}},
		{"close", func(_ *testing.T, e *Engine) { e.closeCh = make(chan struct{}); close(e.closeCh) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a := newProposalTurnEngine(t)
			first, _ := turnProposal(t, e, a, "data-first")
			second, _ := turnProposal(t, e, a, "data-second")
			e.nativeAdmission = &proposalTurnAdmission{a, func(ctx context.Context) {
				if ctx == first.ctx {
					tc.change(t, e)
				}
			}}
			e.proposeCh <- first
			e.proposeCh <- second
			turnOwnerEvent(t, e)
			require.Len(t, e.proposeCh, 1)
			require.Contains(t, e.pendingProposals, first.id)
			require.NotContains(t, e.pendingProposals, second.id)
		})
	}
}

func TestProtectedProposalTurnRequiresProtectedSyncClassifier(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Engine)
	}{
		{"unprotected", func(e *Engine) { e.nativeAdmission = nil }},
		{"missing-callback", func(e *Engine) { e.admissionChanged = nil }},
		{"async", func(e *Engine) { e.storagePipeline = &engineStoragePipeline{} }},
		{"missing-classifier", func(e *Engine) { e.fsm = &testStateMachine{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a := newProposalTurnEngine(t)
			first, _ := turnProposal(t, e, a, "data-one")
			second, _ := turnProposal(t, e, a, "data-two")
			tc.change(e)
			e.proposeCh <- first
			e.proposeCh <- second
			turnOwnerEvent(t, e)
			require.Contains(t, e.pendingProposals, first.id)
			require.Len(t, e.proposeCh, 1)
		})
	}
}
