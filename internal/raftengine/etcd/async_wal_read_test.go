package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestAsyncWALReadDuringBlockedSave(t *testing.T) {
	payload := []byte("later write")
	gate := &asyncStorageSaveGate{payload: payload, entered: make(chan uint64, 1), release: make(chan struct{}), saved: make(chan struct{})}
	fsm := &asyncStorageFSM{}
	h := newExplicitAsyncStorageRuntime(t, fsm, gate)
	defer gate.unblock()
	asyncStorageAwait(t, h, h.engine.startedCh, "startup")
	require.NoError(t, h.engine.handleTransportMessage(h.ctx, raftpb.Message{
		Type: messageTypePtr(raftpb.MsgTimeoutNow), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(1),
	}))
	asyncStorageAwait(t, h, h.engine.leaderReady, "election")
	base := asyncStorageAwait(t, h, h.propose([]byte("visible")), "base")
	require.NoError(t, base.err)
	write := h.propose(payload)
	index := asyncStorageAwait(t, h, gate.entered, "blocked Save")
	read := make(chan readResult, 1)
	go func() {
		target, err := h.engine.LinearizableRead(h.ctx)
		read <- readResult{index: target, err: err}
	}()
	got := asyncStorageAwait(t, h, read, "local ReadIndex during Save")
	require.NoError(t, got.err)
	require.GreaterOrEqual(t, got.index, base.result.CommitIndex)
	require.Less(t, got.index, index)
	require.Equal(t, [][]byte{[]byte("visible")}, fsm.Applied())
	require.Empty(t, write)
	gate.unblock()
	require.NoError(t, asyncStorageAwait(t, h, write, "verified write").err)
	require.Equal(t, index, h.engine.AppliedIndex())
}

func TestAsyncWALReadFence(t *testing.T) {
	e := &Engine{pendingReads: make(map[uint64]readRequest)}
	done := make(chan readResult, 1)
	e.storePendingRead(readRequest{id: 1, target: 2, done: done, waitApplied: true})
	e.applied = 1
	e.resolveReadyReads()
	require.Empty(t, done)
	e.applied = 2
	e.resolveReadyReads()
	require.Len(t, done, 1)
	require.Equal(t, uint64(2), (<-done).index)
}

func TestAsyncWALCompletionOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		seq   uint64
		stale bool
	}{
		{"duplicate", 1, false}, {"gap", 3, false}, {"old actor", 2, true}, {"zero", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &engineStoragePipeline{diskIssued: 3, diskRetired: 1}
			owner := p
			if tc.stale {
				owner = &engineStoragePipeline{}
			}
			task := &pipelineTask{diskOwner: owner, diskSequence: tc.seq}
			if tc.seq == 0 {
				task.retire()
			}
			e := &Engine{storagePipeline: p}
			require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: task}, true, nil), errInvalidStorageWork)
			require.ErrorIs(t, p.firstFailure(nil), errInvalidStorageWork)
			require.Equal(t, uint64(1), p.diskRetired)
		})
	}
}

func TestAsyncWALFailedCompletionHoldsFence(t *testing.T) {
	p := &engineStoragePipeline{diskIssued: 2, diskRetired: 1, diskOutstanding: 1}
	task := &pipelineTask{diskOwner: p, diskSequence: 2}
	e := &Engine{storagePipeline: p}
	require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: task, err: errInvalidStorageWork}, true, nil), errInvalidStorageWork)
	require.Equal(t, uint64(1), p.diskRetired)
}

func TestAsyncWALReadPriorityIsBounded(t *testing.T) {
	p := &engineStoragePipeline{diskOutstanding: 1, persist: &nativeRaftStorage{mvccJournal: &mvccWALJournal{}}}
	e := &Engine{storagePipeline: p}
	ch := make(chan readRequest, 2)
	for i := 0; i < 2; i++ {
		ch <- readRequest{ctx: t.Context(), done: make(chan readResult, 1)}
	}
	require.False(t, e.preferVerificationRead(nil))
	require.True(t, e.preferVerificationRead(ch))
	require.False(t, e.preferVerificationRead(ch))
	require.Len(t, ch, 1)
	p.diskOutstanding = 0
	require.False(t, e.preferVerificationRead(ch))
}
