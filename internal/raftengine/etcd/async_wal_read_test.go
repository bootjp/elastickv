package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestAsyncWALReadDuringBlockedSave(t *testing.T) {
	payload := []byte("later write")
	gate := &asyncStorageSaveGate{payload: payload, entered: make(chan uint64, 1), release: make(chan struct{}), saved: make(chan struct{})}
	fsm := &asyncStorageFSM{}
	h := newJournalReadRuntime(t, fsm, gate)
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
			p := &engineStoragePipeline{diskIssued: 3, diskReceived: 1, diskRetired: 1}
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
	p := &engineStoragePipeline{diskIssued: 2, diskReceived: 1, diskRetired: 1, diskOutstanding: 1}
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

// Reproduce the interleaving between an owner-loop precheck and publication.
func TestAsyncWALFailureWinsPublication(t *testing.T) {
	p := &engineStoragePipeline{}
	e := &Engine{storagePipeline: p, applied: 1, pendingReads: make(map[uint64]readRequest)}
	done := make(chan readResult, 1)
	e.storePendingRead(readRequest{id: 1, target: 1, done: done, waitApplied: true})
	require.NoError(t, p.firstFailure(nil))
	failed := make(chan struct{})
	go func() { p.firstFailure(errInvalidStorageWork); close(failed) }()
	<-failed
	e.resolveReadyReads()
	select {
	case got := <-done:
		require.ErrorIs(t, got.err, errInvalidStorageWork)
	default:
		t.Fatal("missing failure response")
	}
}

func TestAsyncWALDrainDoesNotAdvance(t *testing.T) {
	p := &engineStoragePipeline{diskOutstanding: 2, diskIssued: 2}
	task := &pipelineTask{diskOwner: p, diskSequence: 1}
	e := &Engine{storagePipeline: p}
	require.ErrorIs(t, p.firstFailure(errInvalidStorageWork), errInvalidStorageWork)
	require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: task}, true, nil), errInvalidStorageWork)
	second := &pipelineTask{diskOwner: p, diskSequence: 2}
	require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: second, err: errInvalidStorageWork}, true, nil), errInvalidStorageWork)
	require.Equal(t, uint64(2), p.diskReceived)
	require.Zero(t, p.diskRetired)
	require.Zero(t, p.diskOutstanding)
}

func TestAsyncWALInvalidReceiptPreservesOwner(t *testing.T) {
	for _, foreign := range []bool{true, false} {
		p := &engineStoragePipeline{diskIssued: 1, diskReceived: 1, diskRetired: 1}
		owner := p
		if foreign {
			owner = &engineStoragePipeline{}
		}
		budget := newStorageWorkBudget(2, 2)
		a, err := budget.tryAcquire(1)
		require.NoError(t, err)
		b, err := budget.tryAcquire(1)
		require.NoError(t, err)
		task := &pipelineTask{diskOwner: owner, diskSequence: 1, permit: a}
		e := &Engine{storagePipeline: p}
		require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: task, permit: b}, true, nil), errInvalidStorageWork)
		_, items := budget.usage()
		require.Equal(t, 2, items)
		b.Release()
		require.Same(t, owner, task.diskOwner)
		require.Equal(t, uint64(1), task.diskSequence)
		task.retire()
	}
}

// Put the gate below the journal, inside the actual Save. Both the actor
// and the owner see native storage and use authenticated apply admission.
func newJournalReadRuntime(t *testing.T, fsm *asyncStorageFSM, gate *asyncStorageSaveGate) *asyncStorageRuntime {
	t.Helper()
	return newNativeStorageRuntime(t, fsm, gate, newStorageRawNode, func(e *Engine) {
		native, ok := gate.Storage.(*nativeRaftStorage)
		require.True(t, ok)
		boundary, _, err := readMVCCWALRecoveryBoundary(t.Context(), e.dataDir)
		require.NoError(t, err)
		initial := mvccWALRecoveryReceipt{KeyID: "test", Binding: mvccWALRecoveryBinding{Replica: 1, Lineage: [16]byte{1}, Generation: [16]byte{2}}, Activation: raftengine.NewAppliedEntryIdentity(boundary.SnapshotIndex, boundary.SnapshotTerm, 0, []byte("bootstrap")), Boundary: boundary}
		initial.Tag, err = initial.tag(testMVCCReceiptKey)
		require.NoError(t, err)
		j := &mvccWALJournal{dir: e.dataDir, certificate: mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}}
		require.NoError(t, j.initialize(t.Context()))
		require.NoError(t, j.recover(t.Context(), nil))
		native.mvccJournal = j
		gate.Storage, native.Storage = native.Storage, gate
		if gate.expectedCloseError != nil {
			native.Storage = &journalSyncFailure{gate}
		}
		e.persist = native
		e.storagePipeline, err = newEngineStoragePipeline(native)
		require.NoError(t, err)
	})
}

type journalSyncFailure struct{ *asyncStorageSaveGate }

func (g *journalSyncFailure) Sync() error {
	select {
	case <-g.saved:
		return g.expectedCloseError
	default:
		return g.Storage.Sync()
	}
}

func TestAsyncWALJournalFailure(t *testing.T) {
	payload := []byte("failed append")
	gate := &asyncStorageSaveGate{payload: payload, entered: make(chan uint64, 1), release: make(chan struct{}), saved: make(chan struct{}), expectedCloseError: errInvalidStorageWork}
	fsm := &asyncStorageFSM{}
	h := newJournalReadRuntime(t, fsm, gate)
	defer gate.unblock()
	// Client lifetime is independent of dispatch cancellation on shutdown.
	h.ctx = t.Context()
	before := establishExplicitAsyncStorageLeader(t, h, fsm, gate, []byte("baseline"))
	write := h.propose(payload)
	index := asyncStorageAwait(t, h, gate.entered, "journal write")
	require.Greater(t, index, before)
	gate.unblock()
	requirePipelineFailureProposal(t, write, gate.expectedCloseError)
	require.ErrorIs(t, h.engine.Close(), gate.expectedCloseError)
	require.Equal(t, before, h.engine.AppliedIndex())
	require.Equal(t, [][]byte{[]byte("baseline")}, fsm.Applied())
	_, err := h.engine.LinearizableRead(t.Context())
	require.ErrorIs(t, err, gate.expectedCloseError)
}

func BenchmarkAsyncWALPublishVerifiedRead(b *testing.B) {
	p := &engineStoragePipeline{}
	req := readRequest{done: make(chan readResult, 1), target: 1}
	b.ReportAllocs()
	for b.Loop() {
		p.publishVerifiedRead(req)
		<-req.done
	}
}
