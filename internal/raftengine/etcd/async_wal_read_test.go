package etcd

import (
	"hash"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestAsyncWALReadDuringBlockedSave(t *testing.T) {
	payload := []byte("later write")
	gate := &asyncStorageSaveGate{payload: payload, entered: make(chan uint64, 1), release: make(chan struct{}), saved: make(chan struct{})}
	fsm := &asyncStorageFSM{}
	h := newJournalReadRuntime(t, fsm, gate, nil)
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

func TestAsyncWALRejectsNextUnissuedCompletion(t *testing.T) {
	p := &engineStoragePipeline{diskIssued: 1, diskReceived: 1, diskRetired: 1}
	e := &Engine{storagePipeline: p}
	budget := newStorageWorkBudget(1, 1)
	permit, err := budget.tryAcquire(1)
	require.NoError(t, err)
	defer permit.Release()

	// The next sequence is in order and has the right owner, but was never issued.
	task := &pipelineTask{diskOwner: p, diskSequence: 2}
	err = e.consumePipelineDisk(storageWorkCompletion{token: task, permit: permit}, true, nil)
	require.ErrorIs(t, err, errInvalidStorageWork)
	require.ErrorIs(t, p.firstFailure(nil), errInvalidStorageWork)
	require.Equal(t, uint64(1), p.diskReceived)
	require.Equal(t, uint64(1), p.diskRetired)
	require.Zero(t, p.diskOutstanding)
	_, items := budget.usage()
	require.Equal(t, 1, items)
}

func newReceiptPermits(t *testing.T) (*storageWorkBudget, *storageWorkPermit, *storageWorkPermit) {
	t.Helper()
	budget := newStorageWorkBudget(2, 2)
	a, err := budget.tryAcquire(1)
	require.NoError(t, err)
	b, err := budget.tryAcquire(1)
	require.NoError(t, err)
	return budget, a, b
}

func TestAsyncWALForeignReceiptLeavesSlotForDrain(t *testing.T) {
	p := &engineStoragePipeline{diskIssued: 1, diskReceived: 1, diskRetired: 1, diskOutstanding: 1}
	e := &Engine{storagePipeline: p}
	budget, a, b := newReceiptPermits(t)
	genuine := &pipelineTask{permit: a}
	p.issueDiskTask(genuine)
	foreign := &pipelineTask{diskOwner: &engineStoragePipeline{}, diskSequence: genuine.diskSequence}
	require.ErrorIs(t, e.consumePipelineDisk(storageWorkCompletion{token: foreign}, true, nil), errInvalidStorageWork)
	require.ErrorIs(t, p.firstFailure(nil), errInvalidStorageWork)
	require.Equal(t, uint64(1), p.diskReceived)
	require.Equal(t, uint64(1), p.diskRetired)
	require.Equal(t, 1, p.diskOutstanding)

	// The fatal error persists, but genuine work must still release both permits.
	err := e.consumePipelineDisk(storageWorkCompletion{token: genuine, permit: b}, true, nil)
	require.ErrorIs(t, err, errInvalidStorageWork)
	require.Equal(t, uint64(2), p.diskReceived)
	require.Equal(t, uint64(1), p.diskRetired)
	require.Zero(t, p.diskOutstanding)
	_, items := budget.usage()
	require.Zero(t, items)
}

func TestAsyncWALOwnerPrefersReadThenConsumesCompletion(t *testing.T) {
	p := &engineStoragePipeline{started: true, diskOutstanding: 1, persist: &nativeRaftStorage{mvccJournal: &mvccWALJournal{}}}
	e := &Engine{storagePipeline: p, readCh: make(chan readRequest, 1)}
	task := &pipelineTask{}
	p.issueDiskTask(task)
	disk := make(chan storageWorkCompletion, 1)
	disk <- storageWorkCompletion{token: task}
	streams := pipelineCompletionStreams{disk: disk}
	// Both events are ready. A follower answers immediately without a RawNode.
	done := make(chan readResult, 1)
	e.readCh <- readRequest{ctx: t.Context(), done: done}
	require.NoError(t, e.selectPipelineEvent(nil, &streams))
	require.True(t, p.readPreferred)
	require.Len(t, done, 1)
	require.ErrorIs(t, (<-done).err, errNotLeader)
	require.Len(t, disk, 1)
	require.NoError(t, e.selectPipelineEvent(nil, &streams))
	require.False(t, p.readPreferred)
	require.Empty(t, disk)
	require.Zero(t, p.diskOutstanding)
	require.Equal(t, uint64(1), p.diskRetired)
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
	for name, applied := range map[string]uint64{"at target": 1, "past target": 2} {
		t.Run(name, func(t *testing.T) {
			p := &engineStoragePipeline{}
			e := &Engine{storagePipeline: p, applied: applied, pendingReads: make(map[uint64]readRequest)}
			done := make(chan readResult, 1)
			e.storePendingRead(readRequest{id: 1, target: 1, done: done, waitApplied: true})
			require.NoError(t, p.firstFailure(nil))
			failed := make(chan struct{})
			go func() { p.firstFailure(errInvalidStorageWork); close(failed) }()
			<-failed
			e.resolveReadyReads()
			select {
			case got := <-done:
				require.Zero(t, got.index)
				require.ErrorIs(t, got.err, errInvalidStorageWork)
			default:
				t.Fatal("missing failure response")
			}
		})
	}
}

func TestAsyncWALNoPreferenceWithoutJournal(t *testing.T) {
	p := &engineStoragePipeline{diskOutstanding: 1, persist: &nativeRaftStorage{}}
	e := &Engine{storagePipeline: p, readCh: make(chan readRequest, 1)}
	e.readCh <- readRequest{ctx: t.Context(), done: make(chan readResult, 1)}
	require.False(t, e.preferVerificationRead(e.readCh))
	require.False(t, p.readPreferred)
	require.Len(t, e.readCh, 1)
}

func TestAsyncWALReadStateRespectsCancellation(t *testing.T) {
	e := &Engine{storagePipeline: &engineStoragePipeline{}, pendingReads: make(map[uint64]readRequest)}
	for _, id := range []uint64{1, 2} {
		e.storePendingRead(readRequest{id: id, done: make(chan readResult, 1)})
	}
	e.cancelPendingRead(1)
	e.handlePipelineReadStates([]etcdraft.ReadState{
		{Index: 7, RequestCtx: encodeReadContext(1)},
		{Index: 7, RequestCtx: encodeReadContext(2)},
	})
	_, found := e.pendingRead(1)
	require.False(t, found)
	req, found := e.pendingRead(2)
	require.True(t, found)
	require.True(t, req.waitApplied)
	require.Equal(t, uint64(7), req.target)
	e.cancelPendingRead(2)
	require.Empty(t, e.readyReads(7))
}

func TestAsyncWALPublicationHoldsFailureLockThroughSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &engineStoragePipeline{}
		// Deliberately stall the send to observe the critical section.
		// Production uses a private buffered channel with a free slot.
		done := make(chan readResult)
		go p.publishVerifiedRead(readRequest{target: 1, done: done})
		synctest.Wait()
		unlocked := p.failureMu.TryLock()
		if unlocked {
			p.failureMu.Unlock()
		}
		got := <-done
		require.False(t, unlocked)
		require.NoError(t, got.err)
		require.Equal(t, uint64(1), got.index)
	})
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
		budget, a, b := newReceiptPermits(t)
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
func newJournalReadRuntime(t *testing.T, fsm *asyncStorageFSM, gate *asyncStorageSaveGate, hook *commitReadbackGate) *asyncStorageRuntime {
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
		if hook != nil {
			hook.asyncStorageSaveGate = gate
			hook.journal = j
			native.Storage = hook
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
	h := newJournalReadRuntime(t, fsm, gate, nil)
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

const commitBarrierPayload = "commit barrier"

// Interpose after quorum, when Save persists the new commit index. In the
// fault case emulate a device reporting success without storing that update.
// Sync still runs. Only the journal's physical readback can catch the loss.
type commitReadbackGate struct {
	journal *mvccWALJournal
	*asyncStorageSaveGate
	drop   bool
	target uint64
}

func (g *commitReadbackGate) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	for _, entry := range entries {
		_, payload, ok := decodeProposalEnvelope(entry.GetData())
		if ok && string(payload) == commitBarrierPayload {
			g.target = entry.GetIndex()
		}
	}
	if g.target != 0 && hs.GetCommit() >= g.target {
		index := g.target
		g.target = 0
		if g.drop {
			g.entered <- index
			<-g.release
			return nil
		}
		// Preparation has already computed its digest. The next clone happens
		// inside readback after sync and physical validation, before confirm.
		cloner, ok := g.journal.committed.digest.(hash.Cloner)
		if !ok {
			return errInvalidStorageWork
		}
		g.journal.committed.digest = &readbackDigestGate{Cloner: cloner, gate: g, index: index}
	}
	return g.asyncStorageSaveGate.Save(hs, entries)
}

type readbackDigestGate struct {
	hash.Cloner
	gate  *commitReadbackGate
	index uint64
}

func (d *readbackDigestGate) Clone() (hash.Cloner, error) {
	d.gate.entered <- d.index
	<-d.gate.release
	return d.Cloner.Clone()
}

func TestAsyncWALQuorumReadDuringCommitReadback(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop bool
	}{{"confirm", false}, {"lost write", true}} {
		t.Run(tc.name, func(t *testing.T) {
			gate := &asyncStorageSaveGate{payload: []byte("unused"), entered: make(chan uint64, 1), release: make(chan struct{})}
			fsm := &asyncStorageFSM{}
			h := newJournalReadRuntime(t, fsm, gate, &commitReadbackGate{drop: tc.drop})
			h.ctx = t.Context()
			defer gate.unblock()
			before := establishExplicitAsyncStorageLeader(t, h, fsm, gate, []byte("baseline"))
			write := h.propose([]byte(commitBarrierPayload))
			index := asyncStorageAwait(t, h, gate.entered, "quorum commit")
			require.Greater(t, index, before)
			read := pendingQuorumRead(t, h, index)
			require.Equal(t, before, h.engine.AppliedIndex())
			require.Empty(t, read)
			require.Empty(t, write)
			gate.unblock()
			if !tc.drop {
				got := asyncStorageAwait(t, h, read, "confirmed read")
				require.NoError(t, got.err)
				require.Equal(t, index, got.index)
				require.NoError(t, asyncStorageAwait(t, h, write, "confirmed write").err)
				return
			}
			select {
			case <-h.engine.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("missing terminal error")
			}
			gate.expectedCloseError = h.engine.Err()
			require.ErrorContains(t, gate.expectedCloseError, "synchronized WAL differs")
			select {
			case got := <-read:
				require.ErrorIs(t, got.err, gate.expectedCloseError)
			case <-time.After(5 * time.Second):
				t.Fatal("no response to dependent read")
			}
			requirePipelineFailureProposal(t, write, gate.expectedCloseError)
			require.Equal(t, before, h.engine.AppliedIndex())
			require.Equal(t, [][]byte{[]byte("baseline")}, fsm.Applied())
		})
	}
}

func pendingQuorumRead(t *testing.T, h *asyncStorageRuntime, index uint64) <-chan readResult {
	t.Helper()
	req := readRequest{id: h.engine.nextID(), ctx: h.ctx, done: make(chan readResult, 1), waitApplied: true}
	deadline := time.After(5 * time.Second)
	select {
	case h.engine.readCh <- req:
	case <-deadline:
		t.Fatal("read admission blocked")
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if r, ok := h.engine.pendingRead(req.id); ok && r.target == index {
			return req.done
		}
		select {
		case msg := <-h.outbound:
			h.deliver(t, msg)
		case <-tick.C:
		case got := <-req.done:
			t.Fatalf("premature response: %v", got)
		case <-deadline:
			t.Fatal("no quorum read target")
		}
	}
}
