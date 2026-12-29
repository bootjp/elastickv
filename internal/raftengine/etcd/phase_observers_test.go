package etcd

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
)

func TestReadIndexIncludesQueueTime(t *testing.T) {
	e := &Engine{
		rawNode:      mustRawNode(t, committedTailStorage(t, 1, 1), 1),
		readCh:       make(chan readRequest, 1),
		pendingReads: map[uint64]readRequest{},
	}
	e.status.State = raftengine.StateLeader
	var samples []float64
	e.phases.ReadIndex = func(s float64) { samples = append(samples, s) }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	before := monoclock.Now()
	go func() {
		_, err := e.submitReadRequest(ctx, true, false)
		result <- err
	}()
	var req readRequest
	select {
	case req = <-e.readCh:
	case err := <-result:
		t.Fatalf("read returned before admission: %v", err)
	}
	require.False(t, req.phaseStart.Before(before))
	require.False(t, req.phaseStart.After(monoclock.Now()))
	// Simulate a queued second without sleeping or relying on scheduler timing.
	req.phaseStart = req.phaseStart.Add(-time.Second)
	e.handleRead(req)
	pending, ok := e.pendingRead(req.id)
	require.True(t, ok)
	require.Equal(t, req.phaseStart, pending.phaseStart)
	before = monoclock.Now()
	e.handleReadStates([]etcdraft.ReadState{{Index: 1, RequestCtx: encodeReadContext(req.id)}})
	after := monoclock.Now()
	require.Len(t, samples, 1)
	require.GreaterOrEqual(t, samples[0], before.Sub(req.phaseStart).Seconds())
	require.LessOrEqual(t, samples[0], after.Sub(req.phaseStart).Seconds())
	e.applied = 1
	e.resolveReadyReads()
	require.NoError(t, <-result)
}

func TestReadPhaseObservers(t *testing.T) {
	e := &Engine{pendingReads: map[uint64]readRequest{}}
	var indexes, waits []float64
	e.phases.ReadIndex = func(s float64) { indexes = append(indexes, s) }
	e.phases.AppliedWait = func(s float64) { waits = append(waits, s) }
	var requests []readRequest
	start := monoclock.Now()
	for id := uint64(1); id <= 3; id++ {
		start = start.Add(-time.Second)
		requests = append(requests, readRequest{
			id: id, ctx: t.Context(), phaseStart: start,
			waitApplied: id != 2, done: make(chan readResult, 1),
		})
	}
	before := monoclock.Now()
	first := e.storeReadIndexBatch(requests)
	e.cancelPendingRead(first)
	e.recordReadIndex(first, 10)
	e.recordReadIndex(3, 10)
	after := monoclock.Now()
	require.Len(t, indexes, 2)
	// Bound each transition by actual clock readings, without a scheduling tolerance.
	for i, req := range requests[1:] {
		require.GreaterOrEqual(t, indexes[i], before.Sub(req.phaseStart).Seconds())
		require.LessOrEqual(t, indexes[i], after.Sub(req.phaseStart).Seconds())
	}
	require.False(t, e.pendingReads[3].phaseStart.Before(before))
	require.Len(t, requests[1].done, 1)
	e.applied = 9
	e.resolveReadyReads()
	require.Empty(t, waits)
	e.applied = 10
	start = e.pendingReads[3].phaseStart
	before = monoclock.Now()
	e.resolveReadyReads()
	after = monoclock.Now()
	e.resolveReadyReads()
	require.Len(t, waits, 1)
	require.GreaterOrEqual(t, waits[0], before.Sub(start).Seconds())
	require.LessOrEqual(t, waits[0], after.Sub(start).Seconds())
	require.Len(t, requests[2].done, 1)
}

func TestPipelineReadPhaseObservers(t *testing.T) {
	t.Run("verify leader", func(t *testing.T) { checkPipelineReadPhases(t, false) })
	t.Run("linearizable read", func(t *testing.T) { checkPipelineReadPhases(t, true) })
}

func checkPipelineReadPhases(t *testing.T, waitApplied bool) {
	t.Helper()
	e := &Engine{pendingReads: map[uint64]readRequest{}, storagePipeline: &engineStoragePipeline{}}
	var indexes, waits []float64
	e.phases.ReadIndex = func(s float64) { indexes = append(indexes, s) }
	e.phases.AppliedWait = func(s float64) { waits = append(waits, s) }
	req := readRequest{id: 1, waitApplied: waitApplied, phaseStart: monoclock.Now().Add(-time.Second), done: make(chan readResult, 1)}
	e.pendingReads[1] = req
	before := monoclock.Now()
	state := etcdraft.ReadState{Index: 5, RequestCtx: encodeReadContext(1)}
	e.handlePipelineReadStates([]etcdraft.ReadState{state})
	start := e.pendingReads[1].phaseStart
	require.False(t, start.Before(before))
	e.handlePipelineReadStates([]etcdraft.ReadState{state, {Index: 5, RequestCtx: encodeReadContext(2)}})
	require.Equal(t, start, e.pendingReads[1].phaseStart)
	require.Len(t, indexes, 1)
	require.GreaterOrEqual(t, indexes[0], 1.0)
	e.resolveReadyReads()
	require.Empty(t, waits)
	pending := e.pendingReads[1]
	pending.phaseStart = start.Add(-time.Second)
	e.pendingReads[1] = pending
	e.applied = 5
	before = monoclock.Now()
	e.resolveReadyReads()
	after := monoclock.Now()
	require.Len(t, waits, 1)
	require.GreaterOrEqual(t, waits[0], before.Sub(pending.phaseStart).Seconds())
	require.LessOrEqual(t, waits[0], after.Sub(pending.phaseStart).Seconds())
	require.Len(t, req.done, 1)
}

func TestReadPhaseMissingClock(t *testing.T) {
	var got []float64
	record := func(s float64) { got = append(got, s) }
	start := monoclock.FromNanos(1)
	observeReadPhase(record, start, monoclock.Zero)
	observeReadPhase(record, monoclock.Zero, start)
	observeReadPhase(record, start, start.Add(time.Second))
	require.Equal(t, []float64{1}, got)
}

func TestPipelineApplyPhase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var samples []float64
		p := &engineStoragePipeline{observeApply: func(s float64) { samples = append(samples, s) }}
		task := &pipelineTask{}
		refreshed := &pipelineNormalConfiguration{}
		input := normalApplyInput{
			index: 1, data: encodeProposalEnvelope(1, []byte("payload")),
			cutover: func() uint64 { return 1 },
			fsm: &normalPhaseFSM{apply: func([]byte) any {
				time.Sleep(375 * time.Millisecond)
				return nil
			}},
		}
		require.NoError(t, p.applyPipelineNormalEntry(task, &input, refreshed))
		require.Equal(t, []float64{0.375}, samples)

		input.index = 2
		input.cutover = func() uint64 {
			time.Sleep(125 * time.Millisecond)
			return 1
		}
		require.ErrorIs(t, p.applyPipelineNormalEntry(task, &input, refreshed), ErrRaftUnwrapFailed)
		require.Equal(t, []float64{0.375, 0.125}, samples)
	})
}

func TestPipelineReadPhaseCancellation(t *testing.T) {
	for _, early := range []bool{true, false} {
		e := &Engine{pendingReads: map[uint64]readRequest{}, storagePipeline: &engineStoragePipeline{}}
		indexes, waits := 0, 0
		e.phases.ReadIndex = func(float64) { indexes++ }
		e.phases.AppliedWait = func(float64) { waits++ }
		ctx, cancel := context.WithCancel(t.Context())
		if early {
			cancel()
			e.cancelPendingRead(1)
		}
		req := readRequest{id: 1, ctx: ctx, phaseStart: monoclock.Now(), done: make(chan readResult, 1)}
		e.storePendingRead(req)
		e.handlePipelineReadStates([]etcdraft.ReadState{{Index: 5, RequestCtx: encodeReadContext(1)}})
		cancel()
		e.applied = 5
		e.resolveReadyReads()
		if early {
			require.Zero(t, indexes)
		} else {
			require.Equal(t, 1, indexes)
		}
		require.Zero(t, waits)
		require.Empty(t, e.pendingReads)
	}
}

func TestStoragePhaseBindings(t *testing.T) {
	dir := t.TempDir()
	_, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	journal := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, journal.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, journal)
	t.Cleanup(func() { _ = st.Close() })
	f := newMVCCPromotionTestFixture(t)
	issuer := *f.auth[1]
	issuer.group, issuer.lineage = initial.Binding.Group, initial.Binding.Lineage
	// Ignore real startup observations from the running engine.
	const applySample, readbackSample = 1234.5, 6789.5
	var mu sync.Mutex
	var applies, readbacks []float64
	record := func(dst *[]float64) func(float64) {
		return func(s float64) {
			if s == applySample || s == readbackSample {
				mu.Lock()
				*dst = append(*dst, s)
				mu.Unlock()
			}
		}
	}
	cfg.PhaseObservers.PipelineApply = record(&applies)
	cfg.PhaseObservers.WALReadback = record(&readbacks)
	cfg.peerMVCCAuth, cfg.asyncMVCCStorage = &issuer, true
	cfg.Transport = NewGRPCTransport(nil)
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	require.NotNil(t, e.storagePipeline)
	require.NotNil(t, e.storagePipeline.observeApply)
	require.NotNil(t, journal.observeReadback)
	e.storagePipeline.observeApply(applySample)
	journal.observeReadback(readbackSample)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []float64{applySample}, applies)
	require.Equal(t, []float64{readbackSample}, readbacks)
}
