package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
)

func TestReadPhaseObservers(t *testing.T) {
	e := &Engine{pendingReads: map[uint64]readRequest{}}
	indexes, waits := 0, 0
	e.phases.ReadIndex = func(s float64) { require.GreaterOrEqual(t, s, 0.0); indexes++ }
	e.phases.AppliedWait = func(s float64) { require.GreaterOrEqual(t, s, 0.0); waits++ }
	var requests []readRequest
	for id := uint64(1); id <= 3; id++ {
		requests = append(requests, readRequest{id: id, ctx: t.Context(), phaseStart: monoclock.Now().Add(-time.Second), waitApplied: id != 2, done: make(chan readResult, 1)})
	}
	before := monoclock.Now()
	first := e.storeReadIndexBatch(requests)
	e.cancelPendingRead(first)
	e.recordReadIndex(first, 10)
	e.recordReadIndex(3, 10)
	require.Equal(t, 2, indexes)
	require.False(t, e.pendingReads[3].phaseStart.Before(before))
	require.Len(t, requests[1].done, 1)
	e.applied = 9
	e.resolveReadyReads()
	require.Zero(t, waits)
	e.applied = 10
	e.resolveReadyReads()
	e.resolveReadyReads()
	require.Equal(t, 1, waits)
	require.Len(t, requests[2].done, 1)
}

func TestPipelineReadPhaseObservers(t *testing.T) {
	e := &Engine{pendingReads: map[uint64]readRequest{}, storagePipeline: &engineStoragePipeline{}}
	var indexes, waits []float64
	e.phases.ReadIndex = func(s float64) { indexes = append(indexes, s) }
	e.phases.AppliedWait = func(s float64) { waits = append(waits, s) }
	req := readRequest{id: 1, phaseStart: monoclock.Now().Add(-time.Second), done: make(chan readResult, 1)}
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
	e.resolveReadyReads()
	require.Len(t, waits, 1)
	require.GreaterOrEqual(t, waits[0], 1.0)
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
	count := 0
	p := &engineStoragePipeline{observeApply: func(float64) { count++ }}
	task := &pipelineTask{}
	refreshed := &pipelineNormalConfiguration{}
	require.NoError(t, p.applyPipelineNormalEntry(task, &normalApplyInput{index: 1}, refreshed))
	require.Equal(t, 1, count)
	input := normalApplyInput{index: 2, data: encodeProposalEnvelope(1, []byte("payload")), cutover: func() uint64 { return 1 }}
	require.ErrorIs(t, p.applyPipelineNormalEntry(task, &input, refreshed), ErrRaftUnwrapFailed)
	require.Equal(t, 2, count)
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
	cfg.PhaseObservers.PipelineApply = func(float64) {}
	cfg.PhaseObservers.WALReadback = func(float64) {}
	cfg.peerMVCCAuth, cfg.asyncMVCCStorage = &issuer, true
	cfg.Transport = NewGRPCTransport(nil)
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	require.NotNil(t, e.storagePipeline)
	require.NotNil(t, e.storagePipeline.observeApply)
	require.NotNil(t, journal.observeReadback)
}
