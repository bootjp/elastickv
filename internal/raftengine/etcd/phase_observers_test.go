package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/stretchr/testify/require"
)

func TestReadPhaseObservers(t *testing.T) {
	e := &Engine{pendingReads: map[uint64]readRequest{}}
	indexes, waits := 0, 0
	e.phases.ReadIndex = func(s float64) { require.GreaterOrEqual(t, s, 0.0); indexes++ }
	e.phases.AppliedWait = func(s float64) { require.GreaterOrEqual(t, s, 0.0); waits++ }
	var requests []readRequest
	for id := uint64(1); id <= 3; id++ {
		requests = append(requests, readRequest{id: id, ctx: t.Context(), phaseStart: monoclock.Now(), waitApplied: id != 2, done: make(chan readResult, 1)})
	}
	first := e.storeReadIndexBatch(requests)
	e.cancelPendingRead(first)
	e.recordReadIndex(first, 10)
	e.recordReadIndex(3, 10)
	require.Equal(t, 2, indexes)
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
