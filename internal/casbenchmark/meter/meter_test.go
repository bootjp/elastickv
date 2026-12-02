package meter

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWindowTransitionsAndConcurrentCounts(t *testing.T) {
	t.Setenv("ELASTICKV_CAS_BENCH_PREPARE", "")
	require.False(t, Begin(""))
	require.True(t, Begin(t.Name()))
	t.Cleanup(func() { End(t.Name()) })
	require.False(t, Begin("replacement"))
	_, ok := End("wrong")
	require.False(t, ok)
	const workers = 8
	const increments = 1000
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range increments {
				Count("test", 1)
			}
		})
	}
	wg.Wait()
	result, ok := End(t.Name())
	require.True(t, ok)
	require.Equal(t, uint64(workers*increments), result.Counters["test"])
	require.Positive(t, result.ElapsedNS)
	require.False(t, result.StartedUTC.IsZero())
	require.Equal(t, "UTC", result.StartedUTC.Location().String())
	require.True(t, result.CPUValid)
	Count("outside", 1)
	require.True(t, Begin("next"))
	result, ok = End("next")
	require.True(t, ok)
	require.Empty(t, result.Counters)
}

func TestPreparationCannotProduceMeasurement(t *testing.T) {
	t.Setenv("ELASTICKV_CAS_BENCH_PREPARE", "1")
	require.True(t, Preparing())
	require.False(t, Begin(t.Name()))
	_, ok := End(t.Name())
	require.False(t, ok)
}

func TestAdaptiveCASModeIsExplicit(t *testing.T) {
	adaptiveCAS.Store(false)
	t.Cleanup(func() { adaptiveCAS.Store(false) })
	require.Equal(t, "apply-only", casMode())
	t.Setenv("ELASTICKV_CAS_BENCH_APPLY_ONLY", "1")
	require.True(t, ApplyOnlyCAS())
	t.Setenv("ELASTICKV_CAS_BENCH_APPLY_ONLY", "")
	require.False(t, ApplyOnlyCAS())
	EnableAdaptiveCAS()
	require.Equal(t, "adaptive-precheck-key-admission-follower-batch", casMode())
}

func TestSteadyCounterDoesNotAllocate(t *testing.T) {
	t.Setenv("ELASTICKV_CAS_BENCH_PREPARE", "")
	require.True(t, Begin(t.Name()))
	t.Cleanup(func() { End(t.Name()) })
	Count("known", 1)
	require.Zero(t, testing.AllocsPerRun(100, func() { Count("known", 1) }))
}
