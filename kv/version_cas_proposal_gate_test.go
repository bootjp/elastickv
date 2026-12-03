package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCASProposalGateRechecksWaitingContenders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gate := newCASProposalGate(16)
	closed := make(chan struct{})
	key := [32]byte{1}
	release, err := gate.acquire(ctx, closed, key, func() bool { return false })
	require.NoError(t, err)
	var head atomic.Uint64
	head.Store(10)
	checked := make(chan struct{}, 16)
	results := make(chan error, 7)
	for range 7 {
		go func() {
			_, err := gate.acquire(ctx, closed, key, func() bool {
				checked <- struct{}{}
				return head.Load() != 10
			})
			results <- err
		}()
	}
	for range 7 {
		select {
		case <-checked:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Empty(t, results, "matching hints cannot create additional in-flight proposals for this key")
	head.Store(20)
	release()
	release()
	for range 7 {
		select {
		case err := <-results:
			require.True(t, IsCertifiedCASPrecheckMismatch(err), "%v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Empty(t, gate.active)
	require.Empty(t, gate.slots)
}

func TestCASProposalGateBoundsAndIndependentKeys(t *testing.T) {
	gate := newCASProposalGate(2)
	closed := make(chan struct{})
	check := func() bool { return false }
	first, err := gate.acquire(t.Context(), closed, [32]byte{1}, check)
	require.NoError(t, err)
	second, err := gate.acquire(t.Context(), closed, [32]byte{2}, check)
	require.NoError(t, err, "unrelated keys keep their proposal concurrency")
	_, err = gate.acquire(t.Context(), closed, [32]byte{3}, check)
	require.ErrorIs(t, err, ErrVersionCASUnavailable)
	require.False(t, IsCertifiedCASMismatch(err))
	first()
	second()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = gate.acquire(ctx, closed, [32]byte{1}, func() bool { t.Fatal("must not read after cancellation"); return true })
	require.ErrorIs(t, err, context.Canceled)
	close(closed)
	_, err = gate.acquire(t.Context(), closed, [32]byte{1}, check)
	require.ErrorIs(t, err, errShuttingDown)
	require.Empty(t, gate.active)
	require.Empty(t, gate.slots)
}
