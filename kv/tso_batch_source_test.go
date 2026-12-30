package kv

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type boundedBatchSource struct {
	fakeTSOAllocator
	minima []uint64
	err    error
}

func (s *boundedBatchSource) NextBatchAfter(ctx context.Context, n int, min uint64) (uint64, error) {
	s.minima = append(s.minima, min)
	if s.err != nil {
		return 0, s.err
	}
	s.nextBase = max(s.nextBase, min+1)
	return s.NextBatch(ctx, n)
}

func TestBatchSourceSelection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		refill, plain bool
		min, base     uint64
		want, calls   uint64
		minima        []uint64
		wantErr       error
	}{
		{"route at zero", false, false, 0, 1, 1, 1, nil, nil},
		{"route after minimum", false, false, 8, 1, 9, 1, []uint64{8}, nil},
		{"route below minimum", false, true, 8, 1, 0, 1, nil, ErrTxnCommitTSRequired},
		{"route at minimum", false, true, 8, 8, 0, 1, nil, ErrTxnCommitTSRequired},
		{"route above minimum", false, true, 8, 9, 9, 1, nil, nil},
		{"refill at zero", true, false, 0, 1, 1, 1, nil, nil},
		{"refill after minimum", true, false, 8, 1, 9, 1, []uint64{8}, nil},
		{"refill skips old batches", true, true, 8, 1, 9, 3, nil, nil},
		{"refill skips old slots", true, true, 8, 8, 9, 1, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &boundedBatchSource{}
			s.nextBase = tc.base
			var local TSOAllocator = s
			if tc.plain {
				local = &s.fakeTSOAllocator
			}
			var got uint64
			var err error
			if tc.refill {
				b, createErr := NewBatchAllocator(local, 4)
				require.NoError(t, createErr)
				got, err = b.NextAfter(t.Context(), tc.min)
			} else {
				a, createErr := NewLeaderRoutedTSOAllocator(local, newStubLeaderEngine())
				require.NoError(t, createErr)
				defer a.Close()
				r, e := a.tryLocalBatch(t.Context(), 4, tc.min, false, false, false)
				got, err = r.Base, e
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.calls, s.calls.Load())
			require.Equal(t, tc.minima, s.minima)
		})
	}
}

func TestBatchSourceSelectionAfterOptions(t *testing.T) {
	t.Parallel()
	initial := &fakeTSOAllocator{nextBase: 1}
	selected := &boundedBatchSource{err: context.Canceled}
	a, err := NewLeaderRoutedTSOAllocator(initial, newStubLeaderEngine(), func(a *LeaderRoutedTSOAllocator) { a.local = selected })
	require.NoError(t, err)
	defer a.Close()

	_, err = a.tryLocalBatch(t.Context(), 4, 8, true, true, true)
	require.ErrorIs(t, err, ErrTSOProtocolUnsupported)
	require.Empty(t, selected.minima)
	_, err = a.tryLocalBatch(t.Context(), 4, 8, false, false, false)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []uint64{8}, selected.minima)
	require.Zero(t, initial.calls.Load())
}

func TestBatchSourceSelectionPrefersReservations(t *testing.T) {
	t.Parallel()
	local := &runtimeTSOAllocator{state: &runtimeTSOState{}}
	a, err := NewLeaderRoutedTSOAllocator(local, newStubLeaderEngine())
	require.NoError(t, err)
	defer a.Close()
	for _, min := range []uint64{0, 8} {
		r, err := a.tryLocalBatch(t.Context(), 4, min, true, true, false)
		require.NoError(t, err)
		require.Equal(t, min+1, r.Base)
		require.Equal(t, 4, r.Count)
		require.True(t, r.CutoverActive)
		require.True(t, r.PhaseDActive)
	}
}

func BenchmarkTSOLocalBatchAfter(b *testing.B) {
	local := &runtimeTSOAllocator{state: &runtimeTSOState{}}
	a, err := NewLeaderRoutedTSOAllocator(struct {
		TSOAllocator
		tsoBatchAfterAllocator
	}{local, local}, newStubLeaderEngine())
	require.NoError(b, err)
	defer a.Close()
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := a.tryLocalBatch(ctx, 4, 8, false, false, false); err != nil {
			b.Fatal(err)
		}
	}
}
