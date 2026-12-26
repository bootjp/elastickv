//go:build unix

package store

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRedisFenceGCPlansNULHeavyKeysInBothFormats(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			st := openTestMemComparableStore(t, format)
			stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
			prefix := []byte("!redis|txn-wide-hash|")
			keyA := append(append(bytes.Clone(prefix), bytes.Repeat([]byte{0}, 40<<10)...), 'a')
			keyB := append(append(bytes.Clone(prefix), bytes.Repeat([]byte{0}, 40<<10)...), 'b')
			for _, key := range [][]byte{keyA, keyB} {
				require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
			}
			st.SetMinRetainedTS(3)
			first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
			require.NoError(t, err)
			if len(first.Candidates) != 2 {
				t.Fatalf("got %d candidates, want two", len(first.Candidates))
			}
			require.True(t, bytes.Equal(keyA, first.Candidates[0].Key))
			require.True(t, bytes.Equal(keyB, first.Candidates[1].Key))
			require.NoError(t, validateRedisFenceGCBatch(RedisFenceGCBatch{Candidates: first.Candidates, NextCursor: first.Cursor}))
			require.Empty(t, first.Cursor)
		})
	}
}

func TestRedisFenceGCCursorDoesNotSkipNULHeavySiblingAtScanLimit(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			st := openTestMemComparableStore(t, format)
			stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
			prefix := []byte("!redis|txn-wide-hash|")
			for i := range redisFenceGCScanLimit {
				key := fmt.Appendf(bytes.Clone(prefix), "a%04d", i)
				require.NoError(t, st.PutAt(t.Context(), key, []byte("not a fence"), 2, 0))
			}
			shared := append(append(bytes.Clone(prefix), 'z'), bytes.Repeat([]byte{0}, 40<<10)...)
			oversized := append(bytes.Clone(shared), bytes.Repeat([]byte{'a'}, 26<<10)...)
			eligible := append(bytes.Clone(shared), 'b')
			require.NoError(t, st.PutAt(t.Context(), oversized, []byte("not a fence"), 2, 0))
			require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
			st.SetMinRetainedTS(3)
			page, err := st.PlanRedisFenceGC(t.Context(), nil, false)
			require.NoError(t, err)
			require.NotEmpty(t, page.Cursor)
			next, err := st.PlanRedisFenceGC(t.Context(), page.Cursor, false)
			require.NoError(t, err)
			if len(next.Candidates) != 1 {
				t.Fatalf("got %d candidates, want one", len(next.Candidates))
			}
			require.Equal(t, uint64(2), next.Candidates[0].CommitTS)
			require.True(t, bytes.Equal(eligible, next.Candidates[0].Key))
		})
	}
}

func TestRedisFenceGCAdvancesAcrossLargeKeys(t *testing.T) {
	for _, size := range []int{70 << 10, 130 << 10} {
		t.Run(fmt.Sprintf("key-%d", size), func(t *testing.T) {
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
			prefix := []byte("!redis|txn-wide-hash|")
			count := 40
			if size < redisFenceGCMaxLogicalKeyBytes {
				count = 96
			}
			for i := range count {
				key := fmt.Appendf(append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, size)...), "%04d", i)
				require.NoError(t, st.PutAt(t.Context(), key, []byte("not a fence"), 2, 0))
			}
			eligible := append(bytes.Clone(prefix), 'z')
			require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
			st.SetMinRetainedTS(3)
			var cursor []byte
			resetCursor := size > redisFenceGCMaxLogicalKeyBytes
			for range 10 {
				page, err := st.PlanRedisFenceGC(t.Context(), cursor, false)
				require.NoError(t, err)
				if len(page.Candidates) != 0 {
					require.Len(t, page.Candidates, 1)
					require.True(t, bytes.Equal(eligible, page.Candidates[0].Key))
					return
				}
				require.NotEmpty(t, page.Cursor)
				if resetCursor {
					require.True(t, page.Cursor[0] == redisFenceGCOpaqueCursor || page.Cursor[0] == redisFenceGCExclusiveCursor)
					st.redisFenceCursorMu.Lock()
					clear(st.redisFenceCursors[redisFenceGCLogicalMode])
					st.redisFenceCursorMu.Unlock()
					resetCursor = false
				}
				cursor = page.Cursor
			}
			t.Fatal("GC did not reach the eligible key")
		})
	}
}

func TestRedisFenceGCLegacyMaximumPreviouslySupportedKey(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	key := append([]byte("!redis|txn-wide-hash|"), bytes.Repeat([]byte{'a'}, 65528-len("!redis|txn-wide-hash|"))...)
	require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	page, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, page.Candidates, 1)
	require.True(t, bytes.Equal(key, page.Candidates[0].Key))
}

func TestRedisFenceGCLegacyLargeCandidatesKeepBatchWithinLimit(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	for i := range 3 {
		key := fmt.Appendf(append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, 65528-len(prefix)-1)...), "%d", i)
		require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	}
	st.SetMinRetainedTS(3)
	var cursor []byte
	for pageNumber := range 3 {
		page, err := st.PlanRedisFenceGC(t.Context(), cursor, false)
		require.NoError(t, err)
		if len(page.Candidates) != 1 {
			t.Fatalf("page %d has %d candidates, want one", pageNumber, len(page.Candidates))
		}
		require.NoError(t, validateRedisFenceGCBatch(RedisFenceGCBatch{Candidates: page.Candidates, NextCursor: page.Cursor}))
		cursor = page.Cursor
	}
	require.Empty(t, cursor)
}

func TestRedisFenceGCSingletonCandidateUsesWholeBatch(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	key := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix))...)
	require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	page, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, page.Candidates, 1)
	require.NoError(t, validateRedisFenceGCBatch(RedisFenceGCBatch{Candidates: page.Candidates, NextCursor: page.Cursor}))
}

func TestRedisFenceGCLargeOlderVersionDoesNotPinSweep(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	old := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix))...)
	eligible := append(bytes.Clone(prefix), 'z')
	require.NoError(t, st.PutAt(t.Context(), old, []byte(RedisFenceValue), 2, 0))
	require.NoError(t, st.PutAt(t.Context(), old, []byte("newer"), 4, 0))
	require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, first.Candidates, 1)
	require.True(t, bytes.Equal(old, first.Candidates[0].Key))
	progress = stageRedisFenceGCForTest(t, st, 2, RedisFenceGCBatch{
		ExpectedSequence: progress.Sequence, Candidates: first.Candidates,
	})
	require.Zero(t, progress.Retired)
	second, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(eligible, second.Candidates[0].Key))
}

func TestRedisFenceGCLargeCandidateRewriteDoesNotPinLaterKey(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	large := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix))...)
	later := append(bytes.Clone(prefix), 'z')
	require.NoError(t, st.PutAt(t.Context(), large, []byte(RedisFenceValue), 2, 0))
	require.NoError(t, st.PutAt(t.Context(), later, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, first.Candidates, 1)
	require.Empty(t, first.Cursor)
	require.True(t, bytes.Equal(large, first.Candidates[0].Key))

	// A rewrite between planning and Raft apply makes the first retirement a
	// no-op. The next plan must still reach the unrelated key.
	require.NoError(t, st.PutAt(t.Context(), large, []byte(RedisFenceValue), 4, 0))
	st.SetMinRetainedTS(5)
	progress = stageRedisFenceGCForTest(t, st, 2, RedisFenceGCBatch{
		ExpectedSequence: progress.Sequence, Candidates: first.Candidates,
	})
	require.Zero(t, progress.Retired)
	second, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(later, second.Candidates[0].Key))
}

func TestRedisFenceGCMultipleLargeRewritesDoNotPinLaterKey(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	makeLarge := func(suffix byte) []byte {
		return append(append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix)-1)...), suffix)
	}
	a, b, later := makeLarge('a'), makeLarge('b'), append(bytes.Clone(prefix), 'z')
	for _, key := range [][]byte{a, b, later} {
		require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	}
	st.SetMinRetainedTS(3)
	for i, key := range [][]byte{a, b} {
		page, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
		require.NoError(t, err)
		require.Len(t, page.Candidates, 1)
		require.True(t, bytes.Equal(key, page.Candidates[0].Key))
		require.Empty(t, page.Cursor)
		require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), uint64(4+2*i), 0))
		st.SetMinRetainedTS(uint64(5 + 2*i))
		progress = stageRedisFenceGCForTest(t, st, uint64(2+i), RedisFenceGCBatch{
			ExpectedSequence: progress.Sequence, Candidates: page.Candidates,
		})
	}
	require.Zero(t, progress.Retired)
	page, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, page.Candidates, 1)
	require.True(t, bytes.Equal(later, page.Candidates[0].Key))
}

func TestRedisFenceGCFilteredLargeCandidateDoesNotPinOwnedKey(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	makeLarge := func(suffix byte) []byte {
		return append(append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix)-1)...), suffix)
	}
	a, filtered, owned := makeLarge('a'), makeLarge('b'), append(bytes.Clone(prefix), 'z')
	for _, key := range [][]byte{a, filtered, owned} {
		require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	}
	st.SetMinRetainedTS(3)
	first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, first.Candidates, 1)
	require.NoError(t, st.PutAt(t.Context(), a, []byte(RedisFenceValue), 4, 0))
	st.SetMinRetainedTS(5)
	progress = stageRedisFenceGCForTest(t, st, 2, RedisFenceGCBatch{
		ExpectedSequence: progress.Sequence, Candidates: first.Candidates,
	})
	second, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(filtered, second.Candidates[0].Key))
	// The FSM removes the unowned candidate before calling the store, but
	// carries the original key in the Raft apply context.
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 3, func(ctx context.Context) error {
		ctx = WithRedisFenceGCOriginalCandidate(ctx, filtered)
		var err error
		progress, err = st.StageRedisFenceGC(ctx, RedisFenceGCBatch{ExpectedSequence: progress.Sequence})
		return err
	}))
	third, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, third.Candidates, 1)
	require.True(t, bytes.Equal(owned, third.Candidates[0].Key))
}

func TestRedisFenceGCScanTimeBudgetLeavesWorkerTime(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	require.NoError(t, st.PutAt(t.Context(), append(bytes.Clone(prefix), 'a'), []byte("not a fence"), 2, 0))
	eligible := append(bytes.Clone(prefix), 'b')
	require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	started := time.Now().Add(-redisFenceGCScanTimeLimit - time.Millisecond)
	first, err := st.scanRedisFenceGCWithStart(ctx, nil, 0, 3, false, started)
	require.NoError(t, err)
	require.NotEmpty(t, first.Cursor)
	require.Equal(t, byte(redisFenceGCExclusiveCursor), first.Cursor[0])
	require.NoError(t, ctx.Err())
	second, err := st.PlanRedisFenceGC(t.Context(), first.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(eligible, second.Candidates[0].Key))
}

func TestRedisFenceGCConsumesKeyBeyondScanByteBudget(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	large := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, redisFenceGCScanByteLimit+1)...)
	eligible := append(bytes.Clone(prefix), 'z')
	require.NoError(t, st.PutAt(t.Context(), large, []byte("not a fence"), 2, 0))
	require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.NotEmpty(t, first.Cursor)
	second, err := st.PlanRedisFenceGC(t.Context(), first.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(eligible, second.Candidates[0].Key))
}

func TestRedisFenceGCYieldsBeforeWorkerDeadline(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	require.NoError(t, st.PutAt(t.Context(), append(bytes.Clone(prefix), 'a'), []byte("not a fence"), 2, 0))
	eligible := append(bytes.Clone(prefix), 'b')
	require.NoError(t, st.PutAt(t.Context(), eligible, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(3)
	ctx, cancel := context.WithTimeout(t.Context(), redisFenceGCDeadlineReserve/2)
	defer cancel()
	first, err := st.PlanRedisFenceGC(ctx, nil, false)
	require.NoError(t, err)
	require.NotEmpty(t, first.Cursor)
	second, err := st.PlanRedisFenceGC(t.Context(), first.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(eligible, second.Candidates[0].Key))
}

func TestRedisFenceGCLogicalCursorChurnKeepsPhysicalCursor(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	prefix := []byte("!redis|txn-wide-hash|")
	long := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes)...)
	physical := st.keys.point(long, 2)
	token := st.redisFenceGCCursor(physical, 0, true, false)
	for i := range redisFenceGCCursorCacheLimit + 2 {
		key := fmt.Appendf(append(bytes.Clone(prefix), bytes.Repeat([]byte{'b'}, MaxRedisFenceGCBatchBytes)...), "%d", i)
		st.redisFenceGCCursor(st.keys.point(key, 2), 0, false, false)
	}
	seek, err := st.redisFenceGCSeekCursor(token, true)
	require.NoError(t, err)
	require.True(t, bytes.Equal(physical, seek))
}

func TestRedisFenceGCPhysicalCursorPassesMaxSizeUnreclaimedFence(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	prefix := []byte("!redis|txn-wide-hash|")
	large := append(bytes.Clone(prefix), bytes.Repeat([]byte{'a'}, MaxRedisFenceGCBatchBytes-len(prefix))...)
	later := append(bytes.Clone(prefix), 'z')
	for _, key := range [][]byte{large, later} {
		require.NoError(t, st.PutAt(t.Context(), key, []byte(RedisFenceValue), 2, 0))
	}
	st.SetMinRetainedTS(3)
	for index := uint64(2); index <= 3; index++ {
		page, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
		require.NoError(t, err)
		require.Len(t, page.Candidates, 1)
		progress = stageRedisFenceGCForTest(t, st, index, RedisFenceGCBatch{
			ExpectedSequence: progress.Sequence, NextCursor: page.Cursor, Candidates: page.Candidates,
		})
	}
	require.EqualValues(t, 2, progress.Retired)
	// A newer live version prevents local cleanup of the large tombstone.
	require.NoError(t, st.PutAt(t.Context(), large, []byte(RedisFenceValue), 4, 0))
	st.SetMinRetainedTS(5)
	var cursor []byte
	foundLater := false
	for range 4 {
		page, err := st.PlanRedisFenceGC(t.Context(), cursor, true)
		require.NoError(t, err)
		if len(page.Candidates) == 0 && len(page.Cursor) == 0 {
			break
		}
		require.NoError(t, st.ReclaimRedisFenceGC(t.Context(), page.Candidates))
		for _, candidate := range page.Candidates {
			foundLater = foundLater || bytes.Equal(candidate.Key, later)
		}
		if !foundLater {
			require.NotEmpty(t, page.Cursor, "physical cursor must outlive an unreclaimed maximum-sized candidate")
		}
		cursor = page.Cursor
		if foundLater {
			break
		}
	}
	require.True(t, foundLater)
	exists, err := st.CommittedVersionAt(t.Context(), later, 2)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestRedisFenceGCCompactionAgainstControl(t *testing.T) {
	control := runRedisFenceGCDiskComparison(t, false)
	reclaimed := runRedisFenceGCDiskComparison(t, true)
	t.Logf("control after compaction=%+v after reopen=%+v; GC after compaction=%+v after reopen=%+v",
		control.compacted, control.reopened, reclaimed.compacted, reclaimed.reopened)
	require.Less(t, reclaimed.compacted.SST, control.compacted.SST)
	require.Less(t, reclaimed.reopened.Allocated, control.reopened.Allocated)
}

func TestRedisFenceGCIgnoresOverlappingKeyPrefixes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("!redis|txn-wide-set|prefix")
	require.NoError(t, st.PutAt(ctx, []byte("seed"), nil, 1, 0))
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	require.NoError(t, st.PutAt(ctx, key, []byte(RedisFenceValue), 2, 0))
	aliases := make([]*KVPairMutation, 0, 2*internalRecordReclaimScanLimit)
	for _, ts := range []uint64{^uint64(0), 0} {
		for i := range internalRecordReclaimScanLimit {
			alias := fmt.Appendf(encodeKey(key, ts), "%08x", i)
			aliases = append(aliases, &KVPairMutation{Op: OpTypePut, Key: alias})
		}
	}
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, aliases, nil, 2, 3, 2))
	st.SetMinRetainedTS(3)
	candidate := RedisFenceRetirement{Key: key, CommitTS: 2}
	progress = stageRedisFenceGCForTest(t, st, 3, RedisFenceGCBatch{ExpectedSequence: progress.Sequence, Candidates: []RedisFenceRetirement{candidate}})
	require.EqualValues(t, 1, progress.Retired)
	require.NoError(t, st.ReclaimRedisFenceGC(ctx, []RedisFenceRetirement{candidate}))
	present, err := st.CommittedVersionAt(ctx, key, 2)
	require.NoError(t, err)
	require.False(t, present)
	for _, alias := range []*KVPairMutation{aliases[0], aliases[len(aliases)-1]} {
		present, err := st.CommittedVersionAt(ctx, alias.Key, 3)
		require.NoError(t, err)
		require.True(t, present)
	}
}

type redisFenceGCDiskComparison struct {
	compacted internalRecordDiskBytes
	reopened  internalRecordDiskBytes
}

func runRedisFenceGCDiskComparison(t *testing.T, gc bool) redisFenceGCDiskComparison {
	t.Helper()
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "pebble")
	opened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	keep := []byte("user-key")
	require.NoError(t, st.PutAt(ctx, keep, []byte("value"), 1, 0))
	index := uint64(1)
	if gc {
		stageRedisFenceGCForTest(t, st, index, RedisFenceGCBatch{})
	}
	records := make([]*KVPairMutation, 2048)
	for i := range records {
		key := fmt.Appendf([]byte("!redis|txn-wide-list|"), "%08x/%08x/%08x", uint32(i), uint32(i)*2654435761, uint32(i)*2246822519)
		records[i] = &KVPairMutation{Op: OpTypePut, Key: key, Value: []byte(RedisFenceValue)}
	}
	index++
	require.NoError(t, st.ApplyMutationsRaftAtFenced(ctx, records, nil, 1, 2, index))
	compactInternalRecordTrial(t, st)
	require.NoError(t, st.Compact(ctx, 2))
	if gc {
		applyFullRedisFenceGCSweep(t, st, index, len(records))
	}
	compactInternalRecordTrial(t, st)
	require.NoError(t, st.Close())

	report := redisFenceGCDiskComparison{compacted: measureInternalRecordTrial(t, dir)}
	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	got, err := reopened.GetAt(ctx, keep, 2)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), got)
	reopenedPebble, ok := reopened.(*pebbleStore)
	require.True(t, ok)
	progress, err := reopenedPebble.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	_, err = reopened.GetAt(ctx, records[0].Key, 2)
	if gc {
		require.EqualValues(t, len(records), progress.Retired)
		require.ErrorIs(t, err, ErrKeyNotFound)
		found, err := reopened.CommittedVersionAt(ctx, records[0].Key, 2)
		require.NoError(t, err)
		require.False(t, found, "physical version is absent after reopen")
	} else {
		require.NoError(t, err)
	}
	// Open queues obsolete WALs for deletion. Wait in both trials so the
	// directory walk measures the same point in the cleanup lifecycle.
	reopenedPebble.db.TestOnlyWaitForCleaning()
	report.reopened = measureInternalRecordTrial(t, dir)
	return report
}

func applyFullRedisFenceGCSweep(t *testing.T, st *pebbleStore, index uint64, want int) {
	t.Helper()
	ctx := t.Context()
	progress, err := st.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	for range want {
		page, err := st.PlanRedisFenceGC(ctx, progress.Cursor, false)
		require.NoError(t, err)
		index++
		progress = stageRedisFenceGCForTest(t, st, index, RedisFenceGCBatch{
			ExpectedSequence: progress.Sequence, NextCursor: page.Cursor, Candidates: page.Candidates,
		})
		if len(progress.Cursor) == 0 {
			break
		}
	}
	require.EqualValues(t, want, progress.Retired)
	var cursor []byte
	for range want {
		page, err := st.PlanRedisFenceGC(ctx, cursor, true)
		require.NoError(t, err)
		require.NoError(t, st.ReclaimRedisFenceGC(ctx, page.Candidates))
		cursor = page.Cursor
		if len(cursor) == 0 {
			break
		}
	}
	require.Empty(t, cursor)
}

func stageRedisFenceGCForTest(t *testing.T, st *pebbleStore, index uint64, cmd RedisFenceGCBatch) RedisFenceGCProgress {
	t.Helper()
	var progress RedisFenceGCProgress
	require.NoError(t, st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		var err error
		progress, err = st.StageRedisFenceGC(ctx, cmd)
		return err
	}))
	return progress
}

func TestRedisFenceGCPreservesReplacementAndLegacyValue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	legacy := []byte("!redis|txn-wide-set|legacy")
	current := []byte("!redis|txn-wide-list|replace")
	hash := []byte("!redis|txn-wide-hash|replace")
	require.NoError(t, st.PutAt(ctx, legacy, nil, 1, 0))
	progress := stageRedisFenceGCForTest(t, st, 1, RedisFenceGCBatch{})
	require.NoError(t, st.PutAt(ctx, legacy, nil, 2, 0))
	require.NoError(t, st.PutAt(ctx, current, []byte(RedisFenceValue), 2, 0))
	st.SetMinRetainedTS(2)
	page, err := st.PlanRedisFenceGC(ctx, nil, false)
	require.NoError(t, err)
	require.Equal(t, []RedisFenceRetirement{{Key: current, CommitTS: 2}}, page.Candidates)
	// The logical key changes type and both of its affected fences get new
	// versions after the leader observes the old list fence.
	require.NoError(t, st.ApplyMutationsRaftAtFenced(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: current, Value: []byte(RedisFenceValue)},
		{Op: OpTypePut, Key: hash, Value: []byte(RedisFenceValue)},
	}, nil, 2, 3, 2))
	progress = stageRedisFenceGCForTest(t, st, 3, RedisFenceGCBatch{ExpectedSequence: progress.Sequence, Candidates: page.Candidates})
	require.Zero(t, progress.Retired)
	for _, key := range [][]byte{current, hash} {
		got, err := st.GetAt(ctx, key, 3)
		require.NoError(t, err)
		require.Equal(t, []byte(RedisFenceValue), got)
	}
	_, err = st.GetAt(ctx, legacy, 3)
	require.NoError(t, err)
}

func TestInheritedRedisFenceFloorIsVirtualAndAtomic(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	fence := []byte(RedisFencePrefixes()[2] + "key")
	const floor = 80
	require.ErrorIs(t, st.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		require.NoError(t, st.StageInheritedRedisFenceFloor(tx, floor))
		return ErrMigrationOwnership
	}), ErrMigrationOwnership)
	require.Zero(t, st.LastCommitTS())
	_, exists, err := st.LatestCommitTS(ctx, fence)
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		return st.StageInheritedRedisFenceFloor(tx, floor)
	}))
	require.EqualValues(t, floor, st.LastCommitTS())
	latest, exists, err := st.LatestCommitTS(ctx, fence)
	require.NoError(t, err)
	require.True(t, exists)
	require.EqualValues(t, floor, latest)
	exists, err = st.CommittedVersionAt(ctx, fence, floor)
	require.NoError(t, err)
	require.False(t, exists)

	_, exists, err = st.LatestCommitTS(ctx, []byte("ordinary-key"))
	require.NoError(t, err)
	require.False(t, exists)
}
