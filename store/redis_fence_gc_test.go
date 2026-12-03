//go:build unix

package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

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
	st := openInternalRecordTrial(t, dir)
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

	report := redisFenceGCDiskComparison{compacted: measureInternalRecordTrial(t, st)}
	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	got, err := reopened.GetAt(ctx, keep, 2)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), got)
	reader, ok := reopened.(RedisFenceGCStateReader)
	require.True(t, ok)
	progress, err := reader.RedisFenceGCProgress(ctx)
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
	reopenedPebble, ok := reopened.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, reopenedPebble.Close())
	report.reopened = measureInternalRecordTrial(t, reopenedPebble)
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
