//go:build unix

package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTxnDecisionGCResumesAtBatchBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	const retiredTS = 5000
	first := binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+strings.Repeat("a", 12<<10)), 1)
	deferred := binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+strings.Repeat("b", 12<<10)), 1)
	oversized := binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+"c"), 1)
	seedTxnDecisionHistory(t, st, oversized, retiredTS, internalRecordReclaimScanLimit)
	seedTxnDecisionHistory(t, st, first, retiredTS, 200)
	seedTxnDecisionHistory(t, st, deferred, retiredTS, 200)
	st.SetMinRetainedTS(retiredTS)

	page, err := st.PlanTxnDecisionGC(ctx, nil, retiredTS, true)
	require.NoError(t, err)
	require.Len(t, page.Candidates, 3)
	result, err := st.ReclaimTxnDecisionGC(ctx, page.Candidates, nil)
	require.NoError(t, err)
	require.Zero(t, result.Oversized)
	require.Equal(t, encodeKey(deferred, retiredTS), result.ResumeCursor)
	assertTxnDecisionVersionPresence(t, st, first, retiredTS, false)
	assertTxnDecisionVersionPresence(t, st, deferred, retiredTS, true)
	assertTxnDecisionVersionPresence(t, st, oversized, retiredTS, true)
	assertTxnDecisionVersionPresence(t, st, oversized, 1, true)

	page, err = st.PlanTxnDecisionGC(ctx, result.ResumeCursor, retiredTS, true)
	require.NoError(t, err)
	require.Equal(t, []InternalRecordTombstone{
		{Key: deferred, CommitTS: retiredTS},
		{Key: oversized, CommitTS: retiredTS},
	}, page.Candidates)
	result, err = st.ReclaimTxnDecisionGC(ctx, page.Candidates, nil)
	require.NoError(t, err)
	require.Empty(t, result.ResumeCursor)
	require.Equal(t, 1, result.Oversized)
	assertTxnDecisionVersionPresence(t, st, deferred, retiredTS, false)
	assertTxnDecisionVersionPresence(t, st, oversized, retiredTS, true)
	assertTxnDecisionVersionPresence(t, st, oversized, 1, true)
}

func seedTxnDecisionHistory(t *testing.T, st *pebbleStore, key []byte, retiredTS uint64, olderVersions int) {
	t.Helper()
	batch := st.db.NewBatch()
	defer func() { require.NoError(t, batch.Close()) }()
	for i := range olderVersions {
		require.NoError(t, batch.Set(encodeKey(key, uint64(i+1)), encodeValue(nil, false, 0, encStateCleartext), nil))
	}
	tombstone := encodeValue([]byte(txnDecisionGCTombstone), true, 0, encStateCleartext)
	require.NoError(t, batch.Set(encodeKey(key, retiredTS), tombstone, nil))
	require.NoError(t, batch.Commit(pebble.Sync))
}

func assertTxnDecisionVersionPresence(t *testing.T, st *pebbleStore, key []byte, ts uint64, want bool) {
	t.Helper()
	present, err := st.CommittedVersionAt(t.Context(), key, ts)
	require.NoError(t, err)
	require.Equal(t, want, present)
}

func TestTxnDecisionGCCompactionAndReopen(t *testing.T) {
	control := txnDecisionGCDiskTrial(t, false)
	reclaimed := txnDecisionGCDiskTrial(t, true)
	t.Logf("control after compaction=%+v after reopen=%+v; GC after compaction=%+v after reopen=%+v",
		control.compacted, control.reopened, reclaimed.compacted, reclaimed.reopened)
	require.Less(t, reclaimed.reopened.SST, control.reopened.SST)
	require.Less(t, reclaimed.reopened.Allocated, control.reopened.Allocated)
}

type txnDecisionGCDiskReport struct {
	compacted internalRecordDiskBytes
	reopened  internalRecordDiskBytes
}

func txnDecisionGCDiskTrial(t *testing.T, reclaim bool) txnDecisionGCDiskReport {
	t.Helper()
	const count, start, decision, reserved = 2048, 100, 200, 201
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "pebble")
	st := openInternalRecordTrial(t, dir)

	rows := make([]*KVPairMutation, 0, count+1)
	for i := range count {
		prefix, value := txnDecisionCommitPrefix, binary.BigEndian.AppendUint64([]byte{1}, decision)
		if i%2 == 1 {
			prefix, value = txnDecisionRollbackPrefix, []byte{1}
		}
		key := fmt.Appendf([]byte(prefix), "primary/%08x/%08x", uint32(i)*2654435761, uint32(i)*2246822519)
		rows = append(rows, &KVPairMutation{Op: OpTypePut, Key: binary.BigEndian.AppendUint64(key, start), Value: value})
	}
	rows = append(rows, &KVPairMutation{Op: OpTypePut, Key: []byte("live"), Value: []byte("value")})
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, rows, nil, start, decision, 1))
	// This decision's stored version is newer than the retired interval.
	keep := binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+"keep"), reserved)
	require.NoError(t, st.PutAt(ctx, keep, binary.BigEndian.AppendUint64([]byte{1}, reserved+1), reserved+1, 0))
	st.SetMinRetainedTS(decision)
	if reclaim {
		reclaimTxnDecisionDiskTrial(t, st, decision)
	}
	compactInternalRecordTrial(t, st)
	require.NoError(t, st.Close())
	report := txnDecisionGCDiskReport{compacted: measureInternalRecordTrial(t, st, dir)}
	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	found, err := reopened.CommittedVersionAt(ctx, rows[0].Key, decision)
	require.NoError(t, err)
	require.Equal(t, !reclaim, found)
	if reclaim {
		_, err := reopened.GetAt(ctx, rows[count-1].Key, math.MaxUint64)
		require.ErrorIs(t, err, ErrTxnDecisionRetired)
		_, err = GetVersionAt(ctx, reopened, rows[count-1].Key, math.MaxUint64)
		require.ErrorIs(t, err, ErrTxnDecisionRetired)
	}
	_, err = reopened.GetAt(ctx, keep, math.MaxUint64)
	require.NoError(t, err)
	value, err := reopened.GetAt(ctx, []byte("live"), math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)
	version, err := GetVersionAt(ctx, reopened, []byte("live"), math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), version.Value)
	require.EqualValues(t, decision, version.TS)
	reopenedPebble, ok := reopened.(*pebbleStore)
	require.True(t, ok)
	// A flush can finish before obsolete SST files have been removed.
	// Drive the same full-range compactions in both arms.
	for range 3 {
		compactInternalRecordTrial(t, reopenedPebble)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		m := reopenedPebble.db.Metrics()
		require.Zero(c, m.Compact.NumInProgress)
		require.Zero(c, m.Table.ObsoleteSize)
	}, 5*time.Second, 25*time.Millisecond)
	live := reopenedPebble.db.Metrics().Total().TablesSize
	require.NoError(t, reopenedPebble.Close())
	report.reopened = measureInternalRecordTrial(t, reopenedPebble, dir)
	require.EqualValues(t, live, report.reopened.SST)
	return report
}

func reclaimTxnDecisionDiskTrial(t *testing.T, st *pebbleStore, floor uint64) {
	t.Helper()
	ctx := t.Context()
	state := TxnDecisionGCState{Groups: []uint64{1, 2}, Floor: floor, DrainedIndex: 2, RetiredIndex: 3}
	for index := uint64(4); !state.Done; index++ {
		page, err := st.PlanTxnDecisionGC(ctx, state.Cursor, floor, false)
		require.NoError(t, err)
		state.Cursor, state.Done = page.Cursor, len(page.Cursor) == 0
		require.NoError(t, st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			if err := st.StageTxnDecisionGCTombstones(tx, page.Candidates); err != nil {
				return err
			}
			return st.StageTxnDecisionGCState(tx, state)
		}))
		if len(page.Candidates) != 0 {
			_, err := st.ReclaimTxnDecisionGC(ctx, page.Candidates, func() error { return context.Canceled })
			require.ErrorIs(t, err, context.Canceled)
			for _, candidate := range page.Candidates {
				present, err := st.CommittedVersionAt(ctx, candidate.Key, candidate.CommitTS)
				require.NoError(t, err)
				require.True(t, present)
			}
		}
		_, err = st.ReclaimTxnDecisionGC(ctx, page.Candidates, nil)
		require.NoError(t, err)
	}
}
