//go:build unix

package store

import (
	"bytes"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReclaimInternalRecordPreservesNewVersionAndPrefixNeighbor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	key := []byte("!redis|txn-wide-list|example")
	// This distinct user key sorts between the TS 20 and TS 10
	// encodings of key. A Pebble range delete would also remove it.
	neighbor := encodeKey(key, 15)
	require.NoError(t, st.PutAt(ctx, key, nil, 10, 0))
	require.NoError(t, st.PutAt(ctx, neighbor, []byte("keep"), 15, 0))
	require.NoError(t, st.DeleteAt(ctx, key, 20))
	expected := InternalRecordTombstone{Key: key, CommitTS: 20}

	got, err := st.ReclaimInternalRecord(ctx, expected)
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimUnchanged, got, "retention has not reached the tombstone")
	st.SetMinRetainedTS(20)

	require.NoError(t, st.PutAt(ctx, key, nil, 21, 0))
	got, err = st.ReclaimInternalRecord(ctx, expected)
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimUnchanged, got, "a new empty fence value is still a new version")
	_, err = st.GetAt(ctx, key, 21)
	require.NoError(t, err)

	require.NoError(t, st.DeleteAt(ctx, key, 22))
	expected.CommitTS = 22
	st.SetMinRetainedTS(22)
	got, err = st.ReclaimInternalRecord(ctx, expected)
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimed, got)
	for _, ts := range []uint64{10, 20, 21, 22} {
		found, err := st.CommittedVersionAt(ctx, key, ts)
		require.NoError(t, err)
		require.False(t, found)
	}
	value, err := st.GetAt(ctx, neighbor, 22)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), value)
	_, err = st.GetAt(ctx, key, 19)
	require.ErrorIs(t, err, ErrReadTSCompacted)

	got, err = st.ReclaimInternalRecord(ctx, expected)
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimUnchanged, got, "retry of a completed purge")
}

func TestReclaimInternalRecordCompactionDiskUsage(t *testing.T) {
	const records = 2048
	controlBefore, controlAfter := runInternalRecordDiskTrial(t, records, false)
	reclaimBefore, reclaimAfter := runInternalRecordDiskTrial(t, records, true)
	t.Logf("control DB bytes before=%+v after=%+v; reclaim DB bytes before=%+v after=%+v",
		controlBefore, controlAfter, reclaimBefore, reclaimAfter)
	require.Positive(t, controlAfter.SST)
	require.Less(t, reclaimAfter.SST, controlAfter.SST)
}

func TestReclaimInternalRecordBudgetPreservesWholeHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	opened, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("!txn|lock|many-versions")
	for ts := uint64(1); ts <= internalRecordReclaimScanLimit; ts++ {
		require.NoError(t, st.PutAt(ctx, key, nil, ts, 0))
	}
	last := uint64(internalRecordReclaimScanLimit + 1)
	require.NoError(t, st.DeleteAt(ctx, key, last))
	st.SetMinRetainedTS(last)
	got, err := st.ReclaimInternalRecord(ctx, InternalRecordTombstone{Key: key, CommitTS: last})
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimBudgetExceeded, got)
	for _, ts := range []uint64{1, last - 1, last} {
		found, err := st.CommittedVersionAt(ctx, key, ts)
		require.NoError(t, err)
		require.True(t, found)
	}
}

type internalRecordDiskBytes struct {
	SST       int64
	WAL       int64
	Total     int64
	Allocated int64
}

func openInternalRecordTrial(t *testing.T, dir string) *pebbleStore {
	t.Helper()
	opened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, opened.Close()) })
	st, ok := opened.(*pebbleStore)
	require.True(t, ok)
	return st
}

func runInternalRecordDiskTrial(t *testing.T, count int, reclaim bool) (before, after internalRecordDiskBytes) {
	t.Helper()
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "pebble")
	st := openInternalRecordTrial(t, dir)
	keep := []byte("user-key")
	require.NoError(t, st.PutAt(ctx, keep, []byte("value"), 1, 0))
	records := make([]*KVPairMutation, count)
	for i := range records {
		key := fmt.Appendf([]byte("!redis|txn-wide-hash|"), "%08x/%08x/%08x", uint32(i), uint32(i)*2654435761, uint32(i)*2246822519)
		records[i] = &KVPairMutation{Op: OpTypePut, Key: key}
	}
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, records, nil, 1, 2, 1))
	compactInternalRecordTrial(t, st)
	require.NoError(t, st.Close())
	before = measureInternalRecordTrial(t, st, dir)

	st = openInternalRecordTrial(t, dir)
	for _, rec := range records {
		rec.Op = OpTypeDelete
	}
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, records, nil, 2, 3, 2))
	require.NoError(t, st.Compact(ctx, 3))
	if reclaim {
		for _, rec := range records {
			got, err := st.ReclaimInternalRecord(ctx, InternalRecordTombstone{Key: rec.Key, CommitTS: 3})
			require.NoError(t, err)
			require.Equal(t, InternalRecordReclaimed, got)
		}
	}
	compactInternalRecordTrial(t, st)
	require.NoError(t, st.Close())
	after = measureInternalRecordTrial(t, st, dir)

	reopened := openInternalRecordTrial(t, dir)
	val, err := reopened.GetAt(ctx, keep, math.MaxUint64)
	require.NoError(t, err)
	require.True(t, bytes.Equal(val, []byte("value")))
	_, err = reopened.GetAt(ctx, records[0].Key, math.MaxUint64)
	require.ErrorIs(t, err, ErrKeyNotFound)
	return before, after
}

func compactInternalRecordTrial(t *testing.T, st *pebbleStore) {
	t.Helper()
	require.NoError(t, st.db.Flush())
	require.NoError(t, st.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false))
}

func measureInternalRecordTrial(t *testing.T, st *pebbleStore, dir string) internalRecordDiskBytes {
	t.Helper()
	require.True(t, st.db == nil && st.lifecycleLock == nil, "close the Pebble store before measuring disk usage")
	var result internalRecordDiskBytes
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		result.Total += info.Size()
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			result.Allocated += stat.Blocks * 512
		}
		switch {
		case strings.HasSuffix(path, ".sst"):
			result.SST += info.Size()
		case strings.HasSuffix(path, ".log"):
			result.WAL += info.Size()
		}
		return nil
	}))
	return result
}
