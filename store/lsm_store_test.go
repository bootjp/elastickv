package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"os"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requirePebbleRetentionController(t *testing.T, st MVCCStore) RetentionController {
	t.Helper()

	retention, ok := st.(RetentionController)
	require.True(t, ok)
	return retention
}

func countPebbleVersions(t *testing.T, st MVCCStore) int {
	t.Helper()

	ps, ok := st.(*pebbleStore)
	require.True(t, ok)

	iter, err := ps.db.NewIter(nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, iter.Close()) }()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if pebbleMemComparableKeys.isMeta(iter.Key()) {
			continue
		}
		count++
	}
	require.NoError(t, iter.Error())
	return count
}

func requireChannelBlocked[T any](t *testing.T, ch <-chan T, started <-chan struct{}) {
	t.Helper()

	testutil.Recv(t, started, time.Second, "goroutine did not start in time")

	testutil.NoRecv(t, ch, 50*time.Millisecond, "operation completed while maintenance lock was held")
}

type cancelAfterErrCallsContext struct {
	context.Context
	maxNilErrCalls int
	errCalls       int
}

func (c *cancelAfterErrCallsContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	c.errCalls++
	if c.errCalls > c.maxNilErrCalls {
		return context.Canceled
	}
	return nil
}

func TestPebbleStore_LastCommitTSPersistedAcrossRestart(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-last-ts-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, s.PutAt(ctx, []byte("k"), []byte("v"), 42, 0))
	require.Equal(t, uint64(42), s.LastCommitTS())
	require.NoError(t, s.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, uint64(42), reopened.LastCommitTS())
}

func TestPebbleStore_LastCommitTSAheadOfPoints(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openSSTSnapshotTestStore(t, t.TempDir())
	// A one-tick increase carries into the upper word. Comparing only
	// the low word would replace the newer marker with the older point.
	const marker = uint64(0x018d_1235_0000_0000)
	const point = marker - 1
	require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("value"), point, 0))
	// An empty prefix deletion advances the marker without adding a version.
	require.NoError(t, st.DeletePrefixAt(ctx, []byte("absent/"), nil, marker))
	maxPoint, err := st.findMaxDataCommitTS()
	require.NoError(t, err)
	require.Equal(t, point, maxPoint)
	key := st.keys.meta(metaLastCommitTSBytes)
	requireStoredLastCommitTS(t, st.db, key, marker)
	require.NoError(t, st.Close())

	reopened := openSSTSnapshotTestStore(t, st.dir)
	require.Equal(t, marker, reopened.LastCommitTS())
	requireStoredLastCommitTS(t, reopened.db, key, marker)
}

func requireStoredLastCommitTS(t *testing.T, db *pebble.DB, key []byte, want uint64) {
	t.Helper()
	value, closer, err := db.Get(key)
	require.NoError(t, err)
	got := bytes.Clone(value)
	require.NoError(t, closer.Close())
	require.Equal(t, binary.LittleEndian.AppendUint64(nil, want), got)
}

func TestPebbleStore_LastCommitTSRepairSurvivesCrash(t *testing.T) {
	t.Parallel()
	// The recovery write must be durable regardless of the Raft apply mode.
	t.Run("sync", func(t *testing.T) { checkRepairAfterCrash(t, pebble.Sync) })
	t.Run("nosync", func(t *testing.T) { checkRepairAfterCrash(t, pebble.NoSync) })
}

func checkRepairAfterCrash(t *testing.T, raftOpts *pebble.WriteOptions) {
	t.Helper()
	fs := vfs.NewCrashableMem()
	db, err := pebble.Open("db", &pebble.Options{FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	s := &pebbleStore{db: db, keys: pebbleMemComparableKeys, fsmApplyWriteOpts: raftOpts}
	key := s.keys.meta(metaLastCommitTSBytes)
	// A repaired HLC must retain both the high physical bits and the logical counter.
	const want, stale = uint64(1_700_000_000_000<<16 | 0x1235), uint64(5)
	value := encodeValue([]byte("v"), false, 0, 0)
	require.NoError(t, db.Set(s.keys.point([]byte("k"), want), value, pebble.Sync))
	require.NoError(t, writePebbleUint64(db, key, stale, pebble.Sync))
	requireStoredLastCommitTS(t, db, key, stale)

	got, err := s.findMaxCommitTS()
	require.NoError(t, err)
	require.Equal(t, want, got)

	// Drop unsynced writes before Close can flush them. Reopen Pebble
	// directly so another repair cannot hide a stale persisted marker.
	crashed := fs.CrashClone(vfs.CrashCloneCfg{})
	recovered, err := pebble.Open("db", &pebble.Options{FS: crashed, ReadOnly: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	requireStoredLastCommitTS(t, recovered, key, want)
}

// Corrupt the tagged v2 marker the open path actually reads. Check its stored
// value before and after recovery so an in-memory repair alone cannot pass.
func reopenWithStaleLastCommitTS(t *testing.T, s *pebbleStore) *pebbleStore {
	t.Helper()
	const stale = uint64(5)
	want := s.LastCommitTS()
	require.Greater(t, want, stale)
	key := s.keys.meta(metaLastCommitTSBytes)
	requireStoredLastCommitTS(t, s.db, key, want)
	require.NoError(t, writePebbleUint64(s.db, key, stale, pebble.Sync))
	requireStoredLastCommitTS(t, s.db, key, stale)
	require.NoError(t, s.Close())

	reopened := openSSTSnapshotTestStore(t, s.dir)
	requireStoredLastCommitTS(t, reopened.db, key, want)
	require.Equal(t, want, reopened.LastCommitTS())
	return reopened
}

func reopenWithStaleLastCommitTSAndRegistry(t *testing.T, s *pebbleStore) *pebbleStore {
	t.Helper()
	reg, err := WriterRegistryFor(s)
	require.NoError(t, err)
	row := encryption.RegistryValue{
		FullNodeID:          0x1234_5678_9abc_def0,
		FirstSeenLocalEpoch: 1,
		LastSeenLocalEpoch:  2,
	}
	key := encryption.RegistryKey(0xfeedbeef, encryption.NodeID16(row.FullNodeID))
	value := encryption.EncodeRegistryValue(row)
	require.NoError(t, reg.SetRegistryRow(key, value))

	reopened := reopenWithStaleLastCommitTS(t, s)
	reg, err = WriterRegistryFor(reopened)
	require.NoError(t, err)
	got, present, err := reg.GetRegistryRow(key)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, value, got)
	return reopened
}

func TestPebbleStore_RebuildsStaleLastCommitTSOnOpen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ps := openSSTSnapshotTestStore(t, t.TempDir())
	// The maximum is neither endpoint of the ordered key range.
	require.NoError(t, ps.PutAt(ctx, []byte("a"), []byte("v6"), 6, 0))
	require.NoError(t, ps.PutAt(ctx, []byte("z"), []byte("v7"), 7, 0))
	require.NoError(t, ps.PutAt(ctx, []byte("k"), []byte("v8"), 8, 0))
	// The newest point has a lower low word than the stale marker (5).
	const latest = uint64(0x0191_4607_0000_0001)
	require.NoError(t, ps.PutAt(ctx, []byte("k"), []byte("latest"), latest, 0))
	require.Equal(t, latest, ps.LastCommitTS())
	reopened := reopenWithStaleLastCommitTS(t, ps)

	// Check an adjacent logical tick and a start before the low word wrapped.
	mutations := []*KVPairMutation{{Op: OpTypePut, Key: []byte("k"), Value: []byte("new")}}
	for _, start := range []uint64{latest - 1, latest - 2} {
		err := reopened.ApplyMutations(ctx, mutations, nil, start, latest+1)
		require.ErrorIs(t, err, ErrWriteConflict, "start=%#x", start)
		require.Equal(t, latest, reopened.LastCommitTS())
		val, err := reopened.GetAt(ctx, []byte("k"), latest+1)
		require.NoError(t, err)
		require.Equal(t, []byte("latest"), val)
	}
	require.NoError(t, reopened.ApplyMutations(ctx, mutations, nil, latest, latest+1))
	val, err := reopened.GetAt(ctx, []byte("k"), latest+1)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), val)
}

func TestPebbleStore_RebuildLastCommitTSIgnoresWriterRegistryRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ps := openSSTSnapshotTestStore(t, t.TempDir())
	require.NoError(t, ps.PutAt(ctx, []byte("k"), []byte("v50"), 50, 0))
	reopened := reopenWithStaleLastCommitTSAndRegistry(t, ps)
	require.Equal(t, uint64(50), reopened.LastCommitTS())

	kvs, err := reopened.ScanAt(ctx, nil, nil, 10, reopened.LastCommitTS())
	require.NoError(t, err)
	require.Len(t, kvs, 1)
	require.Equal(t, []byte("k"), kvs[0].Key)
	require.Equal(t, []byte("v50"), kvs[0].Value)
}

func TestPebbleStore_UserKeyWithWriterRegistryPrefixRemainsMVCCData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"prefix", append(bytes.Clone(encryption.WriterRegistryPrefix), "tenant-visible-key"...)},
		// The logical key equals the registry row. Only the physical tag separates them.
		{"registry key", encryption.RegistryKey(0xfeedbeef, 0xdef0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			userKey := tc.key
			ctx := t.Context()
			ps := openSSTSnapshotTestStore(t, t.TempDir())
			require.NoError(t, ps.PutAt(ctx, userKey, []byte("visible"), 100, 0))
			reopened := reopenWithStaleLastCommitTSAndRegistry(t, ps)
			require.Equal(t, uint64(100), reopened.LastCommitTS())
			got, err := reopened.GetAt(ctx, userKey, reopened.LastCommitTS())
			require.NoError(t, err)
			require.Equal(t, []byte("visible"), got)

			kvs, err := reopened.ScanAt(ctx, nil, nil, 10, reopened.LastCommitTS())
			require.NoError(t, err)
			require.Len(t, kvs, 1)
			require.Equal(t, userKey, kvs[0].Key)
			require.Equal(t, []byte("visible"), kvs[0].Value)

			reverse, err := reopened.ReverseScanAt(ctx, nil, nil, 10, reopened.LastCommitTS())
			require.NoError(t, err)
			require.Len(t, reverse, 1)
			require.Equal(t, userKey, reverse[0].Key)
			require.Equal(t, []byte("visible"), reverse[0].Value)
		})
	}
}

func TestPebbleStore_GetAtBatch(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-get-at-batch-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()
	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	require.NoError(t, s.PutAt(ctx, []byte("b"), []byte("v-b"), 10, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("v-a"), 20, 0))
	require.NoError(t, s.DeleteAt(ctx, []byte("deleted"), 30))

	ps, ok := s.(*pebbleStore)
	require.True(t, ok)
	got, err := ps.GetAtBatch(ctx, [][]byte{
		[]byte("missing"),
		[]byte("b"),
		[]byte("a"),
		[]byte("b"),
		[]byte("deleted"),
	}, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{
		"b": []byte("v-b"),
		"a": []byte("v-a"),
	}, got)
}

func TestPebbleStore_GetAtBatchReseeksFromLaterIteratorPosition(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	require.NoError(t, s.PutAt(ctx, []byte("b"), []byte("v-b"), 20, 0))
	require.NoError(t, s.PutAt(ctx, []byte("c"), []byte("v-c"), 30, 0))

	ps, ok := s.(*pebbleStore)
	require.True(t, ok)

	iter, err := ps.db.NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	defer iter.Close()
	require.True(t, iter.SeekGE(pebbleMemComparableKeys.point([]byte("c"), math.MaxUint64)))

	got, err := ps.getAtBatchWithIter(ctx, iter, [][]byte{[]byte("b")}, math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{"b": []byte("v-b")}, got)
}

func TestPebbleStore_LatestCommitTSWithIterReseeksWhenIteratorAhead(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	require.NoError(t, s.PutAt(ctx, []byte("b"), []byte("v-b"), 20, 0))
	require.NoError(t, s.PutAt(ctx, []byte("c"), []byte("v-c"), 30, 0))

	ps, ok := s.(*pebbleStore)
	require.True(t, ok)

	iter, err := ps.db.NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	defer iter.Close()
	require.True(t, iter.SeekGE(pebbleMemComparableKeys.point([]byte("c"), math.MaxUint64)))

	ts, exists, err := ps.latestCommitTSWithIter(ctx, iter, []byte("b"))
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(20), ts)
}

func TestPebbleStore_MinRetainedTSPersistedAcrossRestart(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-min-retained-ts-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, s.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
	require.NoError(t, s.PutAt(ctx, []byte("k"), []byte("v20"), 20, 0))
	requirePebbleRetentionController(t, s).SetMinRetainedTS(15)
	require.Equal(t, uint64(15), requirePebbleRetentionController(t, s).MinRetainedTS())
	require.NoError(t, s.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer reopened.Close()

	retention := requirePebbleRetentionController(t, reopened)
	require.Equal(t, uint64(15), retention.MinRetainedTS())
	_, err = reopened.GetAt(ctx, []byte("k"), 10)
	require.ErrorIs(t, err, ErrReadTSCompacted)
}

func TestPebbleStore_Scan_TombstoneMasksOlderVersions(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-scan-tombstone-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	require.NoError(t, s.PutAt(ctx, []byte("k1"), []byte("v1"), 10, 0))
	require.NoError(t, s.DeleteAt(ctx, []byte("k1"), 20))

	pairs, err := s.ScanAt(ctx, []byte("k"), nil, 10, 25)
	require.NoError(t, err)
	assert.Len(t, pairs, 0)
}

func TestPebbleStore_Scan_SkipsKeyWithOnlyFutureVersions(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-scan-future-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	require.NoError(t, s.PutAt(ctx, []byte("k1"), []byte("v100"), 100, 0))
	require.NoError(t, s.PutAt(ctx, []byte("k1"), []byte("v110"), 110, 0))
	require.NoError(t, s.PutAt(ctx, []byte("k2"), []byte("v80"), 80, 0))

	pairs, err := s.ScanAt(ctx, []byte("k"), nil, 10, 85)
	require.NoError(t, err)
	require.Len(t, pairs, 1)
	assert.Equal(t, []byte("k2"), pairs[0].Key)
	assert.Equal(t, []byte("v80"), pairs[0].Value)
}

func TestPebbleStore_Scan_IgnoresInternalMetaKey(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-scan-meta-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	ctx := context.Background()
	require.NoError(t, s.PutAt(ctx, []byte("k1"), []byte("v1"), 10, 0))
	require.NoError(t, s.PutAt(ctx, []byte("k2"), []byte("v2"), 20, 0))
	requirePebbleRetentionController(t, s).SetMinRetainedTS(5)

	// Full-range scan should not decode/expose the internal Pebble metadata keys.
	pairs, err := s.ScanAt(ctx, []byte(""), nil, 10, 30)
	require.NoError(t, err)
	require.Len(t, pairs, 2)
	assert.Equal(t, []byte("k1"), pairs[0].Key)
	assert.Equal(t, []byte("k2"), pairs[1].Key)
}

func TestPebbleStore_CompactCanceledDoesNotAdvanceMinRetainedTS(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-compact-cancel-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)

	key := []byte("key1")
	require.NoError(t, st.PutAt(ctx, key, []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("v20"), 20, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("v30"), 30, 0))

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, st.Compact(canceledCtx, 25), context.Canceled)
	require.Equal(t, uint64(0), requirePebbleRetentionController(t, st).MinRetainedTS())

	val, err := st.GetAt(ctx, key, 15)
	require.NoError(t, err)
	require.Equal(t, []byte("v10"), val)

	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer reopened.Close()

	require.Equal(t, uint64(0), requirePebbleRetentionController(t, reopened).MinRetainedTS())
	val, err = reopened.GetAt(ctx, key, 15)
	require.NoError(t, err)
	require.Equal(t, []byte("v10"), val)
}

func TestPebbleStore_CompactCanceledAfterDeleteFlushKeepsPendingMinRetainedTS(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-compact-partial-cancel-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)

	key := []byte{0x01}
	value := []byte("value")
	for ts := uint64(1); ts <= compactionDeleteBatchCountLimit*2+1; ts++ {
		require.NoError(t, st.PutAt(ctx, key, value, ts, 0))
	}
	require.Equal(t, compactionDeleteBatchCountLimit*2+1, countPebbleVersions(t, st))

	cancelAfterFirstDeleteFlush := &cancelAfterErrCallsContext{
		Context:        ctx,
		maxNilErrCalls: compactionDeleteBatchCountLimit + 3, // two metadata rows precede the version run
	}
	require.ErrorIs(t, st.Compact(cancelAfterFirstDeleteFlush, compactionDeleteBatchCountLimit*3), context.Canceled)
	require.Equal(t, uint64(0), requirePebbleRetentionController(t, st).MinRetainedTS())
	require.Equal(t, compactionDeleteBatchCountLimit+1, countPebbleVersions(t, st))

	_, err = st.GetAt(ctx, key, compactionDeleteBatchCountLimit+50)
	require.ErrorIs(t, err, ErrReadTSCompacted)

	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer reopened.Close()

	require.Equal(t, uint64(0), requirePebbleRetentionController(t, reopened).MinRetainedTS())
	_, err = reopened.GetAt(ctx, key, compactionDeleteBatchCountLimit+50)
	require.ErrorIs(t, err, ErrReadTSCompacted)

	require.NoError(t, reopened.Compact(ctx, compactionDeleteBatchCountLimit*3))
	require.Equal(t, uint64(compactionDeleteBatchCountLimit*3), requirePebbleRetentionController(t, reopened).MinRetainedTS())
	require.Equal(t, 1, countPebbleVersions(t, reopened))
}

func TestPebbleStore_CompactResumedPendingAdvancesToRequestedMinTS(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-compact-resume-higher-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	ctx := context.Background()

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)

	key := []byte{0x01}
	value := []byte("value")
	pendingMinTS := uint64(compactionDeleteBatchCountLimit * 2)
	requestedMinTS := uint64(compactionDeleteBatchCountLimit * 3)
	for ts := uint64(1); ts <= pendingMinTS+1; ts++ {
		require.NoError(t, st.PutAt(ctx, key, value, ts, 0))
	}

	cancelAfterFirstDeleteFlush := &cancelAfterErrCallsContext{
		Context:        ctx,
		maxNilErrCalls: compactionDeleteBatchCountLimit + 10,
	}
	require.ErrorIs(t, st.Compact(cancelAfterFirstDeleteFlush, pendingMinTS), context.Canceled)
	require.Equal(t, uint64(0), requirePebbleRetentionController(t, st).MinRetainedTS())
	for ts := pendingMinTS + 2; ts <= requestedMinTS+10; ts++ {
		require.NoError(t, st.PutAt(ctx, key, value, ts, 0))
	}

	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer reopened.Close()

	_, err = reopened.GetAt(ctx, key, pendingMinTS-1)
	require.ErrorIs(t, err, ErrReadTSCompacted)

	require.NoError(t, reopened.Compact(ctx, requestedMinTS))
	require.Equal(t, requestedMinTS, requirePebbleRetentionController(t, reopened).MinRetainedTS())

	_, err = reopened.GetAt(ctx, key, requestedMinTS-1)
	require.ErrorIs(t, err, ErrReadTSCompacted)

	val, err := reopened.GetAt(ctx, key, requestedMinTS+1)
	require.NoError(t, err)
	require.Equal(t, value, val)
}

func TestPebbleStore_CompactWaitsForMaintenanceLock(t *testing.T) {
	// Not parallel: requireChannelBlocked gives the goroutine 1s to start,
	// which parallel load can exceed.
	dir, err := os.MkdirTemp("", "pebble-compact-lock-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer st.Close()

	ctx := context.Background()
	require.NoError(t, st.PutAt(ctx, []byte("key1"), []byte("v10"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("key1"), []byte("v20"), 20, 0))

	ps, ok := st.(*pebbleStore)
	require.True(t, ok)

	ps.maintenanceMu.Lock()
	// Release on failure too: the deferred Close waits for maintenanceMu,
	// so a t.Fatal while it is held would hang until the package timeout.
	unlock := sync.OnceFunc(ps.maintenanceMu.Unlock)
	defer unlock()
	done := make(chan error, 1)
	started := make(chan struct{}, 1)
	go func() {
		started <- struct{}{}
		done <- ps.Compact(ctx, 15)
	}()

	requireChannelBlocked(t, done, started)
	unlock()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for compaction")
	}
}

func TestPebbleStore_RestoreWaitsForMaintenanceLock(t *testing.T) {
	// Not parallel: requireChannelBlocked gives the goroutine 1s to start,
	// which parallel load can exceed.
	dir, err := os.MkdirTemp("", "pebble-restore-lock-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer st.Close()

	ps, ok := st.(*pebbleStore)
	require.True(t, ok)

	ps.maintenanceMu.Lock()
	// Release on failure too: the deferred Close waits for maintenanceMu,
	// so a t.Fatal while it is held would hang until the package timeout.
	unlock := sync.OnceFunc(ps.maintenanceMu.Unlock)
	defer unlock()
	// Stop at the first snapshot read. Replacing an empty database can
	// take longer than the blocking check even without the lock.
	readErr := errors.New("restore reached the snapshot reader")
	done := make(chan error, 1)
	started := make(chan struct{}, 1)
	go func() {
		started <- struct{}{}
		done <- ps.Restore(iotest.ErrReader(readErr))
	}()

	requireChannelBlocked(t, done, started)
	unlock()

	require.ErrorIs(t, testutil.Recv(t, done, time.Second, "restore did not reach the reader after unlock"), readErr)
}

func TestSnapshotBatchShouldFlushOnByteLimit(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-batch-flush-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	opts, cache := defaultPebbleOptionsWithCache(false)
	db, err := pebble.Open(dir, opts)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, db.Close())
		cache.Unref()
	}()

	batch := db.NewBatch()
	defer func() { assert.NoError(t, batch.Close()) }()

	deferred := batch.SetDeferred(1, snapshotBatchByteLimit)
	deferred.Key[0] = 'k'
	deferred.Value[0] = 0
	require.NoError(t, deferred.Finish())

	assert.True(t, snapshotBatchShouldFlush(batch))
}

func TestPebbleStore_SnapshotRestoreLargeValues(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-large-snap-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { assert.NoError(t, s.Close()) }()

	ctx := context.Background()
	largeValue := bytes.Repeat([]byte("x"), snapshotBatchByteLimit/2+1024)
	require.NoError(t, s.PutAt(ctx, []byte("k1"), largeValue, 100, 0))
	require.NoError(t, s.PutAt(ctx, []byte("k2"), largeValue, 200, 0))

	snap, err := s.Snapshot()
	require.NoError(t, err)
	defer func() { assert.NoError(t, snap.Close()) }()

	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)

	dir2, err := os.MkdirTemp("", "pebble-large-restore-test")
	require.NoError(t, err)
	defer os.RemoveAll(dir2)

	s2, err := NewPebbleStore(dir2)
	require.NoError(t, err)
	defer func() { assert.NoError(t, s2.Close()) }()

	require.NoError(t, s2.Restore(bytes.NewReader(raw.Bytes())))

	val, err := s2.GetAt(ctx, []byte("k1"), 100)
	require.NoError(t, err)
	assert.Equal(t, largeValue, val)

	val, err = s2.GetAt(ctx, []byte("k2"), 200)
	require.NoError(t, err)
	assert.Equal(t, largeValue, val)
}

// TestPebbleStore_RestoreFromStreamingMVCC verifies that a pebbleStore can
// restore from a snapshot created by the in-memory mvccStore (streaming
// "EKVMVCC2" format). This is the migration path when upgrading from the
// in-memory FSM to the Pebble-backed FSM.
func TestPebbleStore_RestoreFromStreamingMVCC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Build a snapshot using the in-memory mvccStore.
	src := NewMVCCStore()
	require.NoError(t, src.PutAt(ctx, []byte("key1"), []byte("val1"), 10, 0))
	require.NoError(t, src.PutAt(ctx, []byte("key1"), []byte("val1-updated"), 20, 0))
	require.NoError(t, src.DeleteAt(ctx, []byte("key2"), 15))
	require.NoError(t, src.PutWithTTLAt(ctx, []byte("key3"), []byte("val3"), 30, 9999))
	_, err := src.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("streaming-metadata"),
		Versions:  []MVCCVersion{{Key: []byte("imported"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)

	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()

	var buf bytes.Buffer
	_, err = snap.WriteTo(&buf)
	require.NoError(t, err)

	// Restore into a fresh pebbleStore.
	dir, err := os.MkdirTemp("", "pebble-migrate-streaming-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	dst, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer dst.Close()

	require.NoError(t, dst.Restore(bytes.NewReader(buf.Bytes())))

	// Verify data was migrated correctly.
	val, err := dst.GetAt(ctx, []byte("key1"), 20)
	require.NoError(t, err)
	assert.Equal(t, []byte("val1-updated"), val)

	val, err = dst.GetAt(ctx, []byte("key1"), 10)
	require.NoError(t, err)
	assert.Equal(t, []byte("val1"), val)

	_, err = dst.GetAt(ctx, []byte("key2"), 15)
	assert.ErrorIs(t, err, ErrKeyNotFound)

	val, err = dst.GetAt(ctx, []byte("key3"), 30)
	require.NoError(t, err)
	assert.Equal(t, []byte("val3"), val)

	val, err = dst.GetAt(ctx, []byte("imported"), 50)
	require.NoError(t, err)
	assert.Equal(t, []byte("v50"), val)
	floor, err := dst.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	assert.Equal(t, uint64(50), floor)
	res, err := dst.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("different"),
	})
	require.NoError(t, err)
	assert.True(t, res.Duplicate)
	assert.Equal(t, []byte("streaming-metadata"), res.AckedCursor)

	assert.Equal(t, src.LastCommitTS(), dst.LastCommitTS())
}

func TestPebbleStore_RestoreFromStreamingMVCCPreservesMinRetainedTS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	src := NewMVCCStore()
	require.NoError(t, src.PutAt(ctx, []byte("key1"), []byte("val1"), 10, 0))
	require.NoError(t, src.PutAt(ctx, []byte("key1"), []byte("val2"), 20, 0))
	require.NoError(t, src.Compact(ctx, 20))

	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()

	var buf bytes.Buffer
	_, err = snap.WriteTo(&buf)
	require.NoError(t, err)

	dir, err := os.MkdirTemp("", "pebble-migrate-streaming-retained-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	dst, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer dst.Close()

	require.NoError(t, dst.Restore(bytes.NewReader(buf.Bytes())))
	require.Equal(t, uint64(20), requirePebbleRetentionController(t, dst).MinRetainedTS())

	_, err = dst.GetAt(ctx, []byte("key1"), 10)
	require.ErrorIs(t, err, ErrReadTSCompacted)
}

// TestPebbleStore_Restore_EmptySnapshot verifies that restoring from an
// empty reader clears the DB and resets lastCommitTS to zero.
func TestPebbleStore_Restore_EmptySnapshot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	dir, err := os.MkdirTemp("", "pebble-restore-empty-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	// Pre-populate so we can verify the restore clears the data.
	require.NoError(t, s.PutAt(ctx, []byte("k"), []byte("v"), 42, 0))
	requirePebbleRetentionController(t, s).SetMinRetainedTS(21)
	require.Equal(t, uint64(42), s.LastCommitTS())

	// Restore from empty reader.
	require.NoError(t, s.Restore(bytes.NewReader(nil)))

	// DB should be empty and lastCommitTS reset to zero.
	_, err = s.GetAt(ctx, []byte("k"), 42)
	assert.ErrorIs(t, err, ErrKeyNotFound)
	assert.Equal(t, uint64(0), s.LastCommitTS())
	assert.Equal(t, uint64(0), requirePebbleRetentionController(t, s).MinRetainedTS())
}

// TestPebbleStore_Restore_TruncatedHeader verifies that a partial magic
// header (fewer than 8 bytes) is rejected as a corrupted snapshot.
func TestPebbleStore_Restore_TruncatedHeader(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-restore-trunc-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	// 4 bytes is a partial magic header (less than the 8-byte magic).
	err = s.Restore(bytes.NewReader([]byte{0x01, 0x02, 0x03, 0x04}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "truncated snapshot")
}

// TestPebbleStore_Restore_PebbleMagicMismatch verifies that a stream
// with an unknown magic header is rejected by the public restore dispatcher.
func TestPebbleStore_Restore_PebbleMagicMismatch(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-restore-magic-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	badMagic := [8]byte{'B', 'A', 'D', 'M', 'A', 'G', 'I', 'C'}
	err = s.Restore(bytes.NewReader(badMagic[:]))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unrecognized snapshot format")
}

// TestPebbleStore_Restore_NativePebbleAtomic verifies that when a native
// Pebble snapshot restore fails midway (truncated data), the existing DB
// contents are preserved and not wiped.
func TestPebbleStore_Restore_NativePebbleAtomic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	dir, err := os.MkdirTemp("", "pebble-atomic-restore-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer s.Close()

	// Pre-populate with known data.
	require.NoError(t, s.PutAt(ctx, []byte("existing"), []byte("value"), 10, 0))
	require.Equal(t, uint64(10), s.LastCommitTS())

	// Build a valid snapshot then truncate it to simulate corruption.
	snap, err := s.Snapshot()
	require.NoError(t, err)
	defer snap.Close()
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)

	// Truncate: keep magic (8) + lastCommitTS (8) but include only a partial
	// entry framing (3 bytes of what would be an 8-byte key-length field).
	truncated := raw.Bytes()[:16+3] // partial key-length field (8 bytes expected)

	// Restore from truncated snapshot should fail.
	err = s.Restore(bytes.NewReader(truncated))
	require.Error(t, err)

	// The original data should still be accessible.
	val, getErr := s.GetAt(ctx, []byte("existing"), 10)
	require.NoError(t, getErr)
	assert.Equal(t, []byte("value"), val)
}

// TestMVCCStore_PutAt_ValueTooLarge verifies that both stores reject
// oversized values.
func TestMVCCStore_PutAt_ValueTooLarge(t *testing.T) {
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		orig := maxSnapshotValueSize
		maxSnapshotValueSize = 100
		t.Cleanup(func() { maxSnapshotValueSize = orig })

		s := newStore(t)

		ctx := context.Background()
		oversized := make([]byte, maxSnapshotValueSize+1)
		err := s.PutAt(ctx, []byte("k"), oversized, 1, 0)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrValueTooLarge)
	})
}

// TestMVCCStore_ApplyMutations_ValueTooLarge verifies that both stores
// reject oversized Put mutations.
func TestMVCCStore_ApplyMutations_ValueTooLarge(t *testing.T) {
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		orig := maxSnapshotValueSize
		maxSnapshotValueSize = 100
		t.Cleanup(func() { maxSnapshotValueSize = orig })

		s := newStore(t)

		ctx := context.Background()
		oversized := make([]byte, maxSnapshotValueSize+1)
		err := s.ApplyMutations(ctx, []*KVPairMutation{
			{Op: OpTypePut, Key: []byte("k"), Value: oversized},
		}, nil, 0, 1)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrValueTooLarge)
	})
}

// TestPebbleStore_SnapshotRestore_MaxSizeKey verifies that a key of exactly
// maxSnapshotKeySize bytes survives a Snapshot()+Restore() round-trip.
// The encoded on-disk Pebble key is maxSnapshotKeySize+timestampSize bytes;
// previously the restore path used maxSnapshotKeySize as the limit and would
// reject this key.
func TestPebbleStore_SnapshotRestore_MaxSizeKey(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "pebble-maxkey-snap-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { assert.NoError(t, s.Close()) }()

	ctx := context.Background()
	bigKey := bytes.Repeat([]byte("k"), maxSnapshotKeySize)
	require.NoError(t, s.PutAt(ctx, bigKey, []byte("val"), 1, 0))

	snap, err := s.Snapshot()
	require.NoError(t, err)
	defer func() { assert.NoError(t, snap.Close()) }()

	var buf bytes.Buffer
	_, err = snap.WriteTo(&buf)
	require.NoError(t, err)

	dir2, err := os.MkdirTemp("", "pebble-maxkey-restore-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir2)

	s2, err := NewPebbleStore(dir2)
	require.NoError(t, err)
	defer func() { assert.NoError(t, s2.Close()) }()

	require.NoError(t, s2.Restore(bytes.NewReader(buf.Bytes())))

	got, err := s2.GetAt(ctx, bigKey, 1)
	require.NoError(t, err)
	assert.Equal(t, []byte("val"), got)
}

func TestPebbleStoreSnapshotRestoresMaximumSizeItemReceipt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	primary, receipt := atLimitDynamoItemReceipt()
	require.NoError(t, source.PutAt(ctx, primary, []byte("item"), 1, 0))
	require.NoError(t, source.PutAt(ctx, receipt, []byte("receipt"), 1, 0))

	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	var body bytes.Buffer
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)

	target, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	require.NoError(t, target.Restore(&body))
	for _, row := range []struct{ key, value []byte }{
		{primary, []byte("item")}, {receipt, []byte("receipt")},
	} {
		got, err := target.GetAt(ctx, row.key, 1)
		require.NoError(t, err)
		require.Equal(t, row.value, got)
	}
}

func TestPebbleStore_RestoreFromStreamingMVCCPreservesMigrationImportMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := NewMVCCStore()
	_, err := src.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("c1"),
		Versions:  []MVCCVersion{{Key: []byte("snapshotted"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)

	snap, err := src.Snapshot()
	require.NoError(t, err)
	defer snap.Close()

	dir, err := os.MkdirTemp("", "pebble-migrate-import-metadata-*")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	dst, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer dst.Close()
	require.NoError(t, dst.Restore(bytes.NewReader(snapshotBytes(t, snap))))

	val, err := dst.GetAt(ctx, []byte("snapshotted"), 50)
	require.NoError(t, err)
	require.Equal(t, []byte("v50"), val)
	floor, err := dst.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(50), floor)
	res, err := dst.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("fresh"),
		Versions:  []MVCCVersion{{Key: []byte("fresh"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("c1"), res.AckedCursor)
	_, err = dst.GetAt(ctx, []byte("fresh"), 60)
	require.ErrorIs(t, err, ErrKeyNotFound)
}
