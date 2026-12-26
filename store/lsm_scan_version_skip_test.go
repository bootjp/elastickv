package store

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPebbleScanSkipsResolvedVersions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	memory := NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, memory.Close()) })
	hot := [][]byte{[]byte("a"), []byte("b"), {0xff, 0xff}}
	inside := encodeKey(hot[0], 700)
	nested := encodeKey(inside, 20)
	for _, target := range []MVCCStore{st, memory} {
		putScanVersions(t, target, hot, 1024)
		require.NoError(t, target.PutAt(ctx, inside, []byte("extension"), 20, 0))
		require.NoError(t, target.PutAt(ctx, nested, []byte("nested extension"), 25, 0))
		require.NoError(t, target.DeleteAt(ctx, hot[0], 1025))
		require.NoError(t, target.PutAt(ctx, hot[1], []byte("expired"), 1025, 1026))
	}
	disk, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, disk.db.Flush())
	for _, target := range []MVCCStore{st, memory} {
		require.NoError(t, target.PutAt(ctx, encodeKey(hot[0], 200), []byte("memtable extension"), 10, 0))
	}
	for _, readTS := range []uint64{500, 1024, 1025, 1026, math.MaxUint64} {
		for _, limit := range []int{1, 2, 8} {
			checkPebbleScanAgainstMVCC(t, st, memory, nil, nil, limit, readTS)
			checkPebbleScanAgainstMVCC(t, st, memory, inside, []byte("c"), limit, readTS)
			checkPebbleScanAgainstMVCC(t, st, memory, []byte("a"), nested, limit, readTS)
		}
	}

	for _, scan := range []func(context.Context, []byte, []byte, int, uint64) ([]*KVPair, error){st.ScanAt, st.ReverseScanAt} {
		work := &scanWorkContext{Context: ctx}
		rows, err := scan(work, nil, nil, 10, 1024)
		require.NoError(t, err)
		require.Len(t, rows, 6)
		require.Less(t, work.checks, 1200, "a flushed history should bypass most of the 3072 old records")
	}
	// Deleting one physical version must leave its logical extension visible.
	// Keep the deletion in a separate SST above the filtered history blocks.
	physical := disk.keys.point(inside, 20)
	require.NoError(t, disk.db.DeleteRange(physical, append(bytes.Clone(physical), 0), pebble.NoSync))
	require.NoError(t, disk.db.Flush())
	require.NoError(t, memory.DeleteAt(ctx, inside, 1024))
	checkPebbleScanAgainstMVCC(t, st, memory, nil, nil, 10, 1024)

	applier := raftEntryApplier(t, st)
	batchKey := encodeKey(hot[0], 900)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
		require.NoError(t, st.ApplyMutationsRaftAt(ctx, raftEntryPut(string(batchKey), "batch extension"), nil, 1026, 1027, 1))
		keys, err := st.ScanKeysAt(ctx, nil, nil, 10, 1027)
		require.NoError(t, err)
		require.Contains(t, keys, batchKey)
		return nil
	}))
}

func TestPebbleScanVersionProbeUsesIndexedBatchReadView(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	disk, ok := st.(*pebbleStore)
	require.True(t, ok)
	const readTS = uint64(1) << 63
	short := []byte("a")
	hot := []byte{'a', 0x80, 0, 0, 0, 0, 0, 0}
	require.NoError(t, st.PutAt(ctx, short, []byte("old"), readTS-256, 0))
	require.NoError(t, st.PutAt(ctx, short, []byte("future"), readTS+1, 0))

	require.NoError(t, disk.ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
		batch := disk.raftEntryScopeFrom(ctx).batch
		value := encodeValue([]byte("hot"), false, 0, encStateCleartext)
		for delta := range uint64(129) {
			require.NoError(t, batch.Set(pebbleMemComparableKeys.point(hot, readTS-delta), value, nil))
		}
		readCtx := &scanCompactionContext{Context: ctx, afterOpen: func() {
			// The short key's visible version sorts among the hot key's
			// older versions. Delete it only after the scan opens its iterators.
			compacted := make(chan error, 1)
			go func() { compacted <- st.Compact(t.Context(), readTS+2) }()
			require.NoError(t, <-compacted)
			found, err := st.CommittedVersionAt(t.Context(), short, readTS-256)
			require.NoError(t, err)
			require.False(t, found)
		}}
		rows, err := st.ScanAt(readCtx, nil, nil, 2, readTS)
		require.NoError(t, err)
		require.Equal(t, []*KVPair{{Key: short, Value: []byte("old")}, {Key: hot, Value: []byte("hot")}}, rows)
		return nil
	}))
}

type scanCompactionContext struct {
	context.Context
	checks    int
	afterOpen func()
}

func (c *scanCompactionContext) Err() error {
	c.checks++
	if c.checks == 3 { // Two entry checks precede the first iterator loop check.
		c.afterOpen()
	}
	return c.Context.Err()
}

func TestPebbleScanResolvedVersionsFromFlushedSST(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	opts, cache := defaultPebbleOptionsWithCache(false)
	t.Cleanup(cache.Unref)
	opts.Comparer = mvccV2Comparer
	legacy, err := pebble.Open(dir, opts)
	require.NoError(t, err)
	key := []byte("legacy")
	inside := encodeKey(key, 100)
	batch := legacy.NewBatch()
	for i := range 512 {
		require.NoError(t, batch.Set(pebbleMemComparableKeys.point(key, uint64(i+1)), encodeValue([]byte("base"), false, 0, encStateCleartext), nil))
	}
	require.NoError(t, batch.Set(pebbleMemComparableKeys.point(inside, 1), encodeValue([]byte("extension"), false, 0, encStateCleartext), nil))
	require.NoError(t, batch.Commit(pebble.NoSync))
	require.NoError(t, batch.Close())
	require.NoError(t, legacy.Flush())
	require.NoError(t, legacy.Close())
	require.NoError(t, pebbleMemComparableKeys.writeRestoreFormat(dir))

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	for _, readTS := range []uint64{150, math.MaxUint64} {
		keys, err := st.ScanKeysAt(t.Context(), nil, nil, 3, readTS)
		require.NoError(t, err)
		require.Equal(t, [][]byte{key, inside}, keys)
		rows, err := st.ReverseScanAt(t.Context(), nil, nil, 3, readTS)
		require.NoError(t, err)
		require.Equal(t, [][]byte{inside, key}, keysFromStoreKVs(rows))
	}
}

func putScanVersions(t testing.TB, target MVCCStore, keys [][]byte, versions int) {
	t.Helper()
	mutations := make([]*KVPairMutation, 0, len(keys))
	value := bytes.Repeat([]byte{'v'}, 64)
	for _, key := range keys {
		mutations = append(mutations, &KVPairMutation{Op: OpTypePut, Key: key, Value: value})
	}
	for version := range versions {
		require.NoError(t, target.ApplyMutations(t.Context(), mutations, nil, uint64(version), uint64(version+1)))
	}
}

func BenchmarkPebbleScanDeepVersions(b *testing.B) {
	st, err := NewPebbleStore(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, st.Close()) })
	putScanVersions(b, st, [][]byte{[]byte("hot-a"), []byte("hot-b"), []byte("hot-c")}, 4096)
	disk, ok := st.(*pebbleStore)
	require.True(b, ok)
	require.NoError(b, disk.db.Flush())
	for _, dir := range []struct {
		name string
		scan func(context.Context, []byte, []byte, int, uint64) ([]*KVPair, error)
	}{{"forward", st.ScanAt}, {"reverse", st.ReverseScanAt}} {
		b.Run(dir.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := dir.scan(b.Context(), nil, nil, 4, math.MaxUint64)
				require.NoError(b, err)
				require.Len(b, rows, 3)
			}
		})
	}
}
