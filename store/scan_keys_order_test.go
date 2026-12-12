package store

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPebbleScanKeysAtTrimsAfterNestedPrefixDiscovery(t *testing.T) {
	t.Parallel()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	ctx := t.Context()
	const ts = 10
	for _, key := range []string{"0", "a", "a\x00", "a\x00\x80"} {
		require.NoError(t, st.PutAt(ctx, []byte(key), []byte("v"), ts, 0))
	}
	// The timestamp suffix puts the extension before both prefixes on disk.
	got, err := st.ScanKeysAt(ctx, []byte("0"), []byte("b"), 3, ts)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("0"), []byte("a"), []byte("a\x00")}, got)
}

func TestPebbleScanEmptyLowerBoundIncludesEmptyKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	const ts = 10
	want := [][]byte{{}, {0}}
	for _, key := range want {
		require.NoError(t, st.PutAt(ctx, key, []byte("value"), ts, 0))
	}

	for _, start := range [][]byte{nil, {}} {
		rows, err := st.ScanAt(ctx, start, nil, 2, ts)
		require.NoError(t, err)
		require.Equal(t, want, keysFromStoreKVs(rows))

		keys, err := st.ScanKeysAt(ctx, start, nil, 2, ts)
		require.NoError(t, err)
		require.Equal(t, want, keys)

		rows, err = st.ReverseScanAt(ctx, start, nil, 2, ts)
		require.NoError(t, err)
		require.Equal(t, [][]byte{{0}, {}}, keysFromStoreKVs(rows))
	}
}

func TestPebbleScanCanceledBeforeWaitingForLock(t *testing.T) {
	t.Parallel()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	disk, ok := st.(*pebbleStore)
	require.True(t, ok)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	disk.dbMu.Lock()
	defer disk.dbMu.Unlock()
	result := make(chan error, 1)
	go func() {
		_, err := st.ScanAt(ctx, nil, nil, 1, 10)
		result <- err
	}()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("canceled scan is waiting for the storage lock")
	}
	go func() {
		_, _, err := disk.ScanAtPhysicalLimit(ctx, nil, nil, 1, 1, 10)
		result <- err
	}()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("canceled physical-limit scan is waiting for the storage lock")
	}
}

func TestPebbleScanLongEndIncludesPrefix(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	const ts = 10
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("prefix"), ts, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a\xff"), []byte("outside"), ts, 0))
	end := bytes.Repeat([]byte{'a'}, 64<<10)
	want := [][]byte{[]byte("a")}

	forward, err := st.ScanAt(ctx, nil, end, 1, ts)
	require.NoError(t, err)
	require.Equal(t, want, keysFromStoreKVs(forward))

	keys, err := st.ScanKeysAt(ctx, nil, end, 1, ts)
	require.NoError(t, err)
	require.Equal(t, want, keys)

	reverse, err := st.ReverseScanAt(ctx, nil, end, 1, ts)
	require.NoError(t, err)
	require.Equal(t, want, keysFromStoreKVs(reverse))

	longPrefix := end[:len(end)-1]
	require.NoError(t, st.PutAt(ctx, longPrefix, []byte("long prefix"), ts, 0))
	reverse, err = st.ReverseScanAt(ctx, nil, end, 1, ts)
	require.NoError(t, err)
	require.Equal(t, []*KVPair{{Key: longPrefix, Value: []byte("long prefix")}}, reverse)
	keys, err = st.ScanKeysAt(ctx, []byte("a\x00"), end, 1, ts)
	require.NoError(t, err)
	require.Equal(t, [][]byte{longPrefix}, keys)
}

func TestPebbleScanLongExclusiveEndBoundsPrefixProbes(t *testing.T) {
	t.Parallel()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	const ts = 10
	end := bytes.Repeat([]byte{'a'}, 64<<10)
	require.NoError(t, st.PutAt(t.Context(), end, []byte("excluded"), ts, 0))
	require.NoError(t, st.PutAt(t.Context(), []byte("z"), []byte("also excluded"), ts, 0))

	disk, ok := st.(*pebbleStore)
	require.True(t, ok)
	snapshot := disk.db.NewSnapshot()
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	for _, reverse := range []bool{false, true} {
		iter, err := snapshot.NewIter(&pebble.IterOptions{UpperBound: end})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, iter.Close()) })
		lookup, err := snapshot.NewIter(nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, lookup.Close()) })

		page := pebbleScanPage{lookup: lookup, limit: 1, ts: ts, reverse: reverse}
		require.NoError(t, disk.fillScanPage(t.Context(), iter, &page, nil, end))
		require.Empty(t, page.rows)
		require.Less(t, lookup.Stats().ForwardSeekCount[pebble.InterfaceCall], 32,
			"absent prefixes should share an empty physical range")
	}
}

func TestPebbleHistoricalScanFiltersFutureVersions(t *testing.T) {
	t.Parallel()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	const ts = 10
	for i := range 4096 {
		require.NoError(t, st.PutAt(t.Context(), []byte("a"), nil, uint64(ts+1+i), 0))
	}
	// This logical key starts with an encoded future version of a, so
	// skipping the physical interval up to a@ts would also skip this row.
	extension := encodeKey([]byte("a"), 2048)
	require.NoError(t, st.PutAt(t.Context(), extension, []byte("extension"), ts, 0))
	require.NoError(t, st.PutAt(t.Context(), []byte("b"), []byte("next page"), ts, 0))

	work := &scanWorkContext{Context: t.Context()}
	rows, err := st.ScanAt(work, nil, nil, 1, ts)
	require.NoError(t, err)
	require.Equal(t, []*KVPair{{Key: extension, Value: []byte("extension")}}, rows)
	require.Less(t, work.checks, 32, "future rows should not enter the page loop")
	work.checks = 0
	keys, err := st.ScanKeysAt(work, nil, nil, 1, ts)
	require.NoError(t, err)
	require.Equal(t, [][]byte{extension}, keys)
	require.Less(t, work.checks, 32, "future rows should not enter the keys-only page loop")
	keys, err = st.ScanKeysAt(t.Context(), append(bytes.Clone(extension), 0), nil, 1, ts)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("b")}, keys)
}

type scanWorkContext struct {
	context.Context
	checks int
}

func (c *scanWorkContext) Err() error {
	c.checks++
	return c.Context.Err()
}

func TestPebbleScanOrderMatchesMVCCWithBinaryBounds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	disk, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	memory := NewMVCCStore()
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
		require.NoError(t, memory.Close())
	})

	for _, st := range []MVCCStore{disk, memory} {
		for _, key := range []string{"", "\x00", "a", "a\x00", "a\x00\x00", "a\x00\xff", "a\xff", "a\xff\xff", "\xff", "\xff\xff"} {
			require.NoError(t, st.PutAt(ctx, []byte(key), []byte("old:"+key), 10, 0))
			require.NoError(t, st.PutAt(ctx, []byte(key), []byte("new:"+key), math.MaxUint64-1, 0))
		}
		require.NoError(t, st.DeleteAt(ctx, []byte("a\x00"), 20))
		require.NoError(t, st.PutAt(ctx, []byte("a\xff"), []byte("expired"), 20, 30))
	}

	bounds := [][]byte{nil, {}, {0}, []byte("a"), []byte("a\x00"), []byte("a\x00\x01"), []byte("a\xff"), {0xff}, {0xff, 0xff}}
	for _, start := range bounds {
		for _, end := range bounds {
			for _, ts := range []uint64{30, math.MaxUint64} {
				for _, limit := range []int{1, 2, 5, 20} {
					checkPebbleScanAgainstMVCC(t, disk, memory, start, end, limit, ts)
				}
			}
		}
	}
}

func checkPebbleScanAgainstMVCC(t *testing.T, disk, memory MVCCStore, start, end []byte, limit int, ts uint64) {
	t.Helper()
	ctx := t.Context()
	wantForward, err := memory.ScanAt(ctx, start, end, limit, ts)
	require.NoError(t, err)
	forward, err := disk.ScanAt(ctx, start, end, limit, ts)
	require.NoError(t, err)
	require.Equal(t, wantForward, forward, "forward [%q,%q) limit %d ts %d", start, end, limit, ts)

	keys, err := disk.ScanKeysAt(ctx, start, end, limit, ts)
	require.NoError(t, err)
	require.Equal(t, keysFromStoreKVs(wantForward), keys, "keys [%q,%q) limit %d ts %d", start, end, limit, ts)

	wantReverse, err := memory.ReverseScanAt(ctx, start, end, limit, ts)
	require.NoError(t, err)
	reverse, err := disk.ReverseScanAt(ctx, start, end, limit, ts)
	require.NoError(t, err)
	require.Equal(t, wantReverse, reverse, "reverse [%q,%q) limit %d ts %d", start, end, limit, ts)
}

func BenchmarkPebbleScanKeysAtOrdered(b *testing.B) {
	benchmarkPebbleScanPage(b, false, func(ctx context.Context, st MVCCStore, start, end []byte, limit int) (int, error) {
		keys, err := st.ScanKeysAt(ctx, start, end, limit, 11)
		return len(keys), err
	})
}

func BenchmarkPebbleScanReverseKeyRowsAtOrdered(b *testing.B) {
	benchmarkPebbleScanPage(b, false, func(ctx context.Context, st MVCCStore, start, end []byte, limit int) (int, error) {
		scanner, ok := st.(ReverseKeyRowScanner)
		if !ok {
			return 0, ErrNotSupported
		}
		rows, err := scanner.ReverseScanKeyRowsAt(ctx, start, end, limit, 11)
		return len(rows), err
	})
}

func BenchmarkPebbleScanValuesAtOrdered(b *testing.B) {
	for _, tc := range []struct {
		name string
		scan func(MVCCStore, context.Context, []byte, []byte, int, uint64) ([]*KVPair, error)
	}{
		{"forward", MVCCStore.ScanAt},
		{"reverse", MVCCStore.ReverseScanAt},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for _, prefixes := range []bool{false, true} {
				name := "ordinary"
				if prefixes {
					name = "prefix_pairs"
				}
				b.Run(name, func(b *testing.B) {
					benchmarkPebbleScanPage(b, prefixes, func(ctx context.Context, st MVCCStore, start, end []byte, limit int) (int, error) {
						rows, err := tc.scan(st, ctx, start, end, limit, 11)
						return len(rows), err
					})
				})
			}
		})
	}
}

func BenchmarkPebbleScanReviewCases(b *testing.B) {
	const ts = 10
	for _, tc := range []struct {
		name  string
		end   []byte
		setup func(*testing.B, MVCCStore)
		count int
	}{
		{
			name: "long_exclusive_end", end: bytes.Repeat([]byte{'a'}, 64<<10),
			setup: func(b *testing.B, st MVCCStore) {
				require.NoError(b, st.PutAt(b.Context(), bytes.Repeat([]byte{'a'}, 64<<10), nil, ts, 0))
				require.NoError(b, st.PutAt(b.Context(), []byte("z"), nil, ts, 0))
			},
		},
		{
			name: "future_versions", count: 1,
			setup: func(b *testing.B, st MVCCStore) {
				for i := range 4096 {
					require.NoError(b, st.PutAt(b.Context(), []byte("a"), nil, uint64(ts+1+i), 0))
				}
				require.NoError(b, st.PutAt(b.Context(), []byte("b"), nil, ts, 0))
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			st, err := NewPebbleStore(b.TempDir())
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, st.Close()) })
			tc.setup(b, st)
			b.ReportAllocs()
			for b.Loop() {
				rows, err := st.ScanAt(b.Context(), nil, tc.end, 1, ts)
				require.NoError(b, err)
				require.Len(b, rows, tc.count)
			}
		})
	}
}

func benchmarkPebbleScanPage(b *testing.B, prefixes bool, scan func(context.Context, MVCCStore, []byte, []byte, int) (int, error)) {
	st, err := NewPebbleStore(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, st.Close()) })
	const pageLimit = 1024
	mutations := make([]*KVPairMutation, 0, 2*pageLimit)
	value := bytes.Repeat([]byte{'v'}, 64)
	for i := range pageLimit {
		key := fmt.Appendf(nil, "key/%04d", i)
		mutations = append(mutations, &KVPairMutation{Op: OpTypePut, Key: key, Value: value})
		if prefixes {
			mutations = append(mutations, &KVPairMutation{Op: OpTypePut, Key: append(bytes.Clone(key), 0), Value: value})
		}
	}
	require.NoError(b, st.ApplyMutations(b.Context(), mutations, nil, 0, 10))
	start, end := []byte("key/"), []byte("key0")
	for _, limit := range []int{64, pageLimit} {
		b.Run(fmt.Sprintf("limit=%d", limit), func(b *testing.B) {
			ctx := b.Context()
			rows, err := scan(ctx, st, start, end, limit)
			require.NoError(b, err)
			require.Equal(b, limit, rows)
			b.ReportAllocs()
			for b.Loop() {
				_, err := scan(ctx, st, start, end, limit)
				require.NoError(b, err)
			}
		})
	}
}
