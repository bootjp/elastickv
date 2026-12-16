package store

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble/v2"
)

// The same fixture is run against each physical MVCC format. The point read
// uses the public MVCC API, including iterator creation and value decoding.
func BenchmarkPebblePointSharedPrefix(b *testing.B) {
	const keyCount = 4096
	for _, format := range []struct {
		name string
		key  pebbleKeyFormat
	}{{"legacy", pebbleLegacyKeys}, {"memcomparable", pebbleMemComparableKeys}} {
		b.Run(format.name, func(b *testing.B) { benchmarkPointSharedPrefixFormat(b, format.key, keyCount) })
	}
}

func benchmarkPointSharedPrefixFormat(b *testing.B, format pebbleKeyFormat, keyCount int) {
	st := openPointBenchmarkStore(b, format)
	defer st.Close()
	keys := make([][]byte, keyCount)
	prefix := bytes.Repeat([]byte("p"), 120)
	for i := range keys {
		keys[i] = fmt.Appendf(bytes.Clone(prefix), "%08x", i)
	}
	seedPointBenchmarkVersions(b, st, keys)
	ctx := context.Background()
	for _, key := range keys {
		if _, err := st.GetAt(ctx, key, 64); err != nil {
			b.Fatalf("warm read: %v", err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := st.GetAt(ctx, keys[(i*313)&(keyCount-1)], 64); err != nil {
			b.Fatal(err)
		}
	}
}

func openPointBenchmarkStore(b *testing.B, format pebbleKeyFormat) *pebbleStore {
	b.Helper()
	dir := b.TempDir()
	if format == pebbleMemComparableKeys {
		seed, err := pebble.Open(dir, &pebble.Options{Comparer: mvccV2Comparer})
		if err != nil {
			b.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			b.Fatal(err)
		}
		if err := writeMigrationFormat(dir, MemComparableMigrationResult{Format: mvccV2ComparerName}); err != nil {
			b.Fatal(err)
		}
	}
	st, err := newPebbleStoreInFormat(dir, format)
	if err != nil {
		b.Fatal(err)
	}
	return st
}

func seedPointBenchmarkVersions(b *testing.B, st *pebbleStore, keys [][]byte) {
	b.Helper()
	value := encodeValue(bytes.Repeat([]byte("v"), 64), false, 0, 0)
	batch := st.db.NewBatch()
	for _, key := range keys {
		for version := uint64(1); version <= 128; version++ {
			if err := batch.Set(st.keys.point(key, version), value, nil); err != nil {
				b.Fatal(err)
			}
		}
		if batch.Count() >= 1024 {
			if err := batch.Commit(pebble.NoSync); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		b.Fatal(err)
	}
	if err := batch.Close(); err != nil {
		b.Fatal(err)
	}
	if err := st.db.Flush(); err != nil {
		b.Fatal(err)
	}
}
