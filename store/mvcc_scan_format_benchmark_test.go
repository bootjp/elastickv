package store

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func BenchmarkPebblePublicScanFormats(b *testing.B) {
	const (
		prefixes = 128
		versions = 64
		readTS   = versions / 2
		limit    = 64
	)
	keys := make([][]byte, 0, 2*prefixes)
	for i := range prefixes {
		key := fmt.Appendf(nil, "key/%04d", i)
		keys = append(keys, key, append(bytes.Clone(key), 0, 0xff))
	}
	// The exclusive end is an extension of a stored prefix.
	start, end := keys[2], keys[len(keys)-1]
	for _, format := range []struct {
		name string
		keys pebbleKeyFormat
	}{
		{"v1", pebbleLegacyKeys},
		{"v2", pebbleMemComparableKeys},
	} {
		b.Run(format.name, func(b *testing.B) {
			s := openScanBenchmarkStore(b, format.keys)
			for ts := uint64(1); ts <= versions; ts++ {
				for _, key := range keys {
					require.NoError(b, s.PutAt(b.Context(), key, key, ts, 0))
				}
			}
			require.NoError(b, s.db.Flush())

			for _, direction := range []struct {
				name    string
				scan    func(context.Context, []byte, []byte, int, uint64) ([]*KVPair, error)
				bounded func(context.Context, []byte, []byte, int, int, uint64) ([]*KVPair, bool, error)
				first   []byte
			}{
				{"forward", s.ScanAt, s.ScanAtPhysicalLimit, start},
				{"reverse", s.ReverseScanAt, s.ReverseScanAtPhysicalLimit, keys[len(keys)-2]},
			} {
				b.Run(direction.name, func(b *testing.B) {
					b.Run("visible-limit", func(b *testing.B) {
						benchmarkPublicScan(b, direction.first, limit, false, func(ctx context.Context) ([]*KVPair, bool, error) {
							rows, err := direction.scan(ctx, start, end, limit, readTS)
							return rows, false, err
						})
					})
					b.Run("physical-limit", func(b *testing.B) {
						benchmarkPublicScan(b, direction.first, limit, true, func(ctx context.Context) ([]*KVPair, bool, error) {
							return direction.bounded(ctx, start, end, limit+1, limit, readTS)
						})
					})
				})
			}
		})
	}
}

func benchmarkPublicScan(b *testing.B, first []byte, limit int, wantLimited bool, scan func(context.Context) ([]*KVPair, bool, error)) {
	b.Helper()
	ctx := b.Context()
	rows, limited, err := scan(ctx)
	require.NoError(b, err)
	require.Equal(b, wantLimited, limited)
	require.Len(b, rows, limit)
	require.Equal(b, first, rows[0].Key)
	b.ReportAllocs()

	for b.Loop() {
		if _, _, err := scan(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func openScanBenchmarkStore(b *testing.B, format pebbleKeyFormat) *pebbleStore {
	b.Helper()
	dir := filepath.Join(b.TempDir(), "fsm.db")
	if format == pebbleMemComparableKeys {
		require.NoError(b, writeSnapshotCandidate(dir, format, false, func(db *pebble.DB) error {
			return format.initializeEmptySnapshotDB(db)
		}))
	}
	s, err := newPebbleStoreInFormat(dir, format)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, s.Close()) })
	return s
}
