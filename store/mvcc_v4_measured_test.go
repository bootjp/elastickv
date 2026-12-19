package store

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkV4MeasuredAdmission(b *testing.B) {
	s := openTestMemComparableStore(b, pebbleMemComparableKeys)
	require.NoError(b, s.ApplyRaftEntry(b.Context(), 1, func(tx context.Context) error {
		value := make([]byte, 4096)
		for i := range uint64(16384) {
			key := binary.BigEndian.AppendUint64([]byte("migration-v4/page"), i)
			if err := stageV4Metadata(tx, s, key, value); err != nil {
				return err
			}
		}
		budget, err := v4AdmissionBudget(tx, s, true)
		if err != nil {
			return err
		}
		return budget.stage(tx, s)
	}))
	for _, mode := range []string{"recount", "incremental"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				err := s.ApplyRaftEntry(b.Context(), 2, func(tx context.Context) error {
					if mode == "recount" {
						s.raftEntryScopeFrom(tx).v4Measured = v4MeasuredUsage{}
					}
					_, err := v4AdmissionBudget(tx, s, false)
					return err
				})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestV4MeasuredUsageMatchesFullScan(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		s := openTestMemComparableStore(t, format)
		check := func(ctx context.Context) {
			t.Helper()
			got, err := v4AdmissionBudget(ctx, s, true)
			require.NoError(t, err)
			sc := s.raftEntryScopeFrom(ctx)
			warm := sc.v4Measured
			require.Same(t, sc.db, warm.db.Value())
			sc.v4Measured = v4MeasuredUsage{}
			want, err := v4AdmissionBudget(ctx, s, true)
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.True(t, warm == sc.v4Measured)
		}
		ctx := t.Context()
		page := []byte("migration-v4/page")
		slot := []byte("migration-v4-index/slot")
		require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
			require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 4096)))
			check(tx)
			require.NoError(t, stageV4Metadata(tx, s, slot, make([]byte, 8)))
			require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 100)))
			check(tx)
			return nil
		}))
		require.Equal(t, int64(2), s.v4Measured.records)
		err := s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
			require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 512)))
			check(tx)
			return context.Canceled
		})
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
			check(tx)
			for _, name := range []string{"migration-v4-index0", "migration-v40", "other"} {
				require.NoError(t, stageV4Metadata(tx, s, []byte(name), make([]byte, 150)))
			}
			require.NoError(t, s.DeleteRaftControlMetadata(context.WithValue(tx, v4MetadataScope{}, true), slot))
			check(tx)
			return nil
		}))
		require.Equal(t, int64(1), s.v4Measured.records)
	}
}
