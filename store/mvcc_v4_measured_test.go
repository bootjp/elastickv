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
		budget, err := v4AdmissionBudgetWithCredit(tx, s, true, 0)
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
					_, err := v4AdmissionBudgetWithCredit(tx, s, false, 0)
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
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	admit := func(ctx context.Context) v4ControlBudget {
		t.Helper()
		budget, err := v4AdmissionBudgetWithCredit(ctx, s, true, 0)
		require.NoError(t, err)
		return budget
	}
	check := func(ctx context.Context) {
		t.Helper()
		sc := s.raftEntryScopeFrom(ctx)
		// Admission would silently rebuild a missing measurement.
		warm := sc.v4Measured
		// Compare pointers directly so a failure never formats a live Pebble DB.
		require.True(t, warm.db.Value() == sc.db, "missing measurement for the active database before admission")
		got := admit(ctx)
		sc.v4Measured = v4MeasuredUsage{}
		want := admit(ctx)
		require.Equal(t, want, got)
		require.True(t, sc.v4Measured.db.Value() == sc.db, "recount did not populate the measurement")
		require.Equal(t, sc.v4Measured.records, warm.records)
		require.Equal(t, sc.v4Measured.size, warm.size)
	}
	ctx := t.Context()
	page := []byte("migration-v4/page")
	slot := []byte("migration-v4-index/slot")
	require.NoError(t, s.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 4096)))
		admit(tx) // Seed the first measurement from the staged page.
		check(tx)
		require.NoError(t, stageV4Metadata(tx, s, slot, make([]byte, 8)))
		check(tx)
		require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 100)))
		check(tx)
		return nil
	}))
	committed := s.v4Measured
	require.Equal(t, int64(2), committed.records)
	err := s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		require.NoError(t, stageV4Metadata(tx, s, page, make([]byte, 512)))
		check(tx)
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, committed == s.v4Measured, "aborted entry changed the committed measurement")
	require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		check(tx)
		for _, name := range []string{"migration-v4-index0", "migration-v40", "other"} {
			require.NoError(t, stageV4Metadata(tx, s, []byte(name), make([]byte, 150)))
		}
		check(tx)
		require.NoError(t, s.DeleteRaftControlMetadata(context.WithValue(tx, v4MetadataScope{}, true), slot))
		check(tx)
		return nil
	}))
	require.Equal(t, int64(1), s.v4Measured.records)
}
