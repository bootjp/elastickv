package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRaftEntryLatestRecordExactKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
	}{{"activated-v1", pebbleLegacyKeys}, {"v2", pebbleMemComparableKeys}} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, tc.keys)
			ctx := t.Context()
			activation := MVCCActivation{Group: 2, Index: 2, ConfigurationIndex: 1, Term: 1,
				Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
			require.NoError(t, s.ApplyRaftEntry(ctx, 2, func(ctx context.Context) error {
				return s.StageMVCCActivation(ctx, activation)
			}))
			require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("base"), 10, 15))
			require.NoError(t, s.DeleteAt(ctx, []byte("a\x00"), 11))
			require.NoError(t, s.ApplyRaftEntry(ctx, 3, func(ctx context.Context) error {
				head, err := RaftEntryLatestRecord(ctx, []byte("a"))
				require.NoError(t, err)
				require.Equal(t, VersionedValue{TS: 10, ExpireAt: 15}, head)
				head, err = RaftEntryLatestRecord(ctx, []byte("a\x00"))
				require.NoError(t, err)
				require.Equal(t, VersionedValue{TS: 11, Tombstone: true}, head)
				// This logical key equals the v2 physical version prefix for "a".
				_, err = RaftEntryLatestRecord(ctx, []byte("\x01a\x00\x01"))
				require.ErrorIs(t, err, ErrKeyNotFound)
				return nil
			}))
		})
	}
}

func TestRaftEntryLatestRecordRetirement(t *testing.T) {
	check := func(t *testing.T, st MVCCStore) {
		t.Helper()
		ctx := t.Context()
		key := []byte("n")
		require.NoError(t, st.PutAt(ctx, key, []byte("old"), 20, 0))
		checkAbsent := func(ctx context.Context) {
			_, err := GetVersionAt(ctx, st, key, 30)
			require.ErrorIs(t, err, ErrKeyNotFound)
			_, err = RaftEntryLatestRecord(ctx, key)
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
		applier := raftEntryApplier(t, st)
		require.NoError(t, applier.ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
			if _, err := StageRaftEntryProgress(ctx, 1); err != nil {
				return err
			}
			if err := retirementStoreForTest(t, st).StageVersionRetirement(ctx, retirementTestRecord()); err != nil {
				return err
			}
			checkAbsent(ctx)
			return nil
		}))
		require.NoError(t, applier.ApplyRaftEntry(ctx, 2, func(ctx context.Context) error {
			checkAbsent(ctx)
			return nil
		}))
	}
	forEachRetirementStore(t, check)
	t.Run("v2", func(t *testing.T) {
		s := openTestMemComparableStore(t, pebbleMemComparableKeys)
		require.NoError(t, s.ConfigureVersionRetirement(retirementTestCompiler))
		check(t, s)
	})
}
