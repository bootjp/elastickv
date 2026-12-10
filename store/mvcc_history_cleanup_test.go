package store

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCCleanupWithDifferentGCProgressKeepsTombstone(t *testing.T) {
	ctx := t.Context()
	const floor = 1 << 56
	key := []byte("a")
	old := MVCCVersion{Key: key, CommitTS: 1, Value: []byte("older")}
	anchor := MVCCVersion{Key: key, CommitTS: floor, Tombstone: true}
	var plan MVCCCleanupPlan
	id := MigrationCaptureIdentity{JobID: 9, SourceGroupID: 2, Generation: 1, Index: 10, Lineage: [32]byte{7}}
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			s := openTestMemComparableStore(t, format)
			require.NoError(t, s.PutAt(ctx, key, old.Value, old.CommitTS, 0))
			require.NoError(t, s.PutAt(ctx, []byte("a\xff\xff"), []byte("extension"), 2, 0))
			require.NoError(t, s.DeleteAt(ctx, key, anchor.CommitTS))
			if format == pebbleMemComparableKeys {
				require.NoError(t, s.Compact(ctx, floor))
			}
			require.NoError(t, s.ApplyRaftEntry(ctx, 11, func(ctx context.Context) error {
				return s.StageMVCCActivation(ctx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1, Term: 3,
					Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
			}))
			hold := MVCCHistoryHold{Source: id, ConfigurationIndex: 1, PrepareIndex: 12}
			_, err := s.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
			require.NoError(t, err)
			_, err = s.CompactSlice(ctx, floor+1)
			require.NoError(t, err)
			hold.Floor = floor
			_, err = s.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)

			opts := CleanupVersionsOptions{JobID: id.JobID, AppliedIndex: 14, MaxVersions: 2, MaxBytes: 1024,
				AcceptVersion: func(_, _ []byte) bool { return true }}
			if format == pebbleLegacyKeys {
				plan, err = s.PlanMVCCCleanup(ctx, opts, hold, []byte("same selection"))
				require.NoError(t, err)
				require.Equal(t, []MVCCCleanupVersion{{
					Key: key, CommitTS: old.CommitTS, Digest: MVCCPromotionDigest(old),
					Bytes: versionExportSize(key, len(old.Value)), AnchorTS: anchor.CommitTS, AnchorDigest: MVCCPromotionDigest(anchor),
				}}, plan.Versions)
			}
			result, err := s.ApplyMVCCCleanupPlan(ctx, opts, plan)
			require.NoError(t, err)
			require.Equal(t, CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: plan.Versions[0].Bytes}, result)
			_, err = s.GetAt(ctx, key, math.MaxUint64)
			require.ErrorIs(t, err, ErrKeyNotFound)
			_, err = s.GetAt(ctx, key, 1)
			require.ErrorIs(t, err, ErrReadTSCompacted)
			checkMVCCHistoryHoldAfterSnapshot(t, s, hold, opts.AppliedIndex)

			opts.AppliedIndex++
			invalid := plan
			invalid.Versions = []MVCCCleanupVersion{plan.Versions[0]}
			invalid.Versions[0].CommitTS = anchor.CommitTS
			_, err = s.ApplyMVCCCleanupPlan(ctx, opts, invalid)
			require.ErrorIs(t, err, ErrStaleMVCCCleanupPlan)
		})
	}
}

func checkMVCCHistoryHoldAfterSnapshot(t *testing.T, source *pebbleStore, hold MVCCHistoryHold, index uint64) {
	t.Helper()
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	var data bytes.Buffer
	_, err = snapshot.WriteTo(&data)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, target.RestoreRaftSnapshotGeneration(bytes.NewReader(data.Bytes()), index, []byte("generation"), func() error { return nil }))
	recovered, report, has, err := target.ReadMVCCHistoryHold(t.Context())
	require.NoError(t, err)
	require.True(t, has)
	require.Equal(t, hold, recovered)
	require.Equal(t, MVCCHistoryWatermarks{Committed: hold.Floor}, report)
	_, err = target.GetAt(t.Context(), []byte("a"), math.MaxUint64)
	require.ErrorIs(t, err, ErrKeyNotFound)
}
