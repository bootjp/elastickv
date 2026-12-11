package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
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

func TestMVCCCleanupSkipsTimestampZeroControl(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			st := openTestMemComparableStore(t, format)
			key := []byte(ReplicatedControlPrefix + "capability")
			value := []byte("enabled")
			ok, err := st.ApplyReplicatedControlState(t.Context(), key, value, 1)
			require.NoError(t, err)
			require.True(t, ok)
			for _, k := range []string{"a", "z"} {
				require.NoError(t, st.PutAt(t.Context(), []byte(k), []byte("older"), 1, 0))
				require.NoError(t, st.PutAt(t.Context(), []byte(k), []byte("anchor"), 2, 0))
			}
			hold := prepareTestHistoryHold(t, st)
			hold.Floor = 2
			_, err = st.ApplyMVCCHistoryHold(t.Context(), 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			opts := CleanupVersionsOptions{JobID: hold.Source.JobID, MaxVersions: 1, MaxBytes: 1024,
				AcceptVersion: func(_, _ []byte) bool { return true }}
			plan, err := st.PlanMVCCCleanup(ctx, opts, hold, nil)
			require.NoError(t, err)
			require.False(t, plan.Done)
			require.Len(t, plan.Versions, 1)
			require.Equal(t, "a", string(plan.Versions[0].Key))
			opts.AppliedIndex = 14
			_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
			require.NoError(t, err)
			opts.Cursor, opts.AppliedIndex = plan.Next, 0
			plan, err = st.PlanMVCCCleanup(ctx, opts, hold, nil)
			require.NoError(t, err)
			require.True(t, plan.Done)
			require.Len(t, plan.Versions, 1)
			require.Equal(t, "z", string(plan.Versions[0].Key))
			opts.AppliedIndex = 15
			_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
			require.NoError(t, err)
			got, err := st.GetAt(ctx, key, hold.Floor)
			require.NoError(t, err)
			require.Equal(t, value, got)
		})
	}
}

func TestMVCCHistoryHoldDefersInternalRecordReclamation(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			st := openTestMemComparableStore(t, format)
			ctx := t.Context()
			targets := []InternalRecordTombstone{
				{Key: []byte("!txn|int|retired"), CommitTS: 2},
				{Key: []byte("!redis|txn-wide-list|retired"), CommitTS: 2},
				{Key: binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+"retired"), 1), CommitTS: 2},
			}
			seedTestHistoryReclamation(t, st, targets)
			st.SetMinRetainedTS(2)

			hold := prepareTestHistoryHold(t, st)
			checkTestHistoryReclamation(t, st, targets, ErrMVCCHistoryHeld)
			hold.Floor = 2
			_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)
			opts := CleanupVersionsOptions{JobID: hold.Source.JobID, MaxVersions: 8, MaxBytes: 4096,
				AcceptVersion: func(_, _ []byte) bool { return true }}
			plan, err := st.PlanMVCCCleanup(ctx, opts, hold, nil)
			require.NoError(t, err)
			require.True(t, plan.Done)
			require.Len(t, plan.Versions, len(targets))
			checkTestHistoryReclamation(t, st, targets, ErrMVCCHistoryHeld)
			opts.AppliedIndex = 14
			_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
			require.NoError(t, err)
			_, err = st.ApplyMVCCHistoryHold(ctx, 15, hold, MVCCHistoryRelease)
			require.NoError(t, err)
			checkTestHistoryReclamation(t, st, targets, nil)
		})
	}
}

func prepareTestHistoryHold(t *testing.T, st *pebbleStore) MVCCHistoryHold {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, st.ApplyRaftEntry(ctx, 11, func(ctx context.Context) error {
		return st.StageMVCCActivation(ctx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1,
			Term: 3, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	hold := MVCCHistoryHold{Source: MigrationCaptureIdentity{JobID: 9, SourceGroupID: 2, Generation: 1,
		Index: 10, Lineage: [32]byte{7}}, ConfigurationIndex: 1, PrepareIndex: 12}
	_, err := st.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	return hold
}

func seedTestHistoryReclamation(t *testing.T, st *pebbleStore, targets []InternalRecordTombstone) {
	t.Helper()
	ctx := t.Context()
	for _, target := range targets {
		require.NoError(t, st.PutAt(ctx, target.Key, []byte("older"), 1, 0))
	}
	require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
		_, err := st.StageRedisFenceGC(ctx, RedisFenceGCBatch{})
		return err
	}))
	require.NoError(t, st.PutAt(ctx, targets[1].Key, []byte(RedisFenceValue), 2, 0))
	require.NoError(t, st.ApplyRaftEntry(ctx, 2, func(ctx context.Context) error {
		_, err := st.StageRedisFenceGC(ctx, RedisFenceGCBatch{ExpectedSequence: 1,
			Candidates: []RedisFenceRetirement{RedisFenceRetirement(targets[1])}})
		return err
	}))
	require.NoError(t, st.DeleteAt(ctx, targets[0].Key, 2))
	raw := encodeValue([]byte(txnDecisionGCTombstone), true, 0, encStateCleartext)
	require.NoError(t, st.db.Set(st.keys.point(targets[2].Key, 2), raw, pebble.Sync))
}

func checkTestHistoryReclamation(t *testing.T, st *pebbleStore, targets []InternalRecordTombstone, wantErr error) {
	t.Helper()
	ctx := t.Context()
	_, err := st.ReclaimInternalRecord(ctx, targets[0])
	require.ErrorIs(t, err, wantErr, "generic reclaim")
	err = st.ReclaimRedisFenceGC(ctx, []RedisFenceRetirement{RedisFenceRetirement(targets[1])})
	require.ErrorIs(t, err, wantErr, "Redis fence reclaim")
	_, err = st.ReclaimTxnDecisionGC(ctx, targets[2:], nil)
	require.ErrorIs(t, err, wantErr, "transaction-decision reclaim")
	for _, target := range targets {
		found, err := st.CommittedVersionAt(ctx, target.Key, target.CommitTS)
		require.NoError(t, err)
		require.Equal(t, wantErr != nil, found, "retirement anchor for %s", target.Key)
	}
}
