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

func TestExactMVCCCleanupRetirementAuthority(t *testing.T) {
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	activateVersionAdoptionForTest(t, st)
	key := []byte("n")
	require.NoError(t, st.PutAt(ctx, key, []byte("old"), 1, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("anchor"), 2, 0))
	hold := prepareTestHistoryHoldRange(t, st, key, PrefixScanEnd(key))
	hold.Floor = 2
	_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	opts := exactCleanupTestOptions(t, st, hold, 2)
	opts.AppliedIndex = 14
	plan, err := st.PlanMVCCCleanup(ctx, opts, hold, []byte("selection"))
	require.NoError(t, err)
	require.Len(t, plan.Versions, 1)

	unproved := opts
	unproved.Retirement = nil
	_, err = st.ApplyMVCCCleanupPlan(ctx, unproved, plan)
	require.ErrorIs(t, err, ErrMigrationCleanupCutover)
	index, present, err := st.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 13, index)
	require.EqualValues(t, 1, adoptionEpochForTest(t, st))

	require.NoError(t, st.ConfigureVersionRetirement(func(raw []byte) (VersionRetirementSelector, error) {
		selector, err := retirementTestCompiler(raw)
		selector.NoReclaim = true
		return selector, err
	}))
	page, err := st.ApplyMVCCCleanupPlan(ctx, opts, plan)
	require.NoError(t, err)
	require.Equal(t, CleanupVersionsResult{Done: true, RetirementID: opts.Retirement.ID}, page)
	require.EqualValues(t, 2, adoptionEpochForTest(t, st))
	_, closer, err := st.db.Get(st.keys.point(key, 1))
	require.NoError(t, err)
	require.NoError(t, closer.Close())
	plan.Versions = nil
	opts.AppliedIndex++
	_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
	require.NoError(t, err)
	require.EqualValues(t, 2, adoptionEpochForTest(t, st))
}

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
			hold := MVCCHistoryHold{Source: id, Start: key, End: []byte("b"), ConfigurationIndex: 1, PrepareIndex: 12}
			_, err := s.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
			require.NoError(t, err)
			_, err = s.CompactSlice(ctx, floor+1)
			require.NoError(t, err)
			hold.Floor = floor
			_, err = s.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)

			opts := exactCleanupTestOptions(t, s, hold, 2)
			opts.AppliedIndex = 14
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
			require.Equal(t, CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: plan.Versions[0].Bytes, RetirementID: opts.Retirement.ID}, result)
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
	require.NoError(t, target.ConfigureVersionRetirement(retirementTestCompiler))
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
			hold := prepareTestHistoryHoldRange(t, st, []byte("a"), []byte("{"))
			hold.Floor = 2
			_, err = st.ApplyMVCCHistoryHold(t.Context(), 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			opts := exactCleanupTestOptions(t, st, hold, 1)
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
			targets := historyReclaimTestTargets{
				generic:     InternalRecordTombstone{Key: []byte("!txn|int|retired"), CommitTS: 2},
				redisFence:  InternalRecordTombstone{Key: []byte("!redis|txn-wide-list|retired"), CommitTS: 2},
				txnDecision: InternalRecordTombstone{Key: binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+"retired"), 1), CommitTS: 2},
			}
			seedTestHistoryReclamation(t, st, targets)
			st.SetMinRetainedTS(2)

			hold := prepareTestHistoryHoldRange(t, st, []byte("!redis"), []byte("!u"))
			checkTestHistoryReclamation(t, st, targets, ErrMVCCHistoryHeld)
			hold.Floor = 2
			_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
			require.NoError(t, err)
			opts := exactCleanupTestOptions(t, st, hold, 8)
			plan, err := st.PlanMVCCCleanup(ctx, opts, hold, nil)
			require.NoError(t, err)
			require.True(t, plan.Done)
			require.Len(t, plan.Versions, len(targets.all()))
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
	return prepareTestHistoryHoldRange(t, st, nil, nil)
}

func exactCleanupTestOptions(t *testing.T, st *pebbleStore, hold MVCCHistoryHold, rows int) CleanupVersionsOptions {
	t.Helper()
	opts := authorizedCleanupForTest(t, st, CleanupVersionsOptions{JobID: hold.Source.JobID,
		StartKey: hold.Start, EndKey: hold.End, MaxCommitTS: 1, ExcludeLegacyAliases: true,
		MaxVersions: rows, MaxBytes: 4096, AcceptVersion: func(_, _ []byte) bool { return true }})
	opts.Retirement.GroupID, opts.Retirement.ConfigurationIndex = hold.Source.SourceGroupID, hold.ConfigurationIndex
	return opts
}

func prepareTestHistoryHoldRange(t *testing.T, st *pebbleStore, start, end []byte) MVCCHistoryHold {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, st.ApplyRaftEntry(ctx, 11, func(ctx context.Context) error {
		return st.StageMVCCActivation(ctx, MVCCActivation{Group: 2, Index: 11, ConfigurationIndex: 1,
			Term: 3, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	hold := MVCCHistoryHold{Source: MigrationCaptureIdentity{JobID: 9, SourceGroupID: 2, Generation: 1,
		Index: 10, Lineage: [32]byte{7}}, ConfigurationIndex: 1, PrepareIndex: 12, Start: start, End: end}
	_, err := st.ApplyMVCCHistoryHold(ctx, 12, hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	return hold
}

type historyReclaimTestTargets struct {
	generic, redisFence, txnDecision InternalRecordTombstone
}

func (t historyReclaimTestTargets) all() [3]InternalRecordTombstone {
	return [3]InternalRecordTombstone{t.generic, t.redisFence, t.txnDecision}
}

func seedTestHistoryReclamation(t *testing.T, st *pebbleStore, targets historyReclaimTestTargets) {
	t.Helper()
	ctx := t.Context()
	for _, target := range targets.all() {
		require.NoError(t, st.PutAt(ctx, target.Key, []byte("older"), 1, 0))
	}
	require.NoError(t, st.ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
		_, err := st.StageRedisFenceGC(ctx, RedisFenceGCBatch{})
		return err
	}))
	require.NoError(t, st.PutAt(ctx, targets.redisFence.Key, []byte(RedisFenceValue), 2, 0))
	require.NoError(t, st.ApplyRaftEntry(ctx, 2, func(ctx context.Context) error {
		_, err := st.StageRedisFenceGC(ctx, RedisFenceGCBatch{ExpectedSequence: 1,
			Candidates: []RedisFenceRetirement{RedisFenceRetirement(targets.redisFence)}})
		return err
	}))
	require.NoError(t, st.DeleteAt(ctx, targets.generic.Key, 2))
	raw := encodeValue([]byte(txnDecisionGCTombstone), true, 0, encStateCleartext)
	require.NoError(t, st.db.Set(st.keys.point(targets.txnDecision.Key, 2), raw, pebble.Sync))
}

func checkTestHistoryReclamation(t *testing.T, st *pebbleStore, targets historyReclaimTestTargets, wantErr error) {
	t.Helper()
	ctx := t.Context()
	_, err := st.ReclaimInternalRecord(ctx, targets.generic)
	require.ErrorIs(t, err, wantErr, "generic reclaim")
	err = st.ReclaimRedisFenceGC(ctx, []RedisFenceRetirement{RedisFenceRetirement(targets.redisFence)})
	require.ErrorIs(t, err, wantErr, "Redis fence reclaim")
	_, err = st.ReclaimTxnDecisionGC(ctx, []InternalRecordTombstone{targets.txnDecision}, nil)
	require.ErrorIs(t, err, wantErr, "transaction-decision reclaim")
	for _, target := range targets.all() {
		found, err := st.CommittedVersionAt(ctx, target.Key, target.CommitTS)
		require.NoError(t, err)
		require.Equal(t, wantErr != nil, found, "retirement anchor for %s", target.Key)
	}
}

func TestMVCCCleanupWithFullyReclaimedInternalHistory(t *testing.T) {
	ctx := t.Context()
	target := InternalRecordTombstone{Key: []byte("!txn|int|retired"), CommitTS: 2}
	leader := openTestMemComparableStore(t, pebbleLegacyKeys)
	follower := openTestMemComparableStore(t, pebbleMemComparableKeys)
	for _, st := range []*pebbleStore{leader, follower} {
		require.NoError(t, st.PutAt(ctx, target.Key, []byte("older"), 1, 0))
		require.NoError(t, st.DeleteAt(ctx, target.Key, target.CommitTS))
	}
	follower.SetMinRetainedTS(target.CommitTS)
	reclaimed, err := follower.ReclaimInternalRecord(ctx, target)
	require.NoError(t, err)
	require.Equal(t, InternalRecordReclaimed, reclaimed)

	var hold MVCCHistoryHold
	for _, st := range []*pebbleStore{leader, follower} {
		hold = prepareTestHistoryHoldRange(t, st, target.Key, PrefixScanEnd(target.Key))
		hold.Floor = target.CommitTS
		_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
		require.NoError(t, err)
	}
	opts := exactCleanupTestOptions(t, leader, hold, 2)
	require.NoError(t, follower.ConfigureVersionRetirement(retirementTestCompiler))
	opts.AppliedIndex = 14
	plan, err := leader.PlanMVCCCleanup(ctx, opts, hold, nil)
	require.NoError(t, err)
	require.Len(t, plan.Versions, 1)
	want, err := leader.ApplyMVCCCleanupPlan(ctx, opts, plan)
	require.NoError(t, err)
	got, err := follower.ApplyMVCCCleanupPlan(ctx, opts, plan)
	require.NoError(t, err)
	require.Equal(t, want, got)
	for _, st := range []*pebbleStore{leader, follower} {
		_, err := st.GetAt(ctx, target.Key, hold.Floor)
		require.ErrorIs(t, err, ErrKeyNotFound)
	}
}

func TestMVCCHistoryHoldDefersLogicalRetirement(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			ctx := t.Context()
			st := openTestMemComparableStore(t, format)
			fence := RedisFenceRetirement{Key: []byte("!redis|txn-wide-list|live"), CommitTS: 2}
			decision := InternalRecordTombstone{Key: binary.BigEndian.AppendUint64([]byte(txnDecisionCommitPrefix+"live"), 1), CommitTS: 2}
			for _, key := range [][]byte{fence.Key, decision.Key} {
				require.NoError(t, st.PutAt(ctx, key, []byte("older"), 1, 0))
			}
			stageFence := func(index uint64, cmd RedisFenceGCBatch) error {
				return st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
					_, err := st.StageRedisFenceGC(tx, cmd)
					return err
				})
			}
			require.NoError(t, stageFence(1, RedisFenceGCBatch{}))
			require.NoError(t, st.PutAt(ctx, fence.Key, []byte(RedisFenceValue), 2, 0))
			require.NoError(t, st.PutAt(ctx, decision.Key, binary.BigEndian.AppendUint64([]byte{1}, 2), 2, 0))
			cmd := RedisFenceGCBatch{ExpectedSequence: 1, Candidates: []RedisFenceRetirement{fence}}

			hold := prepareTestHistoryHoldRange(t, st, []byte("!redis"), []byte("!u"))
			require.ErrorIs(t, stageFence(13, cmd), ErrMVCCHistoryHeld)
			hold.Floor = 2
			_, err := st.ApplyMVCCHistoryHold(ctx, 14, hold, MVCCHistoryConfirm)
			require.NoError(t, err)
			opts := exactCleanupTestOptions(t, st, hold, 4)
			opts.AppliedIndex = 17
			plan, err := st.PlanMVCCCleanup(ctx, opts, hold, nil)
			require.NoError(t, err)
			require.Len(t, plan.Versions, 2)
			retireDecision := func(index uint64) error {
				return st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
					if err := st.StageTxnDecisionGCTombstones(tx, []InternalRecordTombstone{decision}); err != nil {
						return err
					}
					return st.StageTxnDecisionGCState(tx, TxnDecisionGCState{
						Groups: []uint64{2}, Floor: 2, DrainedIndex: 9, RetiredIndex: 10, Done: true,
					})
				})
			}
			require.ErrorIs(t, stageFence(15, cmd), ErrMVCCHistoryHeld)
			require.ErrorIs(t, retireDecision(16), ErrMVCCHistoryHeld)
			_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
			require.NoError(t, err)
			_, err = st.ApplyMVCCHistoryHold(ctx, 18, hold, MVCCHistoryRelease)
			require.NoError(t, err)
			require.NoError(t, stageFence(19, cmd))
			require.NoError(t, retireDecision(20))
			for _, key := range [][]byte{fence.Key, decision.Key} {
				_, err := st.getAt(ctx, key, math.MaxUint64, nil)
				require.ErrorIs(t, err, ErrKeyNotFound, "%s", key)
			}
		})
	}
}
