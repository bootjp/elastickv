package store

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func retirementTestCompiler(selector []byte) (VersionRetirementSelector, error) {
	if !bytes.Equal(selector, []byte("all/v1")) {
		return VersionRetirementSelector{}, ErrVersionRetirementUnavailable
	}
	return VersionRetirementSelector{AuthorizeCutover: func(MigrationServingState, uint64, VersionRetirement) error { return nil }, Match: func(_, _ []byte) bool { return true }}, nil
}

func retirementTestRecord() VersionRetirement {
	return VersionRetirement{ID: "job/7/user", JobID: 7, GroupID: 1, ConfigurationIndex: 9,
		Generation: "owner-1", CommitCeiling: 20, StartKey: []byte("n"), EndKey: []byte("o"), Selector: []byte("all/v1")}
}

// Supply explicit authority for store mechanics tests which exercise page selection.
func authorizedCleanupForTest(t *testing.T, st MVCCStore, opts CleanupVersionsOptions) CleanupVersionsOptions {
	t.Helper()
	require.NoError(t, retirementStoreForTest(t, st).ConfigureVersionRetirement(retirementTestCompiler))
	record := retirementTestRecord()
	record.JobID, record.StartKey, record.EndKey, record.CommitCeiling = opts.JobID, opts.StartKey, opts.EndKey, opts.MaxCommitTS
	opts.Retirement = &record
	return opts
}

func retirementStoreForTest(t *testing.T, st MVCCStore) VersionRetirementStore {
	t.Helper()
	retirement, ok := st.(VersionRetirementStore)
	require.True(t, ok)
	return retirement
}

func forEachRetirementStore(t *testing.T, run func(*testing.T, MVCCStore)) {
	t.Helper()
	for _, kind := range []string{"memory", "pebble", "sst"} {
		t.Run(kind, func(t *testing.T) {
			st := NewMVCCStore()
			if kind != "memory" {
				var err error
				st, err = NewPebbleStore(t.TempDir(), WithSSTIngestSnapshots(kind == "sst"))
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			require.NoError(t, retirementStoreForTest(t, st).ConfigureVersionRetirement(retirementTestCompiler))
			run(t, st)
		})
	}
}

func applyRetirementForTest(t *testing.T, st MVCCStore, index uint64) {
	t.Helper()
	require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		if _, err := StageRaftEntryProgress(ctx, index); err != nil {
			return err
		}
		return retirementStoreForTest(t, st).StageVersionRetirement(ctx, retirementTestRecord())
	}))
}

func TestVersionRetirementPointAndScanVisibility(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		ctx := t.Context()
		require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("old"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("current"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("outside"), []byte("unaffected"), 10, 0))
		applyRetirementForTest(t, st, 1)
		for _, ts := range []uint64{10, 20, 30} {
			_, err := st.GetAt(ctx, []byte("n"), ts)
			require.ErrorIs(t, err, ErrKeyNotFound)
			exists, err := st.ExistsAt(ctx, []byte("n"), ts)
			require.NoError(t, err)
			require.False(t, exists)
			forward, err := st.ScanAt(ctx, []byte("n"), []byte("o"), 10, ts)
			require.NoError(t, err)
			require.Empty(t, forward)
			reverse, err := st.ReverseScanAt(ctx, []byte("n"), []byte("o"), 10, ts)
			require.NoError(t, err)
			require.Empty(t, reverse)
			keys, err := st.ScanKeysAt(ctx, []byte("n"), []byte("o"), 10, ts)
			require.NoError(t, err)
			require.Empty(t, keys)
		}
		_, found, err := st.LatestCommitTS(ctx, []byte("n"))
		require.NoError(t, err)
		require.False(t, found)
		found, err = st.CommittedVersionAt(ctx, []byte("n"), 20)
		require.NoError(t, err)
		require.False(t, found)
		value, err := st.GetAt(ctx, []byte("outside"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("unaffected"), value)
		require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("new-generation"), 40, 0))
		row, err := GetVersionAt(ctx, st, []byte("n"), 50)
		require.NoError(t, err)
		require.Equal(t, uint64(40), row.TS)
		require.Equal(t, []byte("new-generation"), row.Value)
	})
}

func TestVersionRetirementAtomicityAndIdentity(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("live"), 20, 0))
		rejected := errors.New("discard entry")
		err := raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
			if err := retirementStoreForTest(t, st).StageVersionRetirement(ctx, retirementTestRecord()); err != nil {
				return err
			}
			return rejected
		})
		require.ErrorIs(t, err, rejected)
		value, err := st.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("live"), value)
		applyRetirementForTest(t, st, 1)
		applyRetirementForTest(t, st, 2)
		err = raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 3, func(ctx context.Context) error {
			record := retirementTestRecord()
			record.CommitCeiling++
			return retirementStoreForTest(t, st).StageVersionRetirement(ctx, record)
		})
		require.ErrorIs(t, err, ErrVersionRetirementConflict)
	})
}

func TestVersionRetirementSurvivesSnapshotAndRequiresCompiler(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, source MVCCStore) {
		require.NoError(t, source.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
		require.NoError(t, source.PutAt(t.Context(), []byte("n"), []byte("head"), 20, 0))
		applyRetirementForTest(t, source, 1)
		snapshot, err := source.Snapshot()
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Close()) }()
		var payload bytes.Buffer
		_, err = snapshot.WriteTo(&payload)
		require.NoError(t, err)
		destinations := []MVCCStore{openSSTSnapshotTestStore(t, t.TempDir())}
		if _, memory := source.(*mvccStore); memory {
			destinations = append(destinations, NewMVCCStore())
		}
		for _, destination := range destinations {
			require.NoError(t, destination.Restore(bytes.NewReader(payload.Bytes())))
			_, err := destination.GetAt(t.Context(), []byte("n"), 30)
			require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
			require.NoError(t, retirementStoreForTest(t, destination).ConfigureVersionRetirement(retirementTestCompiler))
			_, err = destination.GetAt(t.Context(), []byte("n"), 30)
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
	})
}

func TestVersionRetirementEncryptedReopen(t *testing.T) {
	fixture := newEncryptedStoreFixture(t, 1)
	require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
	require.NoError(t, fixture.mvcc.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	applyRetirementForTest(t, fixture.mvcc, 1)
	fixture.closeIfOpen(t)
	fixture.reopen(t)
	_, err := fixture.mvcc.GetAt(t.Context(), []byte("n"), 30)
	require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
	require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
	_, err = fixture.mvcc.GetAt(t.Context(), []byte("n"), 30)
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestVersionRetirementAnchorSurvivesSameTimestampReturn(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		ctx := t.Context()
		activateVersionAdoptionForTest(t, st)
		require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("unchanged"), 10, 1000))
		require.NoError(t, st.DeleteAt(ctx, []byte("n-deleted"), 12))
		record := retirementTestRecord()
		record.NoReclaim = true
		retirement := retirementStoreForTest(t, st)
		require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(ctx, 2, func(ctx context.Context) error {
			if _, err := StageRaftEntryProgress(ctx, 2); err != nil {
				return err
			}
			result, err := StageRaftEntryMigrationCleanup(ctx, CleanupVersionsOptions{
				Retirement: &record, JobID: record.JobID, AppliedIndex: 2, StartKey: record.StartKey,
				EndKey: record.EndKey, MaxCommitTS: record.CommitCeiling, MaxVersions: 10,
			})
			require.NoError(t, err)
			require.Zero(t, result.DeletedRows)
			return retirement.StageVersionRetirement(ctx, record)
		}))
		stageAdoptionRowsForTest(t, st, 8, 3)
		adoptRowsForTest(t, st, 8, 4)
		sweep, err := retirement.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
		require.NoError(t, err)
		require.Equal(t, CleanupVersionsResult{Done: true}, sweep)
		assertAdoptedRowsForTest(t, st, 3)
	})
}

func TestVersionRetirementOldRecordReclaimPolicy(t *testing.T) {
	record := retirementTestRecord()
	data, err := json.Marshal([]VersionRetirement{record})
	require.NoError(t, err)
	require.NotContains(t, string(data), "NoReclaim")
	for _, anchor := range []bool{false, true} {
		state, err := decodeVersionRetirements(data, func(selector []byte) (VersionRetirementSelector, error) {
			compiled, err := retirementTestCompiler(selector)
			compiled.NoReclaim = anchor
			return compiled, err
		})
		require.NoError(t, err)
		page, err := state.reclamationOptions(record.JobID, record.ID)
		require.NoError(t, err)
		require.Equal(t, anchor, page == nil)
		encoded, err := encodeVersionRetirements(state.records)
		require.NoError(t, err)
		if anchor {
			require.Contains(t, string(encoded), `"NoReclaim":true`)
		} else {
			require.JSONEq(t, string(data), string(encoded))
		}
	}
}

func TestVersionRetirementRejectsStaleImportsAndFiltersExports(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
		require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("head"), 20, 0))
		applyRetirementForTest(t, st, 1)
		exported, err := st.ExportVersions(t.Context(), ExportVersionsOptions{
			StartKey: []byte("n"), EndKey: []byte("o"), MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, exported.Done)
		require.Empty(t, exported.Versions)
		_, err = st.ImportVersions(t.Context(), ImportVersionsOptions{JobID: 8, BatchSeq: 1,
			Versions: []MVCCVersion{{Key: []byte("n"), CommitTS: 20, Value: []byte("head")}},
		})
		require.ErrorIs(t, err, ErrMigrationRetired)
	})
}

func TestVersionRetirementRejectsStaleWritesBeforeAnyBatchEffects(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		ctx := t.Context()
		require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("old"), 10, 0))
		applyRetirementForTest(t, st, 1)
		mutations := []*KVPairMutation{
			{Op: OpTypePut, Key: []byte("a"), Value: []byte("must-not-land")},
			{Op: OpTypePut, Key: []byte("n"), Value: []byte("retired")},
		}
		require.ErrorIs(t, st.PutAt(ctx, []byte("n"), []byte("retired"), 20, 0), ErrMigrationRetired)
		require.ErrorIs(t, st.DeleteAt(ctx, []byte("n"), 20), ErrMigrationRetired)
		require.ErrorIs(t, st.ApplyMutations(ctx, mutations, nil, 20, 20), ErrMigrationRetired)
		prepared, ok := st.(PreparedMutationApplier)
		require.True(t, ok)
		require.ErrorIs(t, prepared.ApplyPreparedMutationsRaftAt(ctx, mutations, nil, 20, 20, nil, 0), ErrMigrationRetired)
		_, err := st.GetAt(ctx, []byte("a"), 40)
		require.ErrorIs(t, err, ErrKeyNotFound)
		require.ErrorIs(t, st.ExpireAt(ctx, []byte("n"), 50, 30), ErrKeyNotFound)
		require.NoError(t, st.DeletePrefixAt(ctx, []byte("n"), nil, 40))
		_, found, err := st.LatestCommitTS(ctx, []byte("n"))
		require.NoError(t, err)
		require.False(t, found, "prefix delete must not create a new head for a logically absent key")
		require.True(t, IsApplyVerdict(ErrMigrationRetired))
	})
}

func TestVersionRetirementReclamationAgreesAfterIndependentCompaction(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(map[bool]string{false: "uncompacted", true: "compacted"}[compact], func(t *testing.T) {
			dir := t.TempDir()
			api, err := NewPebbleStore(dir)
			require.NoError(t, err)
			st, ok := api.(*pebbleStore)
			require.True(t, ok)
			closed := false
			t.Cleanup(func() {
				if !closed {
					require.NoError(t, st.Close())
				}
			})
			require.NoError(t, st.ConfigureVersionRetirement(retirementTestCompiler))
			require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
			require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("head"), 20, 0))
			if compact {
				require.NoError(t, st.Compact(t.Context(), 21))
			}
			applyRetirementForTest(t, st, 1)
			record := retirementTestRecord()
			var deleted uint64
			var cursor []byte
			for index := uint64(2); index < 6; index++ {
				_, err := GetVersionAt(t.Context(), st, []byte("n"), 30)
				require.ErrorIs(t, err, ErrKeyNotFound)
				var result CleanupVersionsResult
				require.NoError(t, st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
					if _, err := StageRaftEntryProgress(ctx, index); err != nil {
						return err
					}
					var err error
					result, err = StageRaftEntryMigrationCleanup(ctx, CleanupVersionsOptions{Retirement: &record, JobID: 7, AppliedIndex: index,
						StartKey: []byte("n"), EndKey: []byte("o"), MaxCommitTS: 20, MaxVersions: 1, Cursor: cursor})
					return err
				}))
				deleted += result.DeletedRows
				cursor = result.NextCursor
				if result.Done {
					break
				}
			}
			require.NotZero(t, deleted, "physical reclamation must actually remove rows")
			_, err = GetVersionAt(t.Context(), st, []byte("n"), 30)
			require.ErrorIs(t, err, ErrKeyNotFound)
			require.NoError(t, st.Close())
			closed = true
			reopened := openSSTSnapshotTestStore(t, dir)
			require.NoError(t, reopened.ConfigureVersionRetirement(retirementTestCompiler))
			_, err = GetVersionAt(t.Context(), reopened, []byte("n"), 30)
			require.ErrorIs(t, err, ErrKeyNotFound)
		})
	}
}

func TestLegacyAliasCleanupAtStoreBoundary(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		ctx := t.Context()
		key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
		head := MarshalListMetaDelta(ListMetaDelta{LenDelta: 1})
		require.NoError(t, st.PutAt(ctx, key, []byte("base"), 10, 0))
		require.NoError(t, st.PutAt(ctx, key, head, 20, 0))
		retirement := retirementStoreForTest(t, st)
		require.NoError(t, retirement.ConfigureVersionRetirement(func(selector []byte) (VersionRetirementSelector, error) {
			compiled, err := retirementTestCompiler(selector)
			compiled.Match = func(_, v []byte) bool { return IsListMetaDeltaValue(v) }
			compiled.NoReclaim = true
			return compiled, err
		}))
		record := retirementTestRecord()
		record.StartKey = []byte(LegacyListMetaDeltaPrefix)
		record.EndKey = PrefixScanEnd(record.StartKey)
		opts := CleanupVersionsOptions{JobID: record.JobID, StartKey: record.StartKey, EndKey: record.EndKey,
			MaxVersions: 20, MaxCommitTS: 20, AcceptVersion: func(_, _ []byte) bool { return true }}
		cleaner, ok := st.(MigrationCleaner)
		require.True(t, ok)
		_, err := cleaner.CleanupVersions(ctx, opts)
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		opts.AppliedIndex = 1
		err = raftEntryApplier(t, st).ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
			_, err := StageRaftEntryMigrationCleanup(ctx, opts)
			return err
		})
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		opts.AppliedIndex = 0
		opts.Retirement = &record
		result, err := cleaner.CleanupVersions(ctx, opts)
		require.NoError(t, err)
		require.Zero(t, result.DeletedRows)
		opts.AppliedIndex = 1
		require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(ctx, 1, func(ctx context.Context) error {
			if _, err := StageRaftEntryProgress(ctx, 1); err != nil {
				return err
			}
			page, err := StageRaftEntryMigrationCleanup(ctx, opts)
			require.NoError(t, err)
			require.Zero(t, page.DeletedRows)
			return retirement.StageVersionRetirement(ctx, record)
		}))
		sweep, err := retirement.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
		require.NoError(t, err)
		require.Equal(t, CleanupVersionsResult{Done: true}, sweep)
		_, err = st.GetAt(ctx, key, 30)
		require.ErrorIs(t, err, ErrKeyNotFound)
		value, err := st.GetAt(ctx, key, 15)
		require.NoError(t, err)
		require.Equal(t, []byte("base"), value)
		prefix := []byte("stage/")
		require.NoError(t, st.PutAt(ctx, append(bytes.Clone(prefix), key...), value, 10, 0))
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		_, err = promoter.PromoteVersions(ctx, PromoteVersionsOptions{JobID: 8, StartKey: prefix, EndKey: PrefixScanEnd(prefix),
			MaxVersions: 10, TargetKey: func(k []byte) ([]byte, bool) { return bytes.CutPrefix(k, prefix) }})
		require.ErrorIs(t, err, ErrLegacyAliasMigration)
	})
}

func TestCleanupCannotExcludeAliasesToDeleteBaseMetadata(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		key := ListMetaKey([]byte("d|plain"))
		require.Nil(t, ExtractLegacyListUserKeyFromDelta(key))
		require.NoError(t, st.PutAt(t.Context(), key, []byte("base"), 10, 0))
		opts := CleanupVersionsOptions{JobID: 7, StartKey: key, EndKey: PrefixScanEnd(key), MaxVersions: 1, MaxCommitTS: 10, ExcludeLegacyAliases: true}
		cleaner, ok := st.(MigrationCleaner)
		require.True(t, ok)
		_, err := cleaner.CleanupVersions(t.Context(), opts)
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		opts.AppliedIndex = 1
		err = raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
			_, err := StageRaftEntryMigrationCleanup(ctx, opts)
			return err
		})
		require.ErrorIs(t, err, ErrVersionRetirementUnavailable)
		v, err := st.GetAt(t.Context(), key, 20)
		require.NoError(t, err)
		require.Equal(t, []byte("base"), v)
	})
}

func TestPromotionCannotFinishWithMissingBracketProofs(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		for _, bracket := range []uint64{0, 999} {
			if bracket != 0 {
				_, err := st.ImportVersions(t.Context(), ImportVersionsOptions{JobID: 7, BracketID: bracket, BatchSeq: 1})
				require.NoError(t, err)
			}
			promoter, ok := st.(MigrationPromoter)
			require.True(t, ok)
			_, err := promoter.PromoteVersions(t.Context(), PromoteVersionsOptions{JobID: 7, MaxVersions: 10, TargetKey: func(k []byte) ([]byte, bool) { return k, true }})
			require.ErrorIs(t, err, ErrLegacyAliasMigration)
			reader, ok := st.(MigrationPromotionStateReader)
			require.True(t, ok)
			_, exists, err := reader.MigrationPromotionState(t.Context(), 7)
			require.NoError(t, err)
			require.False(t, exists)
		}
	})
}
