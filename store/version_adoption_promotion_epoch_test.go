package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPromotionEpochEncryptedReopen(t *testing.T) {
	for name, format := range map[string]pebbleKeyFormat{"v1": pebbleLegacyKeys, "v2": pebbleMemComparableKeys} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "fsm.db")
			if format == pebbleMemComparableKeys {
				require.NoError(t, writeSnapshotCandidate(dir, format, false, format.initializeEmptySnapshotDB))
			}
			cipher := encryptiontest.NewCipher(t, 1)
			open := func(generation uint16) *pebbleStore {
				s, err := newPebbleStoreInFormat(dir, format, WithEncryption(cipher,
					encryption.NewDeterministicNonceFactory(1, generation), func() (uint32, bool) { return 1, true }),
					WithMVCCResealEpochProvider(func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
						return nil, errors.New("promotion must not request conversion or restore resealing")
					}))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				return s
			}
			s := open(1)
			activateVersionAdoptionForTest(t, s)
			// Exercise the batch shared by indexed and exact promotion without
			// fabricating a successful job admission for a v3 request.
			_, err := s.finishCompletedPebblePromotion(PromoteVersionsOptions{AppliedIndex: 2}, PromotionState{Done: true}, pebble.NoSync)
			require.NoError(t, err)
			require.NoError(t, s.Close())

			s = open(2)
			require.Equal(t, uint64(2), adoptionEpochForTest(t, s))
			require.Equal(t, uint64(2), s.versionRetirement.adoptionEpoch)
			replay, err := s.pebblePromotionReplayed(2)
			require.NoError(t, err)
			require.True(t, replay)
			next, err := s.versionRetirement.promotionEpoch(3)
			require.NoError(t, err)
			require.Equal(t, uint64(3), next)

			raw, err := raftControlKey([]byte(versionAdoptionMetadataKey))
			require.NoError(t, err)
			data, closer, err := s.db.Get(format.meta(raw))
			require.NoError(t, err)
			value, err := decodeValue(data)
			require.NoError(t, closer.Close())
			require.NoError(t, err)
			require.Equal(t, encStateEncrypted, value.EncState)
			if format == pebbleMemComparableKeys {
				_, closer, err := s.db.Get(raw)
				if err == nil {
					require.NoError(t, closer.Close())
				}
				require.ErrorIs(t, err, pebble.ErrNotFound)
			}
		})
	}
}

func TestV3PromotionRefusalPreservesEpochAndStaging(t *testing.T) {
	for _, tc := range []struct {
		name   string
		staged bool
		done   bool
		replay bool
	}{
		{name: "empty"},
		{name: "staged", staged: true},
		{name: "persisted done", done: true},
		{name: "replayed index", staged: true, replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(t *testing.T, st MVCCStore) {
				opts := adoptionPromotionForTest(8, 8)
				if tc.replay {
					opts.AppliedIndex = 7
				}
				plan := prepareRefusedPromotion(t, st, opts, tc.staged)
				if tc.done {
					seedPromotionState(t, st, opts.JobID, PromotionState{Done: true, PromotedRows: 2, MaxPromotedTS: 12})
				}
				require.NoError(t, raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), 7, func(ctx context.Context) error {
					_, err := StageRaftEntryProgress(ctx, 7)
					return err
				}))
				checkRefusedPromotion(t, st, opts, plan)
			}
			t.Run("memory", func(t *testing.T) { check(t, newTestMVCCStore(t)) })
			t.Run("pebble-v1", func(t *testing.T) { check(t, openTestMemComparableStore(t, pebbleLegacyKeys)) })
			t.Run("pebble-v2", func(t *testing.T) { check(t, openTestMemComparableStore(t, pebbleMemComparableKeys)) })
		})
	}
}

func prepareRefusedPromotion(t *testing.T, st MVCCStore, opts PromoteVersionsOptions, staged bool) MVCCPromotionPlan {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, retirementStoreForTest(t, st).ConfigureVersionRetirement(retirementTestCompiler))
	activateVersionAdoptionForTest(t, st)
	require.NoError(t, st.PutAt(ctx, []byte("n"), []byte("retired"), 10, 0))
	applyRetirementForTest(t, st, 2)
	plan := MVCCPromotionPlan{Done: true, Source: MigrationCaptureIdentity{
		JobID: opts.JobID, SourceGroupID: 2, Generation: 1, Index: 2, Lineage: [32]byte{1},
	}}
	// Even an acknowledged empty bracket lacks route-wide absence evidence.
	batch := ImportVersionsOptions{JobID: opts.JobID, AppliedIndex: 3, BatchSeq: 1, BracketID: 1}
	if staged {
		row := MVCCVersion{Key: []byte("staging/n"), CommitTS: 10, Value: []byte("return"), ExpireAt: 1000}
		batch.Versions = []MVCCVersion{row}
		plan.Versions = []MVCCPromotionVersion{{Key: row.Key, TargetKey: []byte("n"), CommitTS: row.CommitTS, Digest: MVCCPromotionDigest(row)}}
	}
	_, err := st.ImportVersionsRaft(ctx, batch)
	require.NoError(t, err)
	if s, ok := st.(*pebbleStore); ok {
		sealPromotionTargetForTest(t, s, plan.Source, MVCCActivation{Index: 4, ConfigurationIndex: 1, Term: 1,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
		hold := MVCCHistoryHold{Source: plan.Source, ConfigurationIndex: 1, PrepareIndex: 5, Start: opts.StartKey, End: opts.EndKey}
		_, err := s.ApplyMVCCHistoryHold(ctx, 5, hold, MVCCHistoryPrepare)
		require.NoError(t, err)
		hold.Floor = 1
		_, err = s.ApplyMVCCHistoryHold(ctx, 6, hold, MVCCHistoryConfirm)
		require.NoError(t, err)
		plan.Hold = &hold
	}
	return plan
}

func checkRefusedPromotion(t *testing.T, st MVCCStore, opts PromoteVersionsOptions, plan MVCCPromotionPlan) {
	t.Helper()
	calls := 0
	opts.AdoptionAuthority = func(MVCCVersion, VersionRetirement) error {
		calls++
		return nil
	}
	before := readRefusedPromotionState(t, st, opts.JobID)
	require.Equal(t, uint64(7), before.index)
	require.Len(t, before.rows, 1+len(plan.Versions))
	checkStaged := func() {
		t.Helper()
		for _, ref := range plan.Versions {
			value, err := st.GetAt(t.Context(), ref.Key, 30)
			require.NoError(t, err)
			require.Equal(t, []byte("return"), value)
		}
	}
	checkStaged()
	check := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, ErrLegacyAliasMigration)
		require.Zero(t, calls)
		require.Equal(t, before, readRefusedPromotionState(t, st, opts.JobID))
		checkStaged()
		_, err = st.GetAt(t.Context(), []byte("n"), 30)
		require.ErrorIs(t, err, ErrKeyNotFound)
	}
	promoter, ok := st.(MigrationPromoter)
	require.True(t, ok)
	_, err := promoter.PromoteVersions(t.Context(), opts)
	check(err)
	if s, ok := st.(*pebbleStore); ok {
		_, err = s.PlanMVCCPromotion(t.Context(), opts, *plan.Hold)
		check(err)
		_, err = s.ApplyMVCCPromotionPlan(t.Context(), opts, plan)
		check(err)
	}
}

type refusedPromotionState struct {
	rows        []MVCCVersion
	progress    PromotionState
	hasProgress bool
	epoch       uint64
	index       uint64
	lastCommit  uint64
}

func readRefusedPromotionState(t *testing.T, st MVCCStore, job uint64) refusedPromotionState {
	t.Helper()
	// Include both the retired live version and the private staged version.
	rows, err := st.ExportVersions(t.Context(), ExportVersionsOptions{
		StartKey: []byte("n"), EndKey: []byte("t"), MaxVersions: 10, includeRetired: true,
	})
	require.NoError(t, err)
	require.True(t, rows.Done)
	reader, ok := st.(MigrationPromotionStateReader)
	require.True(t, ok)
	progress, found := migrationPromotionState(t, t.Context(), reader, job)
	state := refusedPromotionState{rows: rows.Versions, progress: progress, hasProgress: found,
		epoch: adoptionEpochForTest(t, st), lastCommit: st.LastCommitTS()}
	switch s := st.(type) {
	case *mvccStore:
		s.mtx.RLock()
		state.index = s.controlAppliedIndex
		s.mtx.RUnlock()
	case *pebbleStore:
		index, present, err := s.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		state.index = index
	}
	return state
}
