package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func newDrainInventoryFixture(t *testing.T, format pebbleKeyFormat, opts ...PebbleStoreOption) (*pebbleStore, MigrationDrainInventory) {
	t.Helper()
	s := openTestMemComparableStore(t, format, opts...)
	activation := MVCCActivation{Group: 7, Lineage: [16]byte{1}, Term: 2, ConfigurationIndex: 1, Index: 2, EntryDigest: [32]byte{1}}
	require.NoError(t, s.ApplyRaftEntry(t.Context(), activation.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, activation)
	}))
	return s, MigrationDrainInventory{Group: activation.Group, Lineage: activation.Lineage, Index: 20, CatalogIndex: 50, FenceDigest: [32]byte{2}, Jobs: []MigrationDrainJob{}}
}

func publishDrainInventory(t *testing.T, s *pebbleStore, inventory MigrationDrainInventory) error {
	t.Helper()
	return s.ApplyRaftEntry(t.Context(), inventory.Index, func(ctx context.Context) error {
		return s.StageMigrationDrainInventory(ctx, inventory)
	})
}

func checkDrainInventory(t *testing.T, s *pebbleStore, index uint64) error {
	t.Helper()
	return s.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		_, err := s.VerifiedMigrationDrainAttempt(ctx, index, [32]byte{2})
		return err
	})
}

func completeDrainJob(id uint64) MigrationDrainJob {
	return MigrationDrainJob{
		JobID: id, Catalog: MigrationDrainCompleted, Source: MigrationDrainCompleted, Target: MigrationDrainCompleted,
		ExpectedBrackets: 2,
		Brackets:         []MigrationDrainBracket{{1, MigrationDrainBracketImported}, {2, MigrationDrainBracketEmpty}},
	}
}

func TestRouteScopedMigrationDrainOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*MigrationDrainJob)
		want error
	}{
		{"completed with explicit empty bracket", func(_ *MigrationDrainJob) {}, nil},
		{"source unfinished", func(j *MigrationDrainJob) { j.Source = MigrationDrainPending }, ErrMVCCHistoryNotDrained},
		{"target unfinished", func(j *MigrationDrainJob) { j.Target = MigrationDrainPending }, ErrMVCCHistoryNotDrained},
		{"catalog unfinished", func(j *MigrationDrainJob) { j.Catalog = MigrationDrainPending }, ErrMVCCHistoryNotDrained},
		{"empty bracket never closed", func(j *MigrationDrainJob) { j.Brackets[1].Outcome = MigrationDrainBracketPending }, ErrMVCCHistoryNotDrained},
		{"abandonment unfinished", func(j *MigrationDrainJob) {
			j.Catalog, j.Source, j.Target = MigrationDrainAbandoned, MigrationDrainAbandoned, MigrationDrainPending
		}, ErrMVCCHistoryNotDrained},
		{"abandoned", func(j *MigrationDrainJob) {
			j.Catalog, j.Source, j.Target = MigrationDrainAbandoned, MigrationDrainAbandoned, MigrationDrainAbandoned
			j.Brackets[0].Outcome = MigrationDrainBracketDiscarded
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
			job := completeDrainJob(7)
			tc.edit(&job)
			inventory.Jobs = append(inventory.Jobs, completeDrainJob(1), job)
			require.NoError(t, publishDrainInventory(t, s, inventory))
			require.ErrorIs(t, checkDrainInventory(t, s, inventory.Index+1), tc.want)
		})
	}
}

func TestRouteScopedMigrationDrainLocalSource(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	session := startOnlineCaptureTest(t, s)
	_, found, err := s.MigrationPromotionState(t.Context(), session.Identity.JobID)
	require.NoError(t, err)
	require.False(t, found)
	require.ErrorIs(t, checkDrainInventory(t, s, 11), ErrMigrationDrainEvidenceUnavailable)
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMVCCHistoryNotDrained)

	// A completed promotion still cannot close source capture. Include the
	// promotion in the inventory and model a contradictory closure claim.
	require.NoError(t, s.db.Set(s.keys.meta(migrationPromoteMetaKeyBytes), encodeMigrationPromotionStates(
		map[uint64]PromotionState{session.Identity.JobID: {Done: true}},
	), pebble.Sync))
	inventory.Index = 22
	inventory.Jobs = []MigrationDrainJob{completeDrainJob(session.Identity.JobID)}
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 23), ErrMVCCHistoryNotDrained)
}

func TestRouteScopedMigrationDrainOnlineTarget(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	source := OnlineMigrationSession{
		Version: OnlineMigrationVersion, Identity: captureTestIdentity(8),
		StartIndex: 8, LastIndex: 8, ConfigurationIndex: 3, RouteStart: []byte("m"), RouteEnd: []byte("z"),
	}
	require.NoError(t, s.ApplyRaftEntry(t.Context(), 10, func(ctx context.Context) error {
		return PrepareOnlineMigrationTarget(ctx, s, source, 3, func([]byte) bool { return false })
	}))
	inventory.Jobs = []MigrationDrainJob{completeDrainJob(source.Identity.JobID)}
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMVCCHistoryNotDrained)
	require.NoError(t, s.ClearMigrationState(t.Context(), source.Identity.JobID, 22))
	inventory.Index = 23
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.NoError(t, checkDrainInventory(t, s, 24))
}

func TestRouteScopedMigrationDrainLocalImport(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	_, err := s.ImportVersionsRaft(t.Context(), ImportVersionsOptions{
		JobID: 7, AppliedIndex: 10, BracketID: 1, BatchSeq: 1, Cursor: []byte("c1"),
		Versions: []MVCCVersion{{Key: []byte("stage|k"), CommitTS: 100, Value: []byte("v")}},
	})
	require.NoError(t, err)
	require.ErrorIs(t, checkDrainInventory(t, s, 11), ErrMigrationDrainEvidenceUnavailable)
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMigrationDrainEvidenceUnavailable)

	job := completeDrainJob(7)
	job.Brackets[0].Outcome = MigrationDrainBracketEmpty
	inventory.Index, inventory.Jobs = 22, []MigrationDrainJob{job}
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 23), ErrMigrationDrainEvidenceUnavailable)

	inventory.Index, inventory.Jobs[0].Brackets[0].Outcome = 24, MigrationDrainBracketImported
	inventory.Jobs[0].Target = MigrationDrainPending
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 25), ErrMVCCHistoryNotDrained)

	inventory.Index, inventory.Jobs[0].Target = 26, MigrationDrainCompleted
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, checkDrainInventory(t, s, 27), ErrMVCCHistoryNotDrained)

	require.NoError(t, s.ClearMigrationState(t.Context(), job.JobID, 27))
	inventory.Index = 28
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.NoError(t, checkDrainInventory(t, s, 29))
}

func TestRouteScopedMigrationDrainSurvivesSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		format pebbleKeyFormat
		sst    bool
	}{
		{"native with explicit zero jobs", pebbleMemComparableKeys, false},
		{"sst with a completed job", pebbleMemComparableKeys, true},
		{"memcomparable with a completed job", pebbleMemComparableKeys, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, inventory := newDrainInventoryFixture(t, tc.format)
			if tc.sst || tc.format == pebbleMemComparableKeys {
				inventory.Jobs = []MigrationDrainJob{completeDrainJob(7)}
			}
			require.NoError(t, publishDrainInventory(t, source, inventory))
			require.NoError(t, checkDrainInventory(t, source, 21))
			snap, err := source.Snapshot()
			require.NoError(t, err)
			var image bytes.Buffer
			_, err = snap.WriteTo(&image)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			target := openTestMemComparableStore(t, tc.format)
			require.NoError(t, target.Restore(bytes.NewReader(image.Bytes())))
			require.NoError(t, checkDrainInventory(t, target, 21))
			require.ErrorIs(t, checkDrainInventory(t, target, 20), ErrMigrationDrainEvidenceUnavailable)
			require.NoError(t, target.SetDurableAppliedIndex(21))
			require.ErrorIs(t, checkDrainInventory(t, target, 22), ErrMigrationDrainEvidenceUnavailable)
		})
	}
}

func TestRouteScopedMigrationDrainRejectsInvalidPublication(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*MigrationDrainInventory)
	}{
		{"missing roster", func(i *MigrationDrainInventory) { i.Jobs = nil }},
		{"missing fence", func(i *MigrationDrainInventory) { i.FenceDigest = [32]byte{} }},
		{"missing bracket", func(i *MigrationDrainInventory) { i.Jobs[0].Brackets = i.Jobs[0].Brackets[:1] }},
		{"duplicate bracket", func(i *MigrationDrainInventory) { i.Jobs[0].Brackets[1].BracketID = 1 }},
		{"duplicate job", func(i *MigrationDrainInventory) { i.Jobs = append(i.Jobs, i.Jobs[0]) }},
		{"unknown outcome", func(i *MigrationDrainInventory) { i.Jobs[0].Target = 0 }},
		{"wrong lineage", func(i *MigrationDrainInventory) { i.Lineage[0]++ }},
		{"wrong group", func(i *MigrationDrainInventory) { i.Group++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
			inventory.Jobs = []MigrationDrainJob{completeDrainJob(7)}
			tc.edit(&inventory)
			require.ErrorIs(t, publishDrainInventory(t, s, inventory), ErrMigrationDrainEvidenceUnavailable)
			require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMigrationDrainEvidenceUnavailable)
		})
	}
}

func TestRouteScopedMigrationDrainMissingOrCorruptInventory(t *testing.T) {
	for _, tc := range []string{"missing", "bad value", "bad checksum", "unknown version"} {
		t.Run(tc, func(t *testing.T) {
			s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
			require.NoError(t, publishDrainInventory(t, s, inventory))
			key := s.keys.meta([]byte(RaftControlMetadataPrefix + migrationDrainInventoryKey))
			raw, err := encodeMigrationDrainInventory(inventory)
			require.NoError(t, err)
			switch tc {
			case "missing":
				require.NoError(t, s.db.Delete(key, pebble.Sync))
			case "bad value":
				require.NoError(t, s.db.Set(key, []byte{0}, pebble.Sync))
			case "bad checksum":
				raw[len(raw)-1] ^= 1
				require.NoError(t, s.db.Set(key, encodeValue(raw, false, 0, 0), pebble.Sync))
			case "unknown version":
				raw[0]++
				require.NoError(t, s.db.Set(key, encodeValue(raw, false, 0, 0), pebble.Sync))
			}
			require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMigrationDrainEvidenceUnavailable)
		})
	}
}

func TestRouteScopedMigrationDrainScope(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	require.ErrorIs(t, s.StageMigrationDrainInventory(t.Context(), inventory), ErrRaftControlScopeRequired)
	require.ErrorIs(t, s.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
		return s.StageMigrationDrainInventory(ctx, inventory)
	}), ErrRaftControlScopeRequired)
	require.ErrorIs(t, s.ApplyRaftEntry(t.Context(), 20, func(ctx context.Context) error {
		if err := s.StageMigrationDrainInventory(ctx, inventory); err != nil {
			return err
		}
		_, err := s.VerifiedMigrationDrainAttempt(ctx, 20, [32]byte{2})
		return err
	}), ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, checkDrainInventory(t, s, 21), ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, s.ApplyRaftEntry(t.Context(), 20, func(ctx context.Context) error {
		if err := s.StageMigrationDrainInventory(ctx, inventory); err != nil {
			return err
		}
		return s.StageRaftControlMetadata(ctx, []byte("other"), []byte("other"))
	}), ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, s.ApplyRaftEntry(t.Context(), 20, func(ctx context.Context) error {
		return s.StageRaftControlMetadata(ctx, []byte(migrationDrainInventoryKey), nil)
	}), ErrMigrationDrainEvidenceUnavailable)
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.ErrorIs(t, publishDrainInventory(t, s, inventory), ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, s.ApplyRaftEntry(t.Context(), 21, func(ctx context.Context) error {
		return s.DeleteRaftControlMetadata(ctx, []byte(migrationDrainInventoryKey))
	}), ErrMigrationDrainEvidenceUnavailable)
	require.NoError(t, checkDrainInventory(t, s, 21))
}

func TestMigrationDrainPublicationRejectsNoOpData(t *testing.T) {
	for _, tc := range []struct {
		name  string
		apply func(context.Context, *pebbleStore, uint64) error
	}{
		{"empty mutation", func(ctx context.Context, s *pebbleStore, index uint64) error {
			return s.ApplyMutationsRaftAt(ctx, nil, nil, 1, 2, index)
		}},
		{"empty prepared mutation", func(ctx context.Context, s *pebbleStore, index uint64) error {
			return s.ApplyPreparedMutationsRaftAt(ctx, nil, nil, 1, 2, nil, index)
		}},
		{"empty projection", func(ctx context.Context, s *pebbleStore, _ uint64) error {
			return s.StageRaftEntryMutationsPreservingLastCommitTS(ctx, nil, nil, 1, 2)
		}},
		{"empty prefix delete", func(ctx context.Context, s *pebbleStore, index uint64) error {
			return s.DeletePrefixesAtRaftAt(ctx, nil, 2, index)
		}},
		{"empty decision GC", func(ctx context.Context, s *pebbleStore, _ uint64) error {
			return s.StageTxnDecisionGCTombstones(ctx, nil)
		}},
		{"stale Redis GC", func(ctx context.Context, s *pebbleStore, _ uint64) error {
			_, err := s.StageRedisFenceGC(ctx, RedisFenceGCBatch{ExpectedSequence: 1})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
			for _, order := range []string{"data first", "inventory first"} {
				t.Run(order, func(t *testing.T) {
					err := s.ApplyRaftEntry(t.Context(), inventory.Index, func(ctx context.Context) error {
						if order == "data first" {
							require.NoError(t, tc.apply(ctx, s, inventory.Index))
							require.ErrorIs(t, s.StageMigrationDrainInventory(ctx, inventory), ErrMigrationDrainEvidenceUnavailable)
						} else {
							require.NoError(t, s.StageMigrationDrainInventory(ctx, inventory))
							require.ErrorIs(t, tc.apply(ctx, s, inventory.Index), ErrMigrationDrainEvidenceUnavailable)
						}
						return nil // Ignoring the staging error must still roll back the entry.
					})
					require.ErrorIs(t, err, ErrMigrationDrainEvidenceUnavailable)
					_, err = s.ReadMigrationDrainInventory(t.Context())
					require.ErrorIs(t, err, ErrKeyNotFound)
				})
			}
		})
	}
}

func TestMigrationDrainPublicationAllowsReads(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	require.NoError(t, s.ApplyRaftEntry(t.Context(), inventory.Index, func(ctx context.Context) error {
		_, err := s.GetAt(ctx, []byte("missing"), 100)
		require.ErrorIs(t, err, ErrKeyNotFound)
		require.NoError(t, s.StageMigrationDrainInventory(ctx, inventory))
		staged, err := s.ReadMigrationDrainInventory(ctx)
		require.NoError(t, err)
		require.Equal(t, inventory, staged)
		return nil
	}))
	require.NoError(t, checkDrainInventory(t, s, inventory.Index+1))
}

func TestRouteScopedMigrationDrainRetainsOpenPlans(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	job := completeDrainJob(7)
	job.Source = MigrationDrainPending
	inventory.Jobs = []MigrationDrainJob{job}
	require.NoError(t, publishDrainInventory(t, s, inventory))
	inventory.Index++
	inventory.Jobs = []MigrationDrainJob{}
	require.ErrorIs(t, publishDrainInventory(t, s, inventory), ErrMigrationDrainEvidenceUnavailable)

	job.Brackets[1].BracketID = 3
	inventory.Jobs = []MigrationDrainJob{job}
	require.ErrorIs(t, publishDrainInventory(t, s, inventory), ErrMigrationDrainEvidenceUnavailable)

	inventory.Jobs = []MigrationDrainJob{completeDrainJob(7)}
	require.NoError(t, publishDrainInventory(t, s, inventory))
	require.NoError(t, checkDrainInventory(t, s, 22))
}
