package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCExactPromotionAdoptsRetiredTargetOnce(t *testing.T) {
	ctx := t.Context()
	for _, keys := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(fmt.Sprint(keys), func(t *testing.T) {
			s := openTestMemComparableStore(t, keys)
			require.NoError(t, s.ConfigureVersionRetirement(retirementTestCompiler))
			activateVersionAdoptionForTest(t, s)
			row := MVCCVersion{Key: []byte("stage/n"), Value: []byte("return"), CommitTS: 10}
			require.NoError(t, s.PutAt(ctx, []byte("n"), []byte("old"), row.CommitTS, 0))
			require.NoError(t, s.PutAt(ctx, row.Key, row.Value, row.CommitTS, 0))
			applyRetirementForTest(t, s, 2)
			source := MigrationCaptureIdentity{JobID: 8, SourceGroupID: 2, Generation: 1, Index: 2, Lineage: [32]byte{1}}
			target := OnlineMigrationTarget{Source: OnlineMigrationSession{Identity: source, Sealed: true}, Ready: true}
			raw, err := json.Marshal(target)
			require.NoError(t, err)
			require.NoError(t, s.ApplyRaftEntry(ctx, 3, func(ctx context.Context) error {
				if err := s.StageMVCCActivation(ctx, MVCCActivation{Index: 3, ConfigurationIndex: 1, Term: 1,
					Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}); err != nil {
					return err
				}
				return s.StageRaftControlMetadata(ctx, onlineMigrationKey("target", source.JobID, 0), raw)
			}))
			opts := PromoteVersionsOptions{JobID: source.JobID, AppliedIndex: 4, MaxVersions: 1,
				StartKey: []byte("stage/"), EndKey: PrefixScanEnd([]byte("stage/")),
				TargetKey: func(key []byte) ([]byte, bool) { return bytes.CutPrefix(key, []byte("stage/")) }}
			plan := MVCCPromotionPlan{Source: source, Done: true, Versions: []MVCCPromotionVersion{
				{Key: row.Key, TargetKey: []byte("n"), CommitTS: row.CommitTS, Digest: MVCCPromotionDigest(row)},
			}}
			_, err = s.ApplyMVCCPromotionPlan(ctx, opts, plan)
			require.ErrorIs(t, err, ErrMigrationRetired)
			opts.AdoptionAuthority = func(version MVCCVersion, record VersionRetirement) error {
				require.Equal(t, []byte("n"), version.Key)
				require.Equal(t, retirementTestRecord().JobID, record.JobID)
				return nil
			}
			for range 2 {
				result, err := s.ApplyMVCCPromotionPlan(ctx, opts, plan)
				require.NoError(t, err)
				require.True(t, result.Done)
				require.Equal(t, uint64(1), result.TotalPromotedRows)
				require.Equal(t, uint64(3), s.versionRetirement.adoptionEpoch)
				value, found, err := s.lookupLogicalMigrationHead([]byte("n"), row.CommitTS)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, row.Value, value.Value)
				require.Equal(t, uint64(3), value.adoptionEpoch)
			}
		})
	}
}

func TestMVCCExactPromotionUsesSameRowsOnBothFormats(t *testing.T) {
	ctx := t.Context()
	identity := MigrationCaptureIdentity{JobID: 7, SourceGroupID: 2, Generation: 4, Index: 10, Lineage: [32]byte{1}}
	target := OnlineMigrationTarget{Source: OnlineMigrationSession{Identity: identity, Sealed: true}, Ready: true}
	raw, err := json.Marshal(target)
	require.NoError(t, err)
	opts := PromoteVersionsOptions{JobID: identity.JobID, AppliedIndex: 12, StartKey: []byte("stage"), EndKey: []byte("stagf"),
		MaxVersions: 2, MaxBytes: 1024, TargetKey: func(key []byte) ([]byte, bool) { return key[len("stage"):], true }}
	rows := []MVCCVersion{
		{Key: []byte("stagea"), CommitTS: 1 << 56, Tombstone: true},
		{Key: []byte("stagea"), CommitTS: 1, Value: []byte("historic")},
	}
	plan := MVCCPromotionPlan{Source: identity, Next: pebbleMemComparableKeys.encodeExportCursor(rows[1].Key, 1, exportCursorTagEmitted)}
	for _, row := range rows {
		plan.Versions = append(plan.Versions, MVCCPromotionVersion{Key: row.Key, CommitTS: row.CommitTS, TargetKey: []byte("a"), Digest: MVCCPromotionDigest(row)})
	}
	for _, keys := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(fmt.Sprint(keys), func(t *testing.T) {
			s := openTestMemComparableStore(t, keys)
			require.NoError(t, s.PutAt(ctx, rows[0].Key, rows[1].Value, rows[1].CommitTS, 0))
			require.NoError(t, s.PutAt(ctx, []byte("stagea\x00"), []byte("extension"), 7, 0))
			require.NoError(t, s.DeleteAt(ctx, rows[0].Key, rows[0].CommitTS))
			require.NoError(t, s.ApplyRaftEntry(ctx, 11, func(ctx context.Context) error {
				if err := s.StageMVCCActivation(ctx, MVCCActivation{Index: 11, ConfigurationIndex: 1, Term: 3,
					Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}); err != nil {
					return err
				}
				return s.StageRaftControlMetadata(ctx, onlineMigrationKey("target", opts.JobID, 0), raw)
			}))
			require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("another value"), rows[0].CommitTS, 0))
			_, err := s.ApplyMVCCPromotionPlan(ctx, opts, plan)
			require.ErrorIs(t, err, ErrMigrationVersionConflict)
			require.NoError(t, s.DeleteAt(ctx, []byte("a"), rows[0].CommitTS))
			result, err := s.ApplyMVCCPromotionPlan(ctx, opts, plan)
			require.NoError(t, err)
			require.Equal(t, uint64(2), result.PromotedRows)
			require.Equal(t, plan.Next, result.NextCursor)
			_, err = s.GetAt(ctx, []byte("a"), math.MaxUint64)
			require.ErrorIs(t, err, ErrKeyNotFound)
			value, err := s.GetAt(ctx, []byte("a"), 1)
			require.NoError(t, err)
			require.Equal(t, rows[1].Value, value)
			retained, err := s.GetAt(ctx, []byte("stagea\x00"), math.MaxUint64)
			require.NoError(t, err)
			require.Equal(t, []byte("extension"), retained)
			_, err = s.ApplyMVCCPromotionPlan(ctx, opts, plan)
			require.ErrorIs(t, err, ErrStaleMVCCPromotionPlan)
		})
	}
}
