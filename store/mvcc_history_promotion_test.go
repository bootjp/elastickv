package store

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCExactPromotionResumesAtPrefixExtension(t *testing.T) {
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
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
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
	last := MVCCVersion{Key: []byte("stagea\x00"), CommitTS: 7, Value: retained}
	targetKey := []byte("a\x00")
	_, err = s.GetAt(ctx, targetKey, math.MaxUint64)
	require.ErrorIs(t, err, ErrKeyNotFound)
	completed, err := s.ApplyMVCCPromotionPlan(ctx, opts, MVCCPromotionPlan{
		Source: identity, Before: plan.Next, Done: true,
		Versions: []MVCCPromotionVersion{{
			Key: last.Key, TargetKey: targetKey,
			CommitTS: last.CommitTS, Digest: MVCCPromotionDigest(last),
		}},
	})
	require.NoError(t, err)
	require.True(t, completed.Done)
	require.Empty(t, completed.NextCursor)
	require.Equal(t, uint64(1), completed.PromotedRows)
	_, err = s.GetAt(ctx, targetKey, last.CommitTS-1)
	require.ErrorIs(t, err, ErrKeyNotFound)
	extension, err := s.GetAt(ctx, targetKey, last.CommitTS)
	require.NoError(t, err)
	require.Equal(t, last.Value, extension)
	_, err = s.ApplyMVCCPromotionPlan(ctx, opts, plan)
	require.ErrorIs(t, err, ErrStaleMVCCPromotionPlan, "completion must reject an outstanding nonempty plan even at a matching cursor")
}
