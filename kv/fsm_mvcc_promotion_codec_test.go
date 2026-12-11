package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

type captureMVCCPromotionStore struct {
	store.MVCCStore
	plan store.MVCCPromotionPlan
}

func (s *captureMVCCPromotionStore) ApplyMVCCPromotionPlan(_ context.Context, _ store.PromoteVersionsOptions, plan store.MVCCPromotionPlan) (store.PromoteVersionsResult, error) {
	s.plan = plan
	return store.PromoteVersionsResult{}, nil
}

func TestMVCCPromotionPlanCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		source := store.MigrationCaptureIdentity{JobID: rapid.Uint64Range(1, 100).Draw(t, "job"),
			SourceGroupID: 2, Generation: 4, Index: 10, Lineage: [32]byte{1}}
		hold := store.MVCCHistoryHold{Source: source, ConfigurationIndex: 11, PrepareIndex: 12,
			Floor: rapid.Uint64Range(1, 100).Draw(t, "floor")}
		hold.Source.SourceGroupID = 3
		key := rapid.SliceOfN(rapid.Byte(), 1, 32).Draw(t, "target key")
		row := store.MVCCVersion{Key: distribution.MigrationStagedDataKey(source.JobID, key),
			CommitTS: rapid.Uint64Range(1, ^uint64(0)).Draw(t, "commit timestamp"), Value: []byte("historic")}
		plan := store.MVCCPromotionPlan{Source: source, Hold: &hold, Done: true,
			Versions: []store.MVCCPromotionVersion{{Key: row.Key, TargetKey: key, CommitTS: row.CommitTS, Digest: store.MVCCPromotionDigest(row)}}}

		raw, err := MarshalMVCCPromotionPlan(plan)
		require.NoError(t, err)
		group, matched, err := MigrationHistoryPayloadScope(raw)
		require.NoError(t, err)
		require.True(t, matched)
		require.Equal(t, hold.Source.SourceGroupID, group)

		backing := &captureMVCCPromotionStore{MVCCStore: store.NewMVCCStore()}
		fsm := &kvFSM{store: backing, shardGroupID: group,
			mvccActivationAuthorizer:   func(context.Context, MVCCActivationCommand) error { return nil },
			pendingNativeConfiguration: &raftengine.NativeConfiguration{Index: hold.ConfigurationIndex, Voters: []uint64{1}}}
		require.IsType(t, store.PromoteVersionsResult{}, fsm.Apply(raw))
		require.Equal(t, plan, backing.plan)

		resp := fsm.Apply(raw[:len(raw)-1])
		decodeErr, ok := resp.(error)
		require.True(t, ok, "got %T: %v", resp, resp)
		require.ErrorIs(t, decodeErr, store.ErrStaleMVCCPromotionPlan)
		requireInvalidMVCCPromotionScope(t, append(bytes.Clone(raw), ' '))
		mismatchedHold := hold
		mismatchedHold.Source.JobID++
		plan.Hold = &mismatchedHold
		mismatched, err := MarshalMVCCPromotionPlan(plan)
		require.NoError(t, err)
		requireInvalidMVCCPromotionScope(t, mismatched)
	})
}

func requireInvalidMVCCPromotionScope(t *rapid.T, raw []byte) {
	t.Helper()
	_, matched, err := MigrationHistoryPayloadScope(raw)
	require.True(t, matched)
	require.ErrorIs(t, err, ErrInvalidRequest)
}
