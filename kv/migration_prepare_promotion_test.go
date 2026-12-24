package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type preparePromotionInterleavingStore struct {
	store.MVCCStore
	beforeStagedScan func()
}

func (s *preparePromotionInterleavingStore) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	if s.beforeStagedScan != nil && bytes.Equal(start, distribution.MigrationStagedDataScanPrefix()) {
		callback := s.beforeStagedScan
		s.beforeStagedScan = nil
		callback()
	}
	return s.MVCCStore.ScanAt(ctx, start, end, limit, ts)
}

func TestPrepareDrainSeesLockPromotedDuringInspection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fsm, st := newCommitTSFenceFSM(t)
	key := txnLockKey([]byte("secondary"))
	staged := distribution.MigrationStagedDataKey(7, key)
	require.NoError(t, st.PutAt(ctx, staged, encodeTxnLock(txnLock{PrimaryKey: []byte("primary"), StartTS: 200}), 200, 0))
	require.Nil(t, fsm.Apply(EncodePrepareEvidenceFence(0)))
	cmd, err := MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: 7})
	require.NoError(t, err)
	wrapped := &preparePromotionInterleavingStore{MVCCStore: st, beforeStagedScan: func() {
		require.IsType(t, store.PromoteVersionsResult{}, fsm.Apply(cmd))
	}}
	enabled, unproven, _, err := InspectPrepareEvidence(ctx, wrapped, 0)
	require.NoError(t, err)
	require.True(t, enabled)
	_, err = st.GetAt(ctx, key, ^uint64(0))
	require.NoError(t, err, "promotion moved the lock to the ordinary namespace")
	require.True(t, unproven, "the promoted lock must still block the drain")
}
