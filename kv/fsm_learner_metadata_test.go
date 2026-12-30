package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestLearnerMetadataCapabilities(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	f := &kvFSM{store: struct{ store.MVCCStore }{st}}
	pending, err := f.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Nil(t, pending)
	peers, err := f.MVCCPeerParticipations(ctx)
	require.NoError(t, err)
	require.Nil(t, peers)
	_, found, err := f.MVCCLearnerPromotionReceipt(ctx, 1)
	require.ErrorIs(t, err, store.ErrNotSupported)
	require.False(t, found)
	_, found, err = f.ReadProtectedLearnerAdd(ctx, 1)
	require.ErrorIs(t, err, store.ErrNotSupported)
	require.False(t, found)

	f.store = st
	_, found, err = f.MVCCLearnerPromotionReceipt(ctx, 1)
	require.NoError(t, err)
	require.False(t, found)
	metadata, ok := f.raftControlMetadata()
	require.True(t, ok)
	f.store = struct {
		store.MVCCStore
		store.RaftControlMetadataStore
	}{st, metadata}
	_, found, err = f.MVCCLearnerPromotionReceipt(ctx, 1)
	require.NoError(t, err)
	require.False(t, found)
	err = f.persistProtectedLearnerAdd(ctx, raftengine.ProtectedLearnerAdd{}, raftbootstrap.PolicyRecord{})
	require.ErrorIs(t, err, store.ErrNotSupported)
}
