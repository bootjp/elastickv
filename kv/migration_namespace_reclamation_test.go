package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestNamespaceConfigurationReloadAcrossReclaimedRange(t *testing.T) {
	ctx := t.Context()
	opened, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer opened.Close()
	st, ok := opened.(interface {
		store.MVCCStore
		store.RaftEntryApplier
		store.MVCCActivationStore
		store.MVCCHistoryRetainer
		store.MVCCHistoryReclaimer
		store.MigrationTargetReadinessRaftWriter
	})
	require.True(t, ok)
	encoded, err := store.EncodeMigrationNamespaceConfiguration(store.MigrationNamespaceConfiguration{Index: 1})
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, migrationConfigurationIndexKey, encoded, 1, 0))
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("old"), 1, 0))
	require.NoError(t, st.DeleteAt(ctx, []byte("b"), 10))
	activation := store.MVCCActivation{Group: 2, Index: 8, ConfigurationIndex: 1,
		Term: 2, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	require.NoError(t, st.ApplyRaftEntry(ctx, 8, func(ctx context.Context) error {
		return st.StageMVCCActivation(ctx, activation)
	}))
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{JobID: 4, SourceGroupID: 2,
		Generation: 1, Index: 8, Lineage: [32]byte{3}}, ConfigurationIndex: 1, PrepareIndex: 9,
		Start: []byte(""), End: []byte("m")}
	_, err = st.ApplyMVCCHistoryHold(ctx, 9, hold, store.MVCCHistoryPrepare)
	require.NoError(t, err)
	hold.Floor = 10
	_, err = st.ApplyMVCCHistoryHold(ctx, 10, hold, store.MVCCHistoryConfirm)
	require.NoError(t, err)
	require.NoError(t, st.ApplyTargetStagedReadinessAt(ctx, store.TargetStagedReadinessState{
		JobID: 4, MigrationJobID: 4, Armed: true, SourceReadFence: true, SourceWriteFence: true,
		MinWriteTSExclusive: 10, RetentionPinTS: 10, RouteStart: hold.Start, RouteEnd: hold.End,
	}, 11))
	reclaim := store.MVCCHistoryReclamation{Hold: hold, Key: []byte("b"), DeleteIndex: 12, AnchorTS: 10,
		AnchorDigest: store.MVCCPromotionDigest(store.MVCCVersion{Key: []byte("b"), CommitTS: 10, Tombstone: true})}
	require.NoError(t, st.BeginMVCCHistoryReclamation(ctx, reclaim))
	require.NoError(t, st.ReleaseMVCCHistoryReclamation(ctx, 13, reclaim))
	_, err = st.GetAt(ctx, migrationConfigurationIndexKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
	_, err = st.GetAt(store.WithInternalControlRead(ctx, []byte("other")), migrationConfigurationIndexKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
	state, err := readNamespaceConfiguration(ctx, st)
	require.NoError(t, err)
	require.Equal(t, uint64(1), state.Index)

	sourceFSM, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	snapshot, err := sourceFSM.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	restored, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer restored.Close()
	verify := func(_ context.Context, got store.MVCCActivation, index uint64) ([32]byte, error) {
		require.Equal(t, activation, got)
		require.Equal(t, uint64(13), index)
		return [32]byte{3}, nil
	}
	targetFSM, ok := NewKvFSMWithHLC(restored, NewHLC(), WithAuthenticatedMVCCStartup(verify)).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, targetFSM.RestoreWithRaftSnapshotCommitAtAndNamespaceFloor(
		bytes.NewReader(body.Bytes()), 13, []uint64{1}, 1, func() error { return nil }))
	recovered, err := targetFSM.CompleteRaftStartupRecovery(ctx, 13)
	require.NoError(t, err)
	require.True(t, recovered)
	_, err = restored.GetAt(ctx, migrationConfigurationIndexKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrMVCCHistoryRangeFence)
}

func TestNamespaceFloorRequiresCandidateValidationBeforeRestore(t *testing.T) {
	t.Parallel()
	fsm := &kvFSM{store: store.NewMVCCStore()}
	fsm.ttlInlineFenceReady.Store(true)
	input := bytes.NewReader([]byte("unread snapshot"))
	commit := func() error { t.Fatal("unsupported restore must not publish"); return nil }
	for _, tc := range []struct {
		minimum uint64
		want    error
	}{
		{0, ErrMigrationNamespaceProtocol}, {11, ErrMigrationNamespaceProtocol}, {1, store.ErrNotSupported},
	} {
		err := fsm.RestoreWithRaftSnapshotCommitAtAndNamespaceFloor(input, 10, nil, tc.minimum, commit)
		require.ErrorIs(t, err, tc.want)
		require.Equal(t, input.Size(), int64(input.Len()))
		require.True(t, fsm.ttlInlineFenceReady.Load())
	}
}
