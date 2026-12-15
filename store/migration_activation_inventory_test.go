package store_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedDrainWithCatalogOnlyReservation(t *testing.T) {
	ctx := t.Context()
	openTarget := func() store.MVCCStore {
		st, err := store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		return st
	}
	target := openTarget()
	applier, ok := target.(store.RaftEntryApplier)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 10, func(ctx context.Context) error {
		_, err := store.StageRaftEntryProgress(ctx, 10)
		return err
	}))
	snap, err := target.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	// A later reservation in the default group does not advance the target's
	// applied index. The empty alias bracket has no target ACK or staging row.
	catalogStore := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, catalogStore.Close()) })
	catalog := distribution.NewCatalogStore(catalogStore)
	route := distribution.RouteDescriptor{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive, Start: []byte("a"), End: []byte("z")}
	job, err := distribution.InitializeSplitJobPlan(distribution.SplitJob{
		JobID: 1, SourceRouteID: route.RouteID, TargetGroupID: 7, SplitKey: []byte("m"),
	}, route, 1)
	require.NoError(t, err)
	require.NoError(t, catalog.CreateSplitJob(ctx, job))
	reserved, found, err := catalog.SplitJob(ctx, job.JobID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, distribution.SplitJobPhasePlanned, reserved.Phase)
	require.True(t, slices.ContainsFunc(reserved.BracketProgress, func(b distribution.SplitJobBracketProgress) bool {
		return b.Family == distribution.MigrationFamilyLegacyListMetaDelta && !b.Done && b.AcceptedRows == 0 && b.LastAckedBatchSeq == 0
	}))

	restored := openTarget()
	require.NoError(t, restored.Restore(bytes.NewReader(image.Bytes())))
	for _, st := range []store.MVCCStore{target, restored} {
		targetState, ok := st.(interface {
			store.RaftEntryApplier
			LastAppliedIndex() (uint64, bool, error)
			CheckRouteScopedMigrationJobs(context.Context, uint64, [32]byte) error
		})
		require.True(t, ok)
		err := targetState.ApplyRaftEntry(ctx, 11, func(ctx context.Context) error {
			return targetState.CheckRouteScopedMigrationJobs(ctx, 11, [32]byte{2})
		})
		require.ErrorIs(t, err, store.ErrMigrationDrainEvidenceUnavailable)
		index, found, err := targetState.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, found)
		require.EqualValues(t, 10, index)
	}
}
