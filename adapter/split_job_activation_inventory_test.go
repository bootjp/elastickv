package adapter

import (
	"bytes"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestSplitJobTerminalRequiresObservedJob(t *testing.T) {
	for _, tc := range []struct {
		phase, terminal distribution.SplitJobPhase
	}{
		{distribution.SplitJobPhaseCleanup, distribution.SplitJobPhaseDone},
		{distribution.SplitJobPhaseAbandoning, distribution.SplitJobPhaseAbandoned},
	} {
		ctx, server, catalog, job, _ := transferPreflightFixture(t)
		observed := distribution.CloneSplitJob(job)
		observed.Phase = tc.phase
		if tc.phase == distribution.SplitJobPhaseAbandoning {
			observed.AbandonFromPhase = job.Phase
		}
		observed.TargetClearedDescriptorAckCursor = splitCleanupDoneCursor
		require.NoError(t, catalog.SaveSplitJob(ctx, job, observed))
		current := distribution.CloneSplitJob(observed)
		current.TargetClearedDescriptorAckCursor = nil
		require.NoError(t, catalog.SaveSplitJob(ctx, observed, current))
		require.NoError(t, server.finishSplitJobHistory(ctx, observed, tc.terminal))
		require.True(t, distribution.SplitJobsEquivalent(current, loadTransferJob(t, ctx, catalog, job.JobID)))
	}
}

// Exercise the legacy coordinator path, including history retention. The ID
// allocator survives, but a later inventory cannot resolve that ID to either
// group, the planned bracket, or its terminal outcome from catalog jobs.
func TestSplitJobInventoryAfterLegacyHistoryGC(t *testing.T) {
	ctx := t.Context()
	root := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	catalog := distribution.NewCatalogStore(root, distribution.WithCatalogRouteDescriptorV2Writes(true))
	snapshot, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{{
		RouteID: 1, GroupID: 1, Start: []byte("a"), End: []byte("z"), State: distribution.RouteStateActive,
	}})
	require.NoError(t, err)
	job, err := distribution.InitializeSplitJobPlan(distribution.SplitJob{
		JobID: 1, SourceRouteID: 1, SplitKey: []byte("m"), TargetGroupID: 2,
	}, snapshot.Routes[0], 1)
	require.NoError(t, err)
	server := NewDistributionServer(distribution.NewEngine(), catalog,
		WithDistributionCoordinator(newDistributionCoordinatorStub(root, true)))
	require.NoError(t, server.createSplitJobViaCoordinator(ctx, root.LastCommitTS(), job))
	_, err = server.AbandonSplitJob(ctx, &pb.AbandonSplitJobRequest{JobId: job.JobID})
	require.NoError(t, err)
	// Model a catalog written by an older binary. Its terminal record is an
	// input to recovery, not a receipt from either participant.
	abandoning := loadTransferJob(t, ctx, catalog, job.JobID)
	terminal := distribution.CloneSplitJob(abandoning)
	terminal.Phase = distribution.SplitJobPhaseAbandoned
	terminal.AbandonFromPhase = distribution.SplitJobPhaseNone
	terminal.TerminalAtMs = time.Now().UnixMilli()
	require.NoError(t, catalog.MoveSplitJobToHistory(ctx, abandoning, terminal))
	terminal = loadTransferJob(t, ctx, catalog, job.JobID)
	var emptyAlias bool
	for _, b := range terminal.BracketProgress {
		if b.Family == distribution.MigrationFamilyLegacyListMetaDelta {
			emptyAlias = !b.Done && b.AcceptedRows == 0 && b.LastAckedBatchSeq == 0
		}
	}
	require.True(t, emptyAlias)
	require.NoError(t, server.gcSplitJobHistory(ctx, []distribution.SplitJob{terminal},
		time.UnixMilli(terminal.TerminalAtMs).Add(splitJobHistoryTTL+time.Minute)))
	image, err := root.Snapshot()
	require.NoError(t, err)
	var raw bytes.Buffer
	_, err = image.WriteTo(&raw)
	require.NoError(t, err)
	require.NoError(t, image.Close())

	dir := t.TempDir()
	restored, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, restored.Restore(&raw))
	require.NoError(t, restored.Close())
	reopened, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	after := distribution.NewCatalogStore(reopened)
	jobs, err := after.ListSplitJobsAt(ctx, reopened.LastCommitTS())
	require.NoError(t, err)
	require.Empty(t, jobs)
	next, err := after.NextSplitJobID(ctx)
	require.NoError(t, err)
	require.Equal(t, job.JobID+1, next)
}
