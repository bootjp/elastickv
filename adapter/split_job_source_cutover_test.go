package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestBindSplitSourceCleanupCarriesCommittedCutover(t *testing.T) {
	ctx := t.Context()
	catalogStore := store.NewMVCCStore()
	catalog := distribution.NewCatalogStore(catalogStore, distribution.WithCatalogRouteDescriptorV2Writes(true))
	routes := promotionCompleteDistributionRoutes()
	routes[1].StagedVisibilityActive, routes[1].MigrationJobID = false, 0
	snapshot, err := catalog.Save(ctx, 0, routes)
	require.NoError(t, err)
	job := promotionCompleteDistributionJob()
	job.TargetPromotionDone = true
	require.NoError(t, catalog.CreateSplitJob(ctx, job))
	source, _ := newOwnershipRuntimeClient(t, store.NewMVCCStore(), job.SourceGroupID)
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(snapshot))
	source.internal.routeEngine = engine
	_, err = source.ApplyTargetStagedReadiness(ctx, &pb.TargetStagedReadinessRequest{
		JobId: job.JobID, MigrationJobId: job.JobID, RouteStart: job.SplitKey, Armed: true,
		SourceWriteFence: true, SourceReadFence: true, ExpectedCutoverVersion: snapshot.Version,
		MinWriteTsExclusive: job.FenceTS, RetentionPinTs: 1,
	})
	require.NoError(t, err)
	server := NewDistributionServer(distribution.NewEngine(), catalog,
		WithDistributionCoordinator(&ownershipCatalogCoordinator{distributionCoordinatorStub: newDistributionCoordinatorStub(catalogStore, true)}),
		WithSplitMigrationClientFactory(func(context.Context, distribution.SplitJob, uint64) (SplitMigrationClient, SplitMigrationClient, error) {
			return source, &splitMigrationClientStub{}, nil
		}),
		WithSplitMigrationVoterFactory(func(context.Context, uint64) ([]SplitMigrationVoter, error) {
			return []SplitMigrationVoter{{ID: "source", Address: "source:1", Client: source}}, nil
		}))
	brackets, err := distribution.PlanCleanupBrackets(job.SplitKey, nil)
	require.NoError(t, err)
	req := splitMigrationCleanupRequest(job, nil, brackets[0], nil, job.FenceTS)

	_, err = server.bindSplitSourceCutover(ctx, job, source, job.SourceGroupID, 8, req)
	require.ErrorIs(t, err, errSplitMigrationVoterBarrierIncomplete)
	wrongRange := proto.CloneOf(req)
	wrongRange.RouteEnd = []byte("z")
	require.ErrorIs(t, server.bindSplitSourceCleanup(ctx, job, source, nil, wrongRange), distribution.ErrMigrationSourceRouteChanged)
	wrongFence := proto.CloneOf(req)
	wrongFence.MaxCommitTs++
	require.ErrorIs(t, server.bindSplitSourceCleanup(ctx, job, source, nil, wrongFence), distribution.ErrMigrationSourceRouteChanged)
	require.Empty(t, source.cleanups, "a mismatched request cannot clear the source")

	require.NoError(t, server.bindSplitSourceCleanup(ctx, job, source, nil, req))
	require.Len(t, source.cleanups, 1)
	require.Equal(t, pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_CLEAR, source.cleanups[0].GetMode())
	require.Equal(t, job.SourceGroupID, req.GetExpectedSourceGroupId())
	require.Equal(t, source.cleanups[0].GetExpectedConfigurationIndex(), req.GetExpectedConfigurationIndex())
	proof, err := probeSplitSourceOwnershipState(ctx, source, job.JobID, req.GetExpectedConfigurationIndex())
	require.NoError(t, err)
	require.True(t, proof.GetOwnershipCleared())
	require.True(t, proto.Equal(proof.GetOwnership(), req.GetOwnership()))

	retry := splitMigrationCleanupRequest(job, nil, brackets[0], nil, job.FenceTS)
	require.NoError(t, server.bindSplitSourceCleanup(ctx, job, source, nil, retry))
	require.Len(t, source.cleanups, 2)
	require.Equal(t, pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_REFRESH, source.cleanups[1].GetMode())
	require.True(t, proto.Equal(req, retry))
}
