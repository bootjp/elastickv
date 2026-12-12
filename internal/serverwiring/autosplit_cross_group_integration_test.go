package serverwiring

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/distribution/autosplit"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type splitJobCatalogCoordinator struct {
	readyCatalogLeader
	dispatches int
}

func (c *splitJobCatalogCoordinator) Dispatch(context.Context, *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.dispatches++
	return nil, kv.ErrInvalidRequest
}

func TestDistributionSplitterCrossGroupRejectsUnsupportedMigration(t *testing.T) {
	ctx := t.Context()
	root := store.NewMVCCStore()
	catalog := distribution.NewCatalogStore(root)
	_, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{{
		RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive,
	}})
	require.NoError(t, err)

	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	coordinator := &splitJobCatalogCoordinator{}
	server := adapter.NewDistributionServer(distribution.NewEngine(), catalog,
		adapter.WithDistributionCoordinator(coordinator),
		adapter.WithDistributionKnownRaftGroups(1, 2),
		adapter.WithSplitMigrationCapabilityGate(func(context.Context) error { return nil }),
		adapter.WithSplitMigrationClientFactory(func(context.Context, distribution.SplitJob, uint64) (adapter.SplitMigrationClient, adapter.SplitMigrationClient, error) {
			t.Fatal("rejected autosplit contacted a migration participant")
			return nil, nil, nil
		}),
		adapter.WithSplitPromotionClientFactory(func(context.Context, distribution.SplitJob) (adapter.SplitPromotionClient, error) {
			t.Fatal("rejected autosplit contacted the promotion target")
			return nil, nil
		}),
	)
	result, err := (DistributionSplitter{Server: server}).SplitRange(ctx, autosplit.SplitRequest{
		ExpectedCatalogVersion: snapshot.Version,
		RouteID:                1,
		SplitKey:               []byte("g"),
		TargetGroupID:          2,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, store.ErrLegacyAliasMigration.Error())
	require.Zero(t, result)
	require.NoError(t, server.RunSplitJobRunnerOnce(ctx))
	require.Zero(t, coordinator.dispatches)
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, snapshot, after)
	jobs, err := catalog.ListSplitJobs(ctx)
	require.NoError(t, err)
	require.Empty(t, jobs)
	next, err := catalog.NextSplitJobID(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(1), next)
}
