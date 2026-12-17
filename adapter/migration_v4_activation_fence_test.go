package adapter

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestAcquireV4ActivationFence(t *testing.T) {
	ctx := t.Context()
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	catalog := distribution.NewCatalogStore(db)
	_, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1}})
	require.NoError(t, err)
	before := db.LastCommitTS()
	coordinator := newDistributionCoordinatorStub(db, true)
	lineages := map[uint64]raftbootstrap.UUID{1: {1}, 2: {2}}
	newServer := func() *DistributionServer {
		return NewDistributionServer(distribution.NewEngine(), catalog, WithDistributionCoordinator(coordinator),
			WithDistributionKnownRaftGroups(2, 1), activationFenceTestParticipants(lineages),
			WithDistributionActiveTimestampTracker(kv.NewActiveTimestampTracker()))
	}
	server := newServer()
	digest, err := server.AcquireV4ActivationFence(ctx)
	require.NoError(t, err)
	raw, err := db.GetAt(ctx, distribution.CatalogV4ActivationFenceKey(), db.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(raw), digest)
	server = newServer()
	retry, err := server.AcquireV4ActivationFence(ctx)
	require.NoError(t, err)
	require.Equal(t, digest, retry)
	require.Equal(t, 1, coordinator.dispatchCalls)
	lineages[2] = raftbootstrap.UUID{3}
	retry, err = server.AcquireV4ActivationFence(ctx)
	require.Error(t, err)
	require.Zero(t, retry)
	job := sampleDistributionSplitJob(1)
	require.Error(t, server.createSplitJobViaCoordinator(ctx, before, job))
	require.Error(t, server.createSplitJobViaCoordinator(ctx, db.LastCommitTS(), job))
	jobs, err := catalog.ListSplitJobs(ctx)
	require.NoError(t, err)
	require.Empty(t, jobs)
}

func TestV4ActivationFenceLosesConcurrentReservation(t *testing.T) {
	ctx := t.Context()
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	catalog := distribution.NewCatalogStore(db)
	_, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1}})
	require.NoError(t, err)
	coordinator := newDistributionCoordinatorStub(db, true)
	server := NewDistributionServer(distribution.NewEngine(), catalog, WithDistributionCoordinator(coordinator),
		WithDistributionKnownRaftGroups(1), activationFenceTestParticipants(map[uint64]raftbootstrap.UUID{1: {1}}),
		WithDistributionActiveTimestampTracker(kv.NewActiveTimestampTracker()))
	coordinator.beforeApply = func(ctx context.Context, _ store.MVCCStore) error {
		coordinator.beforeApply = nil
		return server.createSplitJobViaCoordinator(ctx, db.LastCommitTS(), sampleDistributionSplitJob(1))
	}
	digest, err := server.AcquireV4ActivationFence(ctx)
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.Zero(t, digest)
	_, found, err := catalog.SplitJob(ctx, 1)
	require.NoError(t, err)
	require.True(t, found)
	_, err = db.GetAt(ctx, distribution.CatalogV4ActivationFenceKey(), db.LastCommitTS())
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func activationFenceTestParticipants(lineages map[uint64]raftbootstrap.UUID) DistributionServerOption {
	return WithV4Participants(func(group uint64) (raftbootstrap.Identity, store.V4PreparedReader, error) {
		return raftbootstrap.Identity{Group: group, Cluster: lineages[group]}, &incompleteV4Participant{}, nil
	})
}
