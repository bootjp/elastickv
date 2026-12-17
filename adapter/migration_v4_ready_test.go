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

func readyCatalogFixture(t *testing.T) (*DistributionServer, *ownershipCatalogCoordinator, store.V4PrepareDecision, distribution.SplitJob) {
	t.Helper()
	p := v4OpenFixture(t)
	p.Job.V4Attempt = [32]byte{1}
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	job, err := distribution.EncodeSplitJob(p.Job)
	require.NoError(t, err)
	route, err := distribution.EncodeRouteDescriptor(p.Route)
	require.NoError(t, err)
	c := distribution.V4PrepareCut{Job: p.Job, Route: p.Route}
	d := store.V4PrepareDecision{
		JobID: p.Job.JobID, Attempt: p.Job.V4Attempt, PairDigest: [32]byte{2},
		CatalogVersion: p.Binding.CatalogVersion, Cut: p.Binding.Cut,
		Source:        raftbootstrap.Identity{Group: p.Job.SourceGroupID, Cluster: raftbootstrap.UUID{1}},
		Target:        raftbootstrap.Identity{Group: p.Job.TargetGroupID, Cluster: raftbootstrap.UUID{2}},
		ParentRouteID: p.Route.ParentRouteID, ChildRouteID: p.Route.RouteID,
		ChildStart: p.Route.Start, ChildEnd: p.Route.End, Manifest: p.Binding.ManifestDigest,
		OwnershipGeneration: p.Owner.Generation, Profile: store.MigrationV4PageLimits{ScanRows: 10, Rows: 8, KeyBytes: 128, Bytes: 1024},
	}
	copy(d.ChildHash[:], p.Binding.RouteHash)
	pair, err := c.EncodeDecision(d)
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, db.PutAt(ctx, distribution.CatalogSplitJobKey(d.JobID), job, 1, 0))
	require.NoError(t, db.PutAt(ctx, distribution.CatalogRouteKey(d.ChildRouteID), route, 2, 0))
	require.NoError(t, db.PutAt(ctx, distribution.CatalogVersionKey(), distribution.EncodeCatalogVersion(d.CatalogVersion), 3, 0))
	require.NoError(t, db.PutAt(ctx, distribution.CatalogV4PrepareKey(d.JobID), pair, 4, 0))
	coord := &ownershipCatalogCoordinator{distributionCoordinatorStub: newDistributionCoordinatorStub(db, true)}
	return &DistributionServer{catalog: distribution.NewCatalogStore(db), coordinator: coord, readTracker: kv.NewActiveTimestampTracker()}, coord, d, p.Job
}

func TestRecordV4ReadyRetries(t *testing.T) {
	s, coord, d, job := readyCatalogFixture(t)
	ctx := t.Context()
	digest := [32]byte{3}
	conflict := distribution.ErrCatalogSplitJobConflict
	require.ErrorIs(t, s.recordV4Ready(ctx, job, d, [32]byte{}), conflict)
	changed := job
	changed.BracketProgress = nil
	require.NotEmpty(t, job.BracketProgress)
	require.ErrorIs(t, s.recordV4Ready(ctx, changed, d, digest), conflict)
	stale := d
	stale.PairDigest[1]++
	require.ErrorIs(t, s.recordV4Ready(ctx, job, stale, digest), conflict)
	require.Zero(t, coord.dispatchCalls)
	const start uint64 = 20
	coord.timestampNext = start
	require.NoError(t, s.recordV4Ready(ctx, job, d, digest))
	key := distribution.CatalogV4ReadyKey(d.JobID)
	pairKey := distribution.CatalogV4PrepareKey(d.JobID)
	require.Equal(t, start, coord.lastStartTS)
	require.ElementsMatch(t, [][]byte{distribution.CatalogVersionKey(), distribution.CatalogRouteKey(d.ChildRouteID),
		distribution.CatalogSplitJobKey(d.JobID), pairKey, key}, coord.lastReadKeys)
	ts := coord.store.LastCommitTS()
	pair, err := coord.store.GetAt(ctx, pairKey, ts)
	require.NoError(t, err)
	hash := sha256.Sum256(pair)
	expected := append([]byte{1}, hash[:]...)
	value, err := coord.store.GetAt(ctx, key, ts)
	require.NoError(t, err)
	require.Equal(t, append(expected, digest[:]...), value)
	require.NoError(t, s.recordV4Ready(ctx, job, d, digest))
	require.ErrorIs(t, s.recordV4Ready(ctx, job, d, [32]byte{4}), conflict)
	require.ErrorIs(t, s.recordV4Ready(ctx, job, stale, digest), conflict)
	require.NoError(t, coord.store.PutAt(ctx, distribution.CatalogVersionKey(), distribution.EncodeCatalogVersion(d.CatalogVersion+1), ts+1, 0))
	require.ErrorIs(t, s.recordV4Ready(ctx, job, d, digest), conflict)
	require.Equal(t, 1, coord.dispatchCalls)
}

func TestRecordV4ReadyConcurrentWitness(t *testing.T) {
	s, coord, d, job := readyCatalogFixture(t)
	key := distribution.CatalogV4ReadyKey(d.JobID)
	other := []byte("conflicting witness")
	coord.timestampNext = 20
	coord.nextTS = 30
	coord.beforeApply = func(ctx context.Context, db store.MVCCStore) error {
		return db.PutAt(ctx, key, other, coord.lastCommitTS-1, 0)
	}
	ctx := t.Context()
	require.ErrorIs(t, s.recordV4Ready(ctx, job, d, [32]byte{3}), store.ErrWriteConflict)
	require.ErrorIs(t, s.recordV4Ready(ctx, job, d, [32]byte{3}), distribution.ErrCatalogSplitJobConflict)
	value, err := coord.store.GetAt(ctx, key, coord.store.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, other, value)
}
