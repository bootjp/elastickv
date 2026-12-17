package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type receiptPreflightReader struct {
	store.V4PreparedReader
	check func(raftbootstrap.Identity) error
}

func (r receiptPreflightReader) CheckV4AttemptReceipts(_ context.Context, id raftbootstrap.Identity) error {
	return r.check(id)
}

func TestV4SplitReceiptResolverFailure(t *testing.T) {
	s := newResplitAcceptanceRuntime(t).server
	before, err := s.catalog.Snapshot(t.Context())
	require.NoError(t, err)
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{store.ErrNotSupported, codes.FailedPrecondition},
		{context.DeadlineExceeded, codes.Unavailable},
	} {
		WithV4Participants(func(uint64) (raftbootstrap.Identity, store.V4PreparedReader, error) {
			return raftbootstrap.Identity{}, nil, tc.err
		})(s)
		resp, err := s.StartSplitMigration(t.Context(), &pb.StartSplitMigrationRequest{
			ExpectedCatalogVersion: before.Version, RouteId: 1, SplitKey: []byte("m"), TargetGroupId: 2,
		})
		require.Nil(t, resp)
		require.Equal(t, tc.code, status.Code(err), "%v", err)
	}
}

func TestV4SplitReceiptPreflight(t *testing.T) {
	ctx := t.Context()
	s := newResplitAcceptanceRuntime(t).server
	before, err := s.catalog.Snapshot(ctx)
	require.NoError(t, err)
	for _, blocked := range []uint64{1, 2} {
		var checked []uint64
		WithV4Participants(func(group uint64) (raftbootstrap.Identity, store.V4PreparedReader, error) {
			id := raftbootstrap.Identity{Group: group, Cluster: raftbootstrap.UUID{1}}
			return id, receiptPreflightReader{check: func(actual raftbootstrap.Identity) error {
				require.Equal(t, id, actual)
				checked = append(checked, group)
				if group == blocked {
					return store.ErrUnmappedAttemptReceipt
				}
				return nil
			}}, nil
		})(s)
		resp, err := s.StartSplitMigration(ctx, &pb.StartSplitMigrationRequest{
			ExpectedCatalogVersion: before.Version, RouteId: 1, SplitKey: []byte("m"), TargetGroupId: 2,
		})
		require.Nil(t, resp)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.ErrorContains(t, err, store.ErrUnmappedAttemptReceipt.Error())
		require.Equal(t, []uint64{1, 2}[:blocked], checked)
		after, err := s.catalog.Snapshot(ctx)
		require.NoError(t, err)
		require.Equal(t, before, after)
		jobs, err := s.catalog.ListSplitJobsAt(ctx, after.ReadTS)
		require.NoError(t, err)
		require.Empty(t, jobs)
	}
}

func TestMigrationV4PrepareCatalog(t *testing.T) {
	ctx := t.Context()
	p := v4OpenFixture(t)
	j, r := p.Job, p.Route
	j.V4Attempt = [32]byte{1}
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	catalog := distribution.NewCatalogStore(db)
	raw, err := distribution.EncodeSplitJob(j)
	require.NoError(t, err)
	require.NoError(t, db.PutAt(ctx, distribution.CatalogSplitJobKey(j.JobID), raw, 1, 0))
	raw, err = distribution.EncodeRouteDescriptor(r)
	require.NoError(t, err)
	require.NoError(t, db.PutAt(ctx, distribution.CatalogRouteKey(r.RouteID), raw, 2, 0))
	versionKey := distribution.CatalogVersionKey()
	require.NoError(t, db.PutAt(ctx, versionKey, distribution.EncodeCatalogVersion(j.FenceCatalogVersion), 3, 0))
	snapshot, err := catalog.SnapshotAt(ctx, 3)
	require.NoError(t, err)
	cut, err := pinnedPrepareCut(ctx, catalog, snapshot, j.JobID)
	require.NoError(t, err)
	require.Nil(t, cut.Decision)
	checkPrepareCatalogPin(t, db, catalog, j.JobID)
	snapshot.Routes = append(snapshot.Routes, distribution.RouteDescriptor{RouteID: 99, Start: r.Start, End: r.End})
	_, err = pinnedPrepareCut(ctx, catalog, snapshot, j.JobID)
	require.ErrorIs(t, err, errV4Authority)
	d := store.V4PrepareDecision{
		JobID: j.JobID, CatalogVersion: j.FenceCatalogVersion, Cut: j.FenceTS,
		Source:     raftbootstrap.Identity{Group: j.SourceGroupID, Cluster: raftbootstrap.UUID{1}},
		Target:     raftbootstrap.Identity{Group: j.TargetGroupID, Cluster: raftbootstrap.UUID{2}},
		ChildStart: r.Start, ChildEnd: r.End, ParentRouteID: r.ParentRouteID, ChildRouteID: r.RouteID,
		Attempt: [32]byte{1}, PairDigest: [32]byte{2}, Manifest: p.Binding.ManifestDigest,
		OwnershipGeneration: "0123456789abcdef", Profile: store.MigrationV4PageLimits{ScanRows: 10, Rows: 8, KeyBytes: 128, Bytes: 1024},
	}
	copy(d.ChildHash[:], p.Binding.RouteHash)
	other := d
	other.Attempt[0]++
	_, err = preparePairOperation(cut, other)
	require.ErrorIs(t, err, distribution.ErrCatalogSplitJobConflict)
	checkRunnerPartialPrepare(t, db, catalog, j)
	op, err := preparePairOperation(cut, d)
	require.NoError(t, err)
	require.True(t, op.IsTxn)
	require.Equal(t, uint64(3), op.StartTS)
	key := distribution.CatalogV4PrepareKey(j.JobID)
	require.ElementsMatch(t, [][]byte{versionKey, distribution.CatalogSplitJobKey(j.JobID), distribution.CatalogRouteKey(r.RouteID), key}, op.ReadKeys)
	require.Len(t, op.Elems, 1)
	require.Equal(t, key, op.Elems[0].Key)
	require.True(t, splitJobControlMutation(&pb.Mutation{Op: pb.Op_PUT, Key: key}))
	require.True(t, splitJobControlMutation(&pb.Mutation{Op: pb.Op_DEL_PREFIX, Key: []byte("!dist|meta|v4-")}))
	_, err = distribution.DecodeCatalogV4Prepare(distribution.CatalogV4PrepareKey(j.JobID+1), op.Elems[0].Value)
	require.ErrorIs(t, err, distribution.ErrCatalogInvalidSplitJobRecord)
	require.NoError(t, db.PutAt(ctx, key, op.Elems[0].Value, 4, 0))
	reopened := distribution.NewCatalogStore(db)
	snapshot, err = reopened.SnapshotAt(ctx, 4)
	require.NoError(t, err)
	saved, err := pinnedPrepareCut(ctx, reopened, snapshot, j.JobID)
	require.NoError(t, err)
	require.Equal(t, &d, saved.Decision)
	retry, err := preparePairOperation(saved, d)
	require.NoError(t, err)
	require.Nil(t, retry)
	d.PairDigest[0]++
	_, err = preparePairOperation(saved, d)
	require.ErrorIs(t, err, distribution.ErrCatalogSplitJobConflict)
	d.ChildEnd = nil
	_, err = preparePairOperation(cut, d)
	require.ErrorIs(t, err, distribution.ErrCatalogSplitJobConflict)
	require.NoError(t, db.PutAt(ctx, key, append(op.Elems[0].Value, ' '), 5, 0))
	_, err = reopened.ReadV4PrepareCutAt(ctx, j.JobID, 5)
	require.ErrorIs(t, err, distribution.ErrCatalogInvalidSplitJobRecord)
	require.NoError(t, db.PutAt(ctx, versionKey, distribution.EncodeCatalogVersion(j.FenceCatalogVersion+1), 6, 0))
	_, err = reopened.ReadV4PrepareCutAt(ctx, j.JobID, 6)
	require.ErrorIs(t, err, distribution.ErrCatalogSplitJobConflict)
}

func checkPrepareCatalogPin(t *testing.T, db store.MVCCStore, catalog *distribution.CatalogStore, job uint64) {
	t.Helper()
	coord := &ownershipCatalogCoordinator{distributionCoordinatorStub: newDistributionCoordinatorStub(db, true)}
	s := &DistributionServer{catalog: catalog, coordinator: coord}
	_, _, err := s.committedV4PrepareCut(t.Context(), job)
	require.ErrorIs(t, err, store.ErrNotSupported)
	s.readTracker = kv.NewActiveTimestampTracker()
	idle := s.readTracker.Oldest()
	cut, release, err := s.committedV4PrepareCut(t.Context(), job)
	require.NoError(t, err)
	require.Equal(t, cut.ReadTS, s.readTracker.Oldest())
	release()
	require.Equal(t, idle, s.readTracker.Oldest())
	_, _, err = s.committedV4PrepareCut(t.Context(), job+1)
	require.Error(t, err)
	require.Equal(t, idle, s.readTracker.Oldest())
	require.Equal(t, 2, coord.reads)
}

type incompleteV4Participant struct{ reads []uint64 }

func (p *incompleteV4Participant) ReadV4PreparedCut(_ context.Context, id raftbootstrap.Identity, _ uint64) (store.V4PreparedCut, error) {
	p.reads = append(p.reads, id.Group)
	if len(p.reads) == 2 {
		return store.V4PreparedCut{}, context.DeadlineExceeded
	}
	return store.V4PreparedCut{}, nil
}

func checkRunnerPartialPrepare(t *testing.T, db store.MVCCStore, catalog *distribution.CatalogStore, job distribution.SplitJob) {
	t.Helper()
	coord := &ownershipCatalogCoordinator{distributionCoordinatorStub: newDistributionCoordinatorStub(db, true)}
	s := &DistributionServer{catalog: catalog, coordinator: coord, readTracker: kv.NewActiveTimestampTracker()}
	probe := new(incompleteV4Participant)
	WithV4Participants(func(group uint64) (raftbootstrap.Identity, store.V4PreparedReader, error) {
		return raftbootstrap.Identity{Cluster: raftbootstrap.UUID{1}, Group: group}, probe, nil
	})(s)
	stale := job
	stale.V4Attempt[0]++
	_, err := s.runSplitJobRunnerJob(t.Context(), stale)
	require.ErrorIs(t, err, distribution.ErrCatalogSplitJobConflict)
	require.Empty(t, probe.reads)
	before := db.LastCommitTS()
	_, err = s.runSplitJobRunnerJob(t.Context(), job)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, []uint64{job.SourceGroupID, job.TargetGroupID}, probe.reads)
	require.Equal(t, before, db.LastCommitTS())
	require.Empty(t, s.splitJobFailures)
	s.splitPromotionClientFactory = func(context.Context, distribution.SplitJob) (SplitPromotionClient, error) {
		panic("unexpected legacy promotion")
	}
	s.splitMigrationClientFactory = func(context.Context, distribution.SplitJob, uint64) (SplitMigrationClient, SplitMigrationClient, error) {
		panic("unexpected legacy migration")
	}
	require.Error(t, s.RunSplitJobRunnerOnce(t.Context()))
	require.False(t, s.splitJobHistoryGCLast.IsZero())
	later := job
	later.JobID++
	jobs := []distribution.SplitJob{job, later}
	next, ok := s.nextSplitRunnerJob(jobs)
	require.True(t, ok)
	require.Equal(t, later.JobID, next.JobID)
	s.lastSplitJob = later.JobID
	next, ok = s.nextSplitRunnerJob(jobs)
	require.True(t, ok)
	require.Equal(t, job.JobID, next.JobID)
}
