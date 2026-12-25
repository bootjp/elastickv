package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestProtectedV4ProductionStartAndRecoveryOnLocalParticipants(t *testing.T) {
	for _, outcome := range []string{"commit", "abort", "capacity"} {
		t.Run(outcome, func(t *testing.T) {
			testProtectedV4ProductionStart(t, outcome)
		})
	}
}

func testProtectedV4ProductionStart(t *testing.T, outcome string) {
	t.Helper()
	artifacts := t.TempDir()
	openSource, _ := stageTestV4HistoryParticipant(t, artifacts, 1, 2)
	openTarget, reopenTarget := stageTestV4HistoryParticipant(t, artifacts, 2, 1)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	source, target := openSource(), openTarget()
	source.domain.ConfigureProtectedMigrationCatalog(source.runtime.Spec.ID)
	writeV4SourceHistory(t, source)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if outcome == "capacity" {
		_, err := source.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{
			Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte("v4-oversized"), Value: bytes.Repeat([]byte("v"), 128<<10)}},
		})
		require.NoError(t, err)
	}
	catalog := distribution.NewCatalogStore(source.runtime.Store, distribution.WithCatalogRouteDescriptorV2Writes(true))
	routes := distribution.NewEngine()
	const token = "test-v4-operator-token"
	newRunner := func(target *enablementProtectedNode) *adapter.DistributionServer {
		groups := []*clusterbootstrap.GroupRuntime{source.runtime, target.runtime}
		return adapter.NewDistributionServer(routes, catalog,
			adapter.WithFixedCatalogStore(source.runtime.Store),
			adapter.WithDistributionCoordinator(source.coordinate),
			protectedV4SplitOption(source.runtime, catalog, groups, token, nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}.SplitMigrationPeerAuthReadinessGate, routes, source.coordinate),
		)
	}
	runner := newRunner(target)
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.NoError(t, routes.ApplySnapshot(snapshot))
	ready := nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}.SplitMigrationLocalReadinessGate
	client, auth := nativeV4AbandonClient(t, ctx, source.runtime, runner, ready)
	require.Equal(t, token, auth)
	start := &pb.StartSplitMigrationRequest{RouteId: snapshot.Routes[0].RouteID, ExpectedCatalogVersion: snapshot.Version,
		TargetGroupId: target.runtime.Spec.ID, SplitKey: []byte("m")}
	_, err = client.StartSplitMigration(ctx, start)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	operator := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+auth)
	job, err := client.StartSplitMigration(operator, start)
	require.NoError(t, err)
	require.Positive(t, job.GetJobId())
	require.Equal(t, snapshot.Version+1, job.GetCatalogVersion())
	state, err := client.GetSplitJob(operator, &pb.GetSplitJobRequest{JobId: job.GetJobId()})
	require.NoError(t, err)
	require.Equal(t, pb.SplitJobPhase_SPLIT_JOB_PHASE_FENCE, state.GetJob().GetPhase())
	list, err := client.ListSplitJobs(operator, &pb.ListSplitJobsRequest{})
	require.NoError(t, err)
	require.Equal(t, job.GetJobId(), list.GetJobs()[0].GetJobId())
	if outcome == "capacity" {
		testV4CapacityAbort(t, ctx, runner, catalog, routes, source, target, job.GetJobId())
		return
	}

	targetMeta := testutil.RequireType[store.RaftControlMetadataStore](t, target.runtime.Store)
	tickUntilV4(t, ctx, runner, catalog, routes, func() bool {
		_, err := store.ReadV4TargetSeal(ctx, targetMeta, job.GetJobId(), 1)
		return err == nil
	})
	target.close()
	target = reopenTarget()
	runner = newRunner(target)
	if outcome == "abort" {
		_, err := client.AbandonSplitJob(operator, &pb.AbandonSplitJobRequest{JobId: job.GetJobId()})
		require.NoError(t, err)
		require.NoError(t, runner.RunSplitJobRunnerOnce(ctx))
		decision, err := protectedV4AbortResolver(source.runtime)(ctx, job.GetJobId())
		require.NoError(t, err)
		assertV4ParticipantAborted(t, ctx, source, decision)
		assertV4ParticipantAborted(t, ctx, target, decision)
		return
	}
	sourceMeta := testutil.RequireType[store.RaftControlMetadataStore](t, source.runtime.Store)
	targetMeta = testutil.RequireType[store.RaftControlMetadataStore](t, target.runtime.Store)
	tickUntilV4(t, ctx, runner, catalog, routes, func() bool {
		_, sourceErr := distribution.ParticipantCommit(ctx, sourceMeta, job.GetJobId())
		_, targetErr := distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
		return sourceErr == nil && targetErr == nil
	})
	decision, err := distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
	require.NoError(t, err)
	key := []byte("v4-moved")
	binding, err := kv.AppliedGenerationLookup(migrationwire.Codec{})(ctx, target.runtime.Store, decision.Cut.TargetGroup,
		decision.Target().RouteID, key, append([]byte("v4-moved"), 0))
	require.NoError(t, err)
	got, err := binding.GetAt(ctx, targetMeta, key, decision.Cut.FenceTS)
	require.NoError(t, err)
	require.Equal(t, []byte("held history"), got.Value)
}

func tickUntilV4(t *testing.T, ctx context.Context, runner *adapter.DistributionServer, catalog *distribution.CatalogStore,
	routes *distribution.Engine, ready func() bool,
) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if ready() {
			return
		}
		snapshot, err := catalog.Snapshot(ctx)
		require.NoError(t, err)
		require.NoError(t, routes.ApplySnapshot(snapshot))
		err = runner.RunSplitJobRunnerOnce(ctx)
		if clusterbootstrap.RetryMigrationV4Peer(err) || ctx.Err() == nil && status.Code(err) == codes.Canceled {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			continue
		}
		require.NoError(t, err, "runner tick %d", i)
	}
	t.Fatal("protected migration did not reach its next durable checkpoint")
}

func testV4CapacityAbort(t *testing.T, ctx context.Context, runner *adapter.DistributionServer, catalog *distribution.CatalogStore,
	routes *distribution.Engine, source, target *enablementProtectedNode, job uint64,
) {
	t.Helper()
	for i := 0; i < 10; i++ {
		snapshot, err := catalog.Snapshot(ctx)
		require.NoError(t, err)
		require.NoError(t, routes.ApplySnapshot(snapshot))
		err = runner.RunSplitJobRunnerOnce(ctx)
		if errors.Is(err, store.ErrInvalidExportBudget) {
			require.NoError(t, runner.RunSplitJobRunnerOnce(ctx))
			decision, err := protectedV4AbortResolver(source.runtime)(ctx, job)
			require.NoError(t, err)
			assertV4ParticipantAborted(t, ctx, source, decision)
			assertV4ParticipantAborted(t, ctx, target, decision)
			return
		}
		require.NoError(t, err)
	}
	t.Fatal("definitive capacity rejection did not produce catalog ABORT")
}

func TestProtectedV4TransportFailureIsNotParticipantRejection(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.OutOfRange, codes.Unavailable} {
		transport := status.Error(code, "response was lost")
		reply, err := v4ParticipantStepReply([32]byte{1}, nil, transport)
		require.Nil(t, reply)
		require.Error(t, err)
		var rejected *v4DefinitiveParticipantRejection
		require.False(t, errors.As(err, &rejected))
	}
	reply, err := v4ParticipantStepReply([32]byte{1}, nil, store.ErrInvalidExportBudget)
	require.NoError(t, err)
	rejection := v4RejectionFromReply(v4PrepareSource, reply.GetRejection())
	var rejected *v4DefinitiveParticipantRejection
	require.ErrorAs(t, rejection, &rejected)
	require.ErrorIs(t, rejection, store.ErrInvalidExportBudget)
	require.ErrorIs(t, v4RejectionFromReply(v4CheckLeader, reply.GetRejection()), errInvalidV4ParticipantReply)
	watermark := pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_WATERMARK_EXCEEDED
	require.ErrorIs(t, v4RejectionFromReply(v4PrepareSource, watermark), errInvalidV4ParticipantReply)
	require.ErrorIs(t, v4RejectionFromReply(v4PrepareTarget, watermark), kv.ErrV4TargetWatermarkExceeded)
}

func TestProtectedV4ReusesRemoteLeaderForEveryPage(t *testing.T) {
	p := new(protectedV4Participants)
	var calls []string
	invoke := func(_ context.Context, address string) (*pb.MigrationV4ParticipantStepResponse, error) {
		calls = append(calls, address)
		if address == "unreachable" {
			return nil, status.Error(codes.DeadlineExceeded, "peer timed out")
		}
		return &pb.MigrationV4ParticipantStepResponse{Applied: []byte("null")}, nil
	}
	for range 16 {
		reply, peer, err := p.callV4ParticipantPeers(t.Context(), 2, []string{"unreachable", "leader"}, invoke)
		require.NoError(t, err)
		require.NotNil(t, reply)
		require.Equal(t, "leader", peer)
	}
	require.Len(t, calls, 17, "the timed-out peer must only be tried once for a multi-page bracket")
	reply, peer, err := p.callV4ParticipantPeers(t.Context(), 2, []string{"replacement"}, invoke)
	require.NoError(t, err)
	require.NotNil(t, reply)
	require.Equal(t, "replacement", peer)
	require.Equal(t, "replacement", calls[len(calls)-1])
}

func TestProtectedV4FullQueueKeepsDiscoveringOlderReservations(t *testing.T) {
	ctx := t.Context()
	db := store.NewMVCCStore()
	catalog := distribution.NewCatalogStore(db, distribution.WithCatalogRouteDescriptorV2Writes(true))
	_, err := catalog.Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}})
	require.NoError(t, err)
	for i := range protectedV4ActiveJobs + 1 {
		snapshot, err := catalog.Snapshot(ctx)
		require.NoError(t, err)
		at := snapshot.ReadTS
		_, ops, err := catalog.BuildMigrationSplitFenceAt(ctx, at, at+1, snapshot.Version, 2, snapshot.Routes[0], []byte{byte('z' - i)})
		require.NoError(t, err)
		require.NoError(t, db.ApplyMutations(ctx, ops, nil, at, at+1))
	}
	queue := new(protectedV4Pending)
	require.NoError(t, queue.refresh(ctx, catalog, db.LastCommitTS(), 0))
	require.Len(t, queue.active, protectedV4ActiveJobs)
	require.Equal(t, uint64(2), queue.before)
	require.NoError(t, queue.refresh(ctx, catalog, db.LastCommitTS(), 0))
	require.Len(t, queue.active, protectedV4ActiveJobs)
	require.Equal(t, uint64(1), queue.active[0].JobID)
	require.Equal(t, uint64(1), queue.before)

	queue = new(protectedV4Pending)
	require.NoError(t, queue.refresh(ctx, catalog, db.LastCommitTS(), 0))
	recent := queue.active[protectedV4ActiveJobs-1].JobID
	queue.active = queue.active[:protectedV4ActiveJobs-1]
	queue.replace = protectedV4ActiveJobs - 1
	require.NoError(t, queue.refresh(ctx, catalog, db.LastCommitTS(), recent))
	require.Len(t, queue.active, protectedV4ActiveJobs)
	require.Equal(t, recent, queue.active[protectedV4ActiveJobs-1].JobID,
		"an immediately discovered older job must not evict the recent reservation")
	require.Equal(t, uint64(1), queue.active[0].JobID)
}
