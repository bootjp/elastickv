package adapter

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestSplitCopyRescansAfterSourceScanOrderChanges(t *testing.T) {
	ctx, server, catalog, job, source := transferPreflightFixture(t)
	job.Phase = distribution.SplitJobPhaseBackfill
	job.SnapshotTS = 10
	progress := &job.BracketProgress[0]
	progress.Cursor = []byte("legacy-cursor")
	progress.LastAckedBatchSeq = 1
	job.Cursor = bytes.Clone(progress.Cursor)
	current := loadTransferJob(t, ctx, catalog, job.JobID)
	require.NoError(t, catalog.SaveSplitJob(ctx, current, job))
	_, target, err := server.splitMigrationClientFactory(ctx, job, 1)
	require.NoError(t, err)
	_, err = target.ImportRangeVersions(ctx, &pb.ImportRangeVersionsRequest{
		JobId: job.JobID, BracketId: progress.BracketID, BatchSeq: 1, Cursor: progress.Cursor,
		Versions: []*pb.MVCCVersion{{Key: []byte("m1"), Value: []byte("value"), CommitTs: 5}},
	})
	require.NoError(t, err)

	var requests [][]byte
	source.exportFn = func(_ context.Context, req *pb.ExportRangeVersionsRequest) (grpc.ServerStreamingClient[pb.ExportRangeVersionsResponse], error) {
		requests = append(requests, bytes.Clone(req.GetCursor()))
		if len(req.GetCursor()) != 0 {
			return &scanOrderChangedStream{}, nil
		}
		return &splitMigrationStreamStub{responses: []*pb.ExportRangeVersionsResponse{{
			Versions: []*pb.MVCCVersion{{Key: []byte("m1"), Value: []byte("value"), CommitTs: 5}},
			Done:     true,
		}}}, nil
	}

	require.NoError(t, server.copySplitJobPhase(ctx, job, distribution.SplitJobExportPhaseBackfill, 0, job.SnapshotTS))
	restarted := loadTransferJob(t, ctx, catalog, job.JobID)
	require.Empty(t, restarted.BracketProgress[0].Cursor)
	require.Equal(t, uint64(1), restarted.BracketProgress[0].LastAckedBatchSeq)
	require.False(t, restarted.BracketProgress[0].Done)
	require.NoError(t, server.copySplitJobPhase(ctx, restarted, distribution.SplitJobExportPhaseBackfill, 0, job.SnapshotTS))
	completed := loadTransferJob(t, ctx, catalog, job.JobID)
	require.Equal(t, uint64(2), completed.BracketProgress[0].LastAckedBatchSeq)
	require.True(t, completed.BracketProgress[0].Done)
	require.Equal(t, [][]byte{[]byte("legacy-cursor"), nil}, requests)
}

type scanOrderChangedStream struct{ grpc.ClientStream }

func (s *scanOrderChangedStream) Recv() (*pb.ExportRangeVersionsResponse, error) {
	return nil, migrationExportOrderChangedError()
}

func TestMigrationScanOrderErrorIsSpecific(t *testing.T) {
	require.True(t, migrationSourceExportOrderChanged(migrationExportOrderChangedError()))
	require.False(t, migrationSourceExportOrderChanged(migrationOversizedVersionError(&pb.MVCCVersion{Key: []byte("m")})))
}

func TestSplitPreflightRescansAfterSourceScanOrderChanges(t *testing.T) {
	_, _, _, job, source := transferPreflightFixture(t)
	plan, err := distribution.PlanSplitPreflight(job.SplitKey, []byte("z"))
	require.NoError(t, err)
	job, err = plan.Initialize(job, 10, 0)
	require.NoError(t, err)
	job.TransferPreflightProgress[0].Cursor = []byte("legacy-cursor")
	scan, err := plan.Resume(job)
	require.NoError(t, err)
	pass := splitPreflightPass{source: source, route: distribution.RouteDescriptor{End: []byte("z")}}
	source.exportFn = func(_ context.Context, req *pb.ExportRangeVersionsRequest) (grpc.ServerStreamingClient[pb.ExportRangeVersionsResponse], error) {
		if len(req.GetCursor()) != 0 {
			return nil, migrationExportOrderChangedError()
		}
		return &splitMigrationStreamStub{responses: []*pb.ExportRangeVersionsResponse{{Done: true}}}, nil
	}
	_, err = pass.advance(t.Context(), scan, preflightPageBytes)
	require.NoError(t, err)
	require.Empty(t, scan.Checkpoint().TransferPreflightProgress[0].Cursor)
	require.False(t, scan.Checkpoint().TransferPreflightProgress[0].Done)
	_, err = pass.advance(t.Context(), scan, preflightPageBytes)
	require.NoError(t, err)
	require.True(t, scan.Checkpoint().TransferPreflightProgress[0].Done)
}
