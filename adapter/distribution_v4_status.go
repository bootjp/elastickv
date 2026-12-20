package adapter

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/grpc/codes"
)

const v4JobListCursorVersion byte = 2

func v4JobListCursor(after uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{v4JobListCursorVersion}, after)
}

func (s *DistributionServer) listProtectedV4Jobs(ctx context.Context, req *pb.ListSplitJobsRequest,
	phase string, after uint64,
) (*pb.ListSplitJobsResponse, error) {
	stamp, err := s.beginCatalogReadSnapshot(ctx, "list protected migration jobs")
	if err != nil {
		return nil, splitJobCatalogStatusError(err)
	}
	defer releaseReadPin(s.pinReadTS(stamp.Timestamp()))
	rows, err := s.catalog.ScanMigrationV4JobsAt(ctx, stamp.Timestamp(), after)
	if err != nil {
		return nil, splitJobCatalogStatusError(err)
	}
	out := new(pb.ListSplitJobsResponse)
	for _, row := range rows {
		job := v4SplitJobStatus(row)
		if splitJobPassesListFilter(job, req.GetSinceTerminalAtMs(), phase) {
			out.Jobs = append(out.Jobs, distribution.SplitJobToProto(job))
		}
	}
	if len(rows) != 0 {
		out.NextPageCursor = v4JobListCursor(rows[len(rows)-1].Cut.JobID)
	}
	return out, nil
}

func decodeV4JobListCursor(cursor []byte) (uint64, error) {
	if len(cursor) != 1+binary.Size(uint64(0)) {
		return 0, grpcStatusError(codes.InvalidArgument, "invalid protected split job cursor")
	}
	return binary.BigEndian.Uint64(cursor[1:]), nil
}

func v4SplitJobStatus(record distribution.MigrationV4Job) distribution.SplitJob {
	cut := record.Cut
	job := distribution.SplitJob{
		JobID: cut.JobID, SourceRouteID: cut.Source.ParentRouteID, WorkingSourceRouteID: cut.Source.RouteID,
		SourceGroupID: cut.Source.GroupID, TargetGroupID: cut.TargetGroup, SplitKey: cut.Source.Start,
		Phase: record.Phase, FenceTS: cut.FenceTS, FenceCatalogVersion: cut.Version,
		StartedAtMs: int64(record.ReservationTS >> kv.HLCLogicalBits),
	}
	job.UpdatedAtMs = job.StartedAtMs
	if record.DecisionTS != 0 {
		job.TerminalAtMs = int64(record.DecisionTS >> kv.HLCLogicalBits)
		job.UpdatedAtMs = job.TerminalAtMs
	}
	if job.Phase == distribution.SplitJobPhaseDone {
		job.CutoverVersion = record.Version
	}
	return job
}

func (s *DistributionServer) startProtectedSplitMigration(ctx context.Context, req *pb.StartSplitMigrationRequest) (*pb.StartSplitMigrationResponse, error) {
	if req.GetRouteId() == 0 || req.GetTargetGroupId() == 0 || req.GetExpectedCatalogVersion() == 0 {
		return nil, grpcStatusError(codes.InvalidArgument, "route, target group and catalog version are required")
	}
	input := &pb.StartSplitMigrationRequest{
		RouteId: req.GetRouteId(), TargetGroupId: req.GetTargetGroupId(),
		ExpectedCatalogVersion: req.GetExpectedCatalogVersion(), SplitKey: normalizeSplitMigrationSplitKey(req),
	}
	return s.protectedSplitStart(ctx, input)
}

func (s *DistributionServer) listSplitJobsWithProtectedMigrations(ctx context.Context, req *pb.ListSplitJobsRequest,
	phase string,
) (*pb.ListSplitJobsResponse, error) {
	cursor := req.GetPageCursor()
	if len(cursor) > 0 && cursor[0] == v4JobListCursorVersion {
		after, err := decodeV4JobListCursor(cursor)
		if err != nil {
			return nil, err
		}
		return s.listProtectedV4Jobs(ctx, req, phase, after)
	}
	response, err := s.listLegacySplitJobs(ctx, req, phase)
	if err != nil || len(response.GetNextPageCursor()) != 0 {
		return response, err
	}
	if len(response.GetJobs()) == 0 {
		return s.listProtectedV4Jobs(ctx, req, phase, 0)
	}
	response.NextPageCursor = v4JobListCursor(0)
	return response, nil
}
