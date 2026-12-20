package server

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
)

func (p *protectedV4Participants) startSplit(ctx context.Context, routes *distribution.Engine, coord kv.Coordinator,
	req *pb.StartSplitMigrationRequest,
) (*pb.StartSplitMigrationResponse, error) {
	engine := p.root.SnapshotEngine()
	proposer, ok := engine.(raftengine.TermFencedProposer)
	if !ok || !p.currentCatalogLeader(0) {
		return nil, v4ParticipantRPCError(codes.Unavailable, raftengine.ErrNotLeader)
	}
	read, finish, at, err := beginProtectedV4RecoveryRead(ctx, p.root)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.Unavailable, err)
	}
	parent, catalogRoute, version, job, err := p.readStartIntent(read, routes, at, req)
	if err := finish(err); err != nil {
		return nil, err
	}
	for _, group := range [2]uint64{parent.GroupID, req.GetTargetGroupId()} {
		if _, err := p.locate(ctx, group); err != nil {
			return nil, v4ParticipantRPCError(codes.Unavailable, errors.Wrapf(err, "protected participant group %d", group))
		}
	}
	return p.reserveSplit(ctx, coord, req, proposer, parent, catalogRoute, version, job, at)
}

func (p *protectedV4Participants) reserveSplit(ctx context.Context, coord kv.Coordinator, req *pb.StartSplitMigrationRequest,
	proposer raftengine.TermFencedProposer, parent distribution.RouteDescriptor, catalogRoute, version, job, at uint64,
) (*pb.StartSplitMigrationResponse, error) {
	ts, err := kv.NextTimestampAfterThrough(ctx, coord, at, "protected migration START")
	if err != nil {
		return nil, v4ParticipantRPCError(codes.Unavailable, err)
	}
	digest, err := distribution.OwnershipPartitionDescriptorHash(parent)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	intent := kv.MigrationV4CatalogCommand{
		ExpectedVersion: version, CatalogRouteID: catalogRoute, CommitTS: ts, ParentRouteID: parent.RouteID,
		ParentDigest: [32]byte(digest), TargetGroupID: req.GetTargetGroupId(), SplitKey: req.GetSplitKey(),
	}
	op, err := protectedV4CatalogOperationID(intent)
	if err != nil {
		return nil, v4ParticipantRPCError(codes.InvalidArgument, err)
	}
	cut, err := proposeV4CatalogReservation(ctx, p.root, proposer, intent, op, job)
	// A lost proposal result can still leave a reservation to discover.
	p.newReservation.Store(true)
	if err != nil {
		if errors.Is(err, kv.ErrTransactionOutcomeUnknown) {
			return nil, v4ParticipantRPCError(codes.Unknown, err)
		}
		return nil, v4ParticipantRPCError(codes.Aborted, err)
	}
	return &pb.StartSplitMigrationResponse{CatalogVersion: cut.Version, JobId: cut.JobID}, nil
}

func (p *protectedV4Participants) readStartIntent(ctx context.Context, routes *distribution.Engine, at uint64,
	req *pb.StartSplitMigrationRequest,
) (parent distribution.RouteDescriptor, catalogRoute, version, job uint64, err error) {
	route, planned, ok := routes.GetRouteWithVersion(distribution.CatalogVersionKey())
	if !ok || route.GroupID != p.root.Spec.ID || route.State != distribution.RouteStateActive {
		return parent, 0, 0, 0, v4ParticipantRPCError(codes.Unavailable, distribution.ErrMigrationDecision)
	}
	parent, version, err = readV4SplitParent(ctx, p.root.Store, at, req)
	if err != nil {
		return parent, 0, 0, 0, err
	}
	if planned != version {
		return parent, 0, 0, 0, v4ParticipantRPCError(codes.Unavailable, distribution.ErrMigrationDecision)
	}
	if parent.RouteID == route.RouteID && bytes.Compare(req.GetSplitKey(), distribution.CatalogVersionKey()) <= 0 {
		return parent, 0, 0, 0, v4ParticipantRPCError(codes.InvalidArgument, distribution.ErrMigrationDecision)
	}
	job, err = p.catalog.NextProtectedMigrationV4JobID(ctx, at)
	if err != nil {
		return parent, 0, 0, 0, v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	return parent, route.RouteID, version, job, nil
}

func readV4SplitParent(ctx context.Context, st store.MVCCStore, at uint64, req *pb.StartSplitMigrationRequest) (
	distribution.RouteDescriptor, uint64, error,
) {
	var empty distribution.RouteDescriptor
	raw, err := st.GetAt(ctx, distribution.CatalogVersionKey(), at)
	if err != nil {
		return empty, 0, v4ParticipantRPCError(codes.Unavailable, err)
	}
	version, err := distribution.DecodeCatalogVersion(raw)
	if err != nil || req.GetExpectedCatalogVersion() != version {
		return empty, 0, v4ParticipantRPCError(codes.Aborted, errors.Join(distribution.ErrMigrationDecision, err))
	}
	raw, err = st.GetAt(ctx, distribution.CatalogRouteKey(req.GetRouteId()), at)
	if errors.Is(err, store.ErrKeyNotFound) {
		return empty, 0, v4ParticipantRPCError(codes.NotFound, err)
	}
	if err != nil {
		return empty, 0, v4ParticipantRPCError(codes.Unavailable, err)
	}
	parent, err := distribution.DecodeRouteDescriptor(raw)
	if err != nil || parent.RouteID != req.GetRouteId() || parent.State != distribution.RouteStateActive {
		return empty, 0, v4ParticipantRPCError(codes.FailedPrecondition, errors.Join(distribution.ErrMigrationDecision, err))
	}
	return parent, version, validateV4SplitParent(parent, req)
}

func validateV4SplitParent(parent distribution.RouteDescriptor, req *pb.StartSplitMigrationRequest) error {
	if err := distribution.ValidateMigrationV4SourceExport(parent); err != nil {
		return v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	split := req.GetSplitKey()
	if parent.GroupID == req.GetTargetGroupId() || bytes.Compare(split, parent.Start) <= 0 ||
		(len(parent.End) != 0 && bytes.Compare(split, parent.End) >= 0) {
		return v4ParticipantRPCError(codes.InvalidArgument, distribution.ErrMigrationDecision)
	}
	if _, err := distribution.PlanMigrationV4Manifest(split, parent.End); err != nil {
		return v4ParticipantRPCError(codes.FailedPrecondition, err)
	}
	return nil
}
