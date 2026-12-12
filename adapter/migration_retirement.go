package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const (
	retirementReclaimProtocolVersion = 1
	versionAdoptionProtocolVersion   = 1
)

func (i *Internal) decorateVersionAdoptionProbe(ctx context.Context, response *pb.ProbeMigrationStateResponse) error {
	active, err := kv.MigrationVersionAdoptionEnabled(ctx, i.store)
	if err != nil || !active {
		return errors.WithStack(err)
	}
	retirement, ok := i.store.(store.VersionRetirementStore)
	if !ok {
		return errors.WithStack(store.ErrVersionRetirementUnavailable)
	}
	if err := retirement.VersionAdoptionReady(ctx); err != nil {
		return errors.WithStack(err)
	}
	response.VersionAdoptionActive = true
	response.VersionAdoptionProtocolVersion = versionAdoptionProtocolVersion
	return nil
}

func (s *DistributionServer) prepareSplitVersionAdoption(ctx context.Context, job distribution.SplitJob, promotion SplitPromotionClient) error {
	// Legacy promotion-only implementations do not activate the new row format.
	client, ok := promotion.(SplitMigrationClient)
	if !ok {
		return nil
	}
	attempt, cancel := splitPromotionAttemptContext(ctx)
	response, err := client.ProbeMigrationState(attempt, &pb.ProbeMigrationStateRequest{
		JobId: job.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_OWNERSHIP_CAPABILITY,
		RequireConfigurationIndex: true,
	})
	cancel()
	if err != nil {
		return errors.WithStack(err)
	}
	if response.GetVersionAdoptionProtocolVersion() == 0 && !response.GetVersionAdoptionActive() {
		return nil
	}
	if response.GetVersionAdoptionProtocolVersion() != versionAdoptionProtocolVersion || !response.GetVersionAdoptionActive() {
		return errors.WithStack(errSplitMigrationVoterBarrierIncomplete)
	}
	if !response.GetReady() || response.GetAppliedConfigurationIndex() == 0 {
		return errors.WithStack(errSplitMigrationVoterBarrierIncomplete)
	}
	return s.applySplitOwnership(ctx, job, job.TargetGroupID, client,
		pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_ACQUIRE, response.GetAppliedConfigurationIndex())
}

func (s *DistributionServer) cleanupAndConfirmSplitSource(ctx context.Context, job distribution.SplitJob, source SplitMigrationClient, req *pb.CleanupMigrationRequest) (*pb.CleanupMigrationResponse, error) {
	resp, err := cleanupSplitMigration(ctx, source, req)
	if err != nil {
		return nil, err
	}
	if err := s.confirmSplitSourceRetirement(ctx, job, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *DistributionServer) confirmSplitSourceRetirement(ctx context.Context, job distribution.SplitJob, req *pb.CleanupMigrationRequest, resp *pb.CleanupMigrationResponse) error {
	if !resp.GetDone() || resp.GetRetirementId() == "" {
		return nil
	}
	groupID, err := s.splitJobSourceGroupID(ctx, job)
	if err != nil {
		return err
	}
	return s.confirmMigrationRetirement(ctx, groupID, job.JobID, req.GetExpectedConfigurationIndex(), resp.GetRetirementId())
}

func (i *Internal) reclaimMigrationRetirement(ctx context.Context, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
	index := i.migrationAppliedConfigurationIndex()
	response := &pb.ProbeMigrationStateResponse{AppliedConfigurationIndex: index}
	if req.GetRetirementReclaimProtocolVersion() != retirementReclaimProtocolVersion {
		return response, nil
	}
	if !req.GetRequireConfigurationIndex() || index == 0 || index != req.GetExpectedConfigurationIndex() {
		return response, nil
	}
	retirement, ok := i.store.(store.VersionRetirementStore)
	if !ok || req.GetRetirementId() == "" {
		return response, nil
	}
	result, err := retirement.ReclaimVersionRetirement(ctx, req.GetJobId(), req.GetRetirementId())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	response.Ready = result.Done
	return response, nil
}

// Each ACK is local physical absence for the exact committed retirement, not
// a leader page count. Include learners and revalidate the full roster after
// the probes. No persisted leader cursor substitutes for a fresh member ACK.
func (s *DistributionServer) confirmMigrationRetirement(ctx context.Context, groupID, jobID, configuration uint64, id string) error {
	if id == "" {
		return nil // Legacy cleanup, or an already-private staging namespace.
	}
	members, err := s.splitTransferApplyMembers(ctx, groupID)
	if err != nil {
		return err
	}
	if members.ConfigurationIndex != configuration {
		return errors.WithStack(errSplitMigrationVoterBarrierIncomplete)
	}
	req := &pb.ProbeMigrationStateRequest{
		JobId: jobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_RECLAIM_RETIRED_VERSIONS,
		RetirementId: id, RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration,
		RetirementReclaimProtocolVersion: retirementReclaimProtocolVersion,
	}
	complete := true
	for _, member := range members.Members {
		ack := probeSplitMigrationVoter(ctx, member, req)
		complete = complete && ack.acked
	}
	if !complete {
		return errors.WithStack(errSplitMigrationVoterBarrierIncomplete)
	}
	_, err = s.revalidateSplitTransferMembers(ctx, &splitTransferAdmissionWitness{groupID: groupID, snapshot: members})
	return err
}
