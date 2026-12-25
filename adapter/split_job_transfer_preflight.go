package adapter

import (
	"context"
	"time"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

const (
	preflightPagesPerTick = 8
	preflightPageBytes    = 512 << 10
	preflightBytesPerTick = 4 * defaultSplitMigrationChunkBytes
	preflightTimePerTick  = 200 * time.Millisecond
)

// A phase caller can check the witness or take one step without entering the
// full runner. Only an already durable completion witness authorizes a fence.
func (s *DistributionServer) preflightSplitJobTransfer(ctx context.Context, job distribution.SplitJob) (bool, error) {
	return s.preflightSplitTransferPages(ctx, job, 1, false)
}

func (s *DistributionServer) preflightSplitTransferPages(ctx context.Context, job distribution.SplitJob, maxPages int, namespaceAdmission bool) (bool, error) {
	deadline := time.Now().Add(preflightTimePerTick)
	snapshot, route, err := s.splitJobSourceRoute(ctx, job)
	if err != nil {
		return false, err
	}
	plan, err := distribution.PlanSplitPreflight(job.SplitKey, route.End)
	if err != nil {
		return false, errors.WithStack(err)
	}
	source, err := s.splitJobSourceClient(ctx, job, route.GroupID)
	if err != nil {
		return false, err
	}
	witness, err := s.ensureSplitJobTransferPhase(ctx, job, source, nil, splitTransferAdmissionOptions{readExistingControl: true})
	if err != nil {
		return false, err
	}
	pass := splitPreflightPass{source: source, route: route, witness: witness, catalogVersion: snapshot.Version, namespaceAdmission: namespaceAdmission}
	if job.TransferPreflightVersion == 0 {
		return false, s.initializeSplitTransferPreflight(ctx, job, pass, plan)
	}
	scan, err := plan.Resume(job)
	if err != nil {
		return false, errors.WithStack(err)
	}
	if scan.Done() {
		return true, nil
	}
	return false, s.runSplitPreflightPages(ctx, job, pass, scan, deadline, maxPages)
}

type splitPreflightPass struct {
	source             SplitMigrationClient
	route              distribution.RouteDescriptor
	witness            *splitTransferAdmissionWitness
	catalogVersion     uint64
	namespaceAdmission bool
}

func (s *DistributionServer) runSplitPreflightPages(ctx context.Context, job distribution.SplitJob, pass splitPreflightPass, scan *distribution.SplitPreflightScan, deadline time.Time, maxPages int) error {
	bytesLeft := preflightBytesPerTick
	for page := 1; ; page++ {
		size, err := pass.advance(ctx, scan, bytesLeft)
		if err != nil {
			return bindPreflightExportFailure(err, job, pass)
		}
		bytesLeft -= size
		if scan.Done() || page >= maxPages || bytesLeft <= 0 || !time.Now().Before(deadline) {
			break
		}
		// These pages are read-only. Validate against the original durable
		// checkpoint until the whole bounded batch can be committed atomically.
		ready, err := s.canContinueSplitPreflight(ctx, job, pass)
		if err != nil || !ready {
			return err
		}
		if !time.Now().Before(deadline) {
			break
		}
	}
	next := scan.Checkpoint()
	return s.persistSplitTransferPreflight(ctx, job, &next, pass)
}

// Re-read the exact checkpoint we wrote. Another runner or administrator can
// change the job between two pages even when its phase is unchanged.
func (s *DistributionServer) canContinueSplitPreflight(ctx context.Context, expected distribution.SplitJob, pass splitPreflightPass) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, errors.WithStack(err)
	}
	leader, err := s.verifySplitJobRunnerLeader(ctx)
	if err != nil || !leader {
		return false, err
	}
	current, err := s.splitPreflightCheckpointCurrent(ctx, expected, pass)
	if err != nil || !current {
		return false, err
	}
	ready, err := s.splitJobCapabilityReady(ctx, expected)
	if err != nil || !ready {
		return false, err
	}
	if err := s.verifyPreflightNamespace(ctx, expected, pass); err != nil {
		return false, err
	}
	err = s.revalidateSplitTransferAdmission(ctx, pass.witness)
	return err == nil, err
}

func (s *DistributionServer) splitPreflightCheckpointCurrent(ctx context.Context, expected distribution.SplitJob, pass splitPreflightPass) (bool, error) {
	snapshot, err := s.loadCatalogSnapshot(ctx)
	if err != nil || !pass.matchesCatalog(snapshot) {
		return false, err
	}
	current, found, err := s.catalog.SplitJobAt(ctx, expected.JobID, snapshot.ReadTS)
	if err != nil {
		return false, splitJobCatalogStatusError(err)
	}
	return found && distribution.SplitJobsEquivalent(current, expected), nil
}

func (s *DistributionServer) initializeSplitTransferPreflight(ctx context.Context, job distribution.SplitJob, pass splitPreflightPass, plan distribution.SplitPreflightPlan) error {
	issued, err := issueSplitMigrationTimestamp(ctx, pass.source)
	if err != nil {
		return err
	}
	next, err := plan.Initialize(job, issued.GetTimestamp(), issued.GetLastCommitTs())
	if err != nil {
		return errors.WithStack(err)
	}
	return s.persistSplitTransferPreflight(ctx, job, &next, pass)
}

func (pass splitPreflightPass) advance(ctx context.Context, scan *distribution.SplitPreflightScan, bytesLeft int) (int, error) {
	page, ok := scan.Next()
	if !ok {
		return 0, nil
	}
	bracket := page.Bracket
	attemptCtx, cancel := context.WithTimeout(ctx, defaultSplitMigrationAttemptTimeout)
	defer cancel()
	chunkBytes := min(preflightPageBytes, max(1, bytesLeft))
	stream, err := pass.source.ExportRangeVersions(attemptCtx, &pb.ExportRangeVersionsRequest{
		RangeStart: bracket.Start, RangeEnd: bracket.End, MaxCommitTs: page.MaxCommitTS,
		MinCommitTs: 0, Cursor: page.Cursor, ChunkBytes: uint32(chunkBytes),
		RouteStart: page.RouteStart, RouteEnd: page.RouteEnd, MaxScannedBytes: preflightPageBytes,
		MaxPages: 1, KeyFamily: bracket.Family, ExcludeKnownInternal: bracket.ExcludeKnownInternal, ExcludePrefixes: bracket.ExcludePrefixes,
	})
	if err != nil {
		return restartSplitPreflightOnOrderChange(scan, err)
	}
	resp, err := stream.Recv()
	if err != nil {
		return restartSplitPreflightOnOrderChange(scan, err)
	}
	// Validate cursor progress first. A size failure discards the tentative
	// scan along with every other unpersisted page in this batch.
	if err := scan.Accept(resp.GetNextCursor(), resp.GetDone(), uint64(len(resp.GetVersions()))); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := checkMigrationExportPageSize(resp); err != nil {
		// A local validation error is not an explicit failure from the source.
		return 0, err
	}
	return migrationExportPagePayloadBytes(resp), nil
}

func restartSplitPreflightOnOrderChange(scan *distribution.SplitPreflightScan, err error) (int, error) {
	if migrationSourceExportOrderChanged(err) && scan.Restart() {
		return 0, nil
	}
	return 0, errors.WithStack(migrationSourceExportError(err))
}

func (s *DistributionServer) persistSplitTransferPreflight(ctx context.Context, expected distribution.SplitJob, next *distribution.SplitJob, pass splitPreflightPass) error {
	if err := recordOnlineSplitCatchUpGoal(ctx, next, pass.source, pass.route.End); err != nil {
		return err
	}
	ready, err := s.canContinueSplitPreflight(ctx, expected, pass)
	if err != nil || !ready {
		return err
	}
	return s.writeSplitPreflightJob(ctx, expected, *next, pass)
}

func (s *DistributionServer) abandonOversizedSplitTransfer(ctx context.Context, job distribution.SplitJob, cause error) error {
	if !errors.Is(cause, errMigrationOversizedSourceVersion) {
		return cause
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	var failure *splitPreflightExportFailure
	if errors.As(cause, &failure) {
		return s.abandonSplitPreflightFailure(ctx, failure, cause)
	}
	return s.updateSplitJobViaCoordinator(ctx, job.JobID, func(current distribution.SplitJob) (distribution.SplitJob, error) {
		if job.PreflightIncomplete() && !distribution.SplitJobsEquivalent(current, job) {
			return current, nil
		}
		if !splitTransferCanAutoAbandon(current.Phase) || current.Phase != job.Phase || current.SnapshotTS != job.SnapshotTS || current.FenceTS != job.FenceTS {
			return current, nil
		}
		return oversizedSplitAbandonState(current, cause)
	})
}

func splitTransferCanAutoAbandon(phase distribution.SplitJobPhase) bool {
	return phase == distribution.SplitJobPhasePlanned || phase == distribution.SplitJobPhaseBackfill ||
		phase == distribution.SplitJobPhaseFence || phase == distribution.SplitJobPhaseDeltaCopy
}

func (s *DistributionServer) verifyPreflightNamespace(ctx context.Context, expected distribution.SplitJob, pass splitPreflightPass) error {
	if !pass.namespaceAdmission || !s.MigrationPartitionRuntimeConfigured(expected.SourceGroupID) {
		return nil
	}
	return s.ensureSplitJobNamespaceAdmission(ctx, expected)
}
