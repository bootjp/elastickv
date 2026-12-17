package adapter

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
)

const v4PrepareReadTimeout = 5 * time.Second

// Do not wait for a remote applied-read barrier under the catalog mutex.
// The caller must revalidate the parent and all normal admission checks.
func (s *DistributionServer) preflightSplitStart(ctx context.Context, req *pb.StartSplitMigrationRequest) (uint64, error) {
	if err := s.verifyStartSplitMigrationPreflight(ctx, req); err != nil {
		return 0, err
	}
	if s.v4Participant == nil {
		return 0, nil // Legacy-only deployments still hit CheckMigrationPromotion.
	}
	snapshot, err := s.loadCatalogSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	defer releaseReadPin(s.pinReadTS(snapshot.ReadTS))
	parent, err := s.startSplitMigrationParent(ctx, snapshot, req)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, v4PrepareReadTimeout)
	defer cancel()
	for _, group := range []uint64{parent.GroupID, req.GetTargetGroupId()} {
		if err := s.checkSplitReceiptGroup(ctx, group); err != nil {
			if errors.Is(err, store.ErrUnmappedAttemptReceipt) {
				return 0, grpcStatusErrorf(codes.FailedPrecondition, "group %d: %v", group, store.ErrUnmappedAttemptReceipt)
			}
			if errors.Is(err, store.ErrNotSupported) {
				return 0, grpcStatusErrorf(codes.FailedPrecondition, "group %d lacks V4 receipt verification (protected Raft and active V11 required): %v", group, store.ErrLegacyAliasMigration)
			}
			return 0, grpcStatusErrorf(codes.Unavailable, "cannot verify migration receipts for group %d: %v", group, err)
		}
	}
	if err := s.checkV4InitialFleet(ctx, snapshot, parent.GroupID, req.GetTargetGroupId()); err != nil {
		return 0, v4FleetError(err)
	}
	return parent.GroupID, nil
}

func v4FleetError(err error) error {
	if errors.Is(err, errV4Authority) || errors.Is(err, store.ErrMigrationDrainEvidenceUnavailable) || errors.Is(err, store.ErrNotSupported) {
		return grpcStatusErrorf(codes.FailedPrecondition, "V11 fleet activation required: %v", err)
	}
	return grpcStatusErrorf(codes.Unavailable, "cannot verify V11 fleet activation: %v", err)
}

func (s *DistributionServer) checkSplitReceiptGroup(ctx context.Context, group uint64) error {
	id, reader, err := s.v4Participant(group)
	checker, ok := reader.(interface {
		CheckV4AttemptReceipts(context.Context, raftbootstrap.Identity) error
	})
	if err != nil || !ok || id.Group != group || id.Cluster == (raftbootstrap.UUID{}) {
		return errors.Join(errV4Authority, err)
	}
	return errors.WithStack(checker.CheckV4AttemptReceipts(ctx, id))
}

// V4ParticipantResolver resolves the native identity independently of the job.
// Its reader must cross a group applied-read barrier before opening each cut.
type V4ParticipantResolver func(uint64) (raftbootstrap.Identity, store.V4PreparedReader, error)

func WithV4Participants(resolve V4ParticipantResolver) DistributionServerOption {
	return func(s *DistributionServer) { s.v4Participant = resolve }
}

func (s *DistributionServer) readV4Participant(ctx context.Context, group, job uint64) (store.V4PreparedCut, error) {
	id, reader, err := s.v4Participant(group)
	if err != nil || reader == nil || id.Group != group || id.Cluster == (raftbootstrap.UUID{}) {
		return store.V4PreparedCut{}, errors.Join(errV4Authority, err)
	}
	cut, err := reader.ReadV4PreparedCut(ctx, id, job)
	return cut, errors.Wrapf(err, "read V4 participant %d", group)
}

// Resume after the last dispatched job, then wrap to the start. The cursor is a
// scheduling hint only and does not participate in migration authority.
func (s *DistributionServer) nextSplitRunnerJob(jobs []distribution.SplitJob) (distribution.SplitJob, bool) {
	s.mu.Lock()
	after := s.lastSplitJob
	s.mu.Unlock()
	for i, j := range jobs {
		if j.JobID == after {
			if next, ok := nextRunnableSplitJob(jobs[i+1:]); ok {
				return next, true
			}
			break
		}
	}
	return nextRunnableSplitJob(jobs)
}

func (s *DistributionServer) checkLegacySplit(ctx context.Context, job distribution.SplitJob) error {
	if _, keyed := s.coordinator.(catalogAppliedReader); !keyed {
		// A single-group coordinator has no keyed barrier.
		stamp, err := s.beginCatalogReadSnapshot(ctx, "legacy split job")
		if err != nil {
			return err
		}
		ts := stamp.Timestamp()
		defer releaseReadPin(s.pinReadTS(ts))
		return errors.WithStack(s.catalog.CheckLegacySplitAt(ctx, job, ts))
	}
	snapshot, release, err := s.loadCommittedMigrationPartitionCatalog(ctx)
	if err != nil {
		return err
	}
	defer release()
	return errors.WithStack(s.catalog.CheckLegacySplitAt(ctx, job, snapshot.ReadTS))
}

// A failed participant read must not consume the legacy failure budget or
// trigger abandonment. Retry from the committed catalog on the next tick.
func (s *DistributionServer) reconcileV4Prepare(ctx context.Context, job distribution.SplitJob) error {
	ctx, cancel := context.WithTimeout(ctx, v4PrepareReadTimeout)
	defer cancel()
	if s.v4Participant == nil || job.Phase != distribution.SplitJobPhaseDeltaCopy || !job.PostFenceDrainCompleted {
		return errors.WithStack(errV4Authority)
	}
	c, release, err := s.committedV4PrepareCut(ctx, job.JobID)
	if err != nil {
		return err
	}
	release()
	if !distribution.SplitJobsEquivalent(c.Job, job) {
		return errors.WithStack(distribution.ErrCatalogSplitJobConflict)
	}
	source, err := s.readV4Participant(ctx, job.SourceGroupID, job.JobID)
	if err != nil {
		return err
	}
	target, err := s.readV4Participant(ctx, job.TargetGroupID, job.JobID)
	if err != nil {
		return err
	}
	// Re-pin the root after both independent reads. An existing decision must
	// match byte-for-byte, including the exact pair and the attempt.
	if err := s.RecordV4PreparePair(ctx, job.JobID, job.V4Attempt, source, target); err != nil {
		return err
	}
	if c.Decision != nil {
		return s.reconcileV4Ready(ctx, c, source, target, true)
	}
	return nil
}

func (s *DistributionServer) terminalCut(ctx context.Context, id raftbootstrap.Identity, job uint64, brackets []uint64) (store.V4PreparedCut, error) {
	current, reader, err := s.v4Participant(id.Group)
	terminal, ok := reader.(store.V4TerminalReader)
	if err != nil || !ok || current != id {
		return store.V4PreparedCut{}, errors.Join(errV4Authority, err)
	}
	cut, err := terminal.ReadV4TerminalCut(ctx, id, job, brackets)
	return cut, errors.Wrapf(err, "read V4 terminal state for group %d", id.Group)
}

// The two cuts come from independent applied barriers. Record only a complete,
// ordered manifest; missing terminal state is retryable, never an empty bracket.
func (s *DistributionServer) reconcileV4Ready(ctx context.Context, c distribution.V4PrepareCut, source, target store.V4PreparedCut, publish bool) error {
	d := *c.Decision
	plan, err := preparedTransferPlan(c, d, source, target)
	if err != nil {
		return err
	}
	brackets := make([]uint64, len(plan))
	for i, descriptor := range plan {
		brackets[i] = migrationwire.DomainJobHeader(descriptor.header).BracketID
	}
	source, err = s.terminalCut(ctx, d.Source, d.JobID, brackets)
	if err != nil {
		return err
	}
	target, err = s.terminalCut(ctx, d.Target, d.JobID, brackets)
	if err != nil {
		return err
	}
	return s.advanceV4Plan(ctx, c, source, target, publish)
}

func (s *DistributionServer) advanceV4Plan(ctx context.Context, c distribution.V4PrepareCut, source, target store.V4PreparedCut, publish bool) error {
	d := *c.Decision
	plan, err := preparedTransferPlan(c, d, source, target)
	if err != nil {
		return err
	}
	hash := sha256.New()
	hash.Write([]byte("elastickv/migration/v4/ready/v1\x00"))
	hash.Write(d.PairDigest[:])
	hash.Write(d.Manifest[:])
	for _, descriptor := range plan {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		header := migrationwire.DomainJobHeader(descriptor.header)
		opened, sealed := target.TargetState(header.BracketID)
		if !sealed {
			return s.driveV4Bracket(ctx, c, source, target, descriptor.header, opened)
		}
		digest, err := d.V4TerminalDigest(source, target, migrationwire.Codec{}, header)
		if err != nil {
			return errors.Wrapf(err, "verify transfer bracket %d", header.BracketID)
		}
		hash.Write(digest[:])
	}
	if !publish {
		return nil
	}
	return s.recordV4Ready(ctx, c.Job, d, [32]byte(hash.Sum(nil)))
}
