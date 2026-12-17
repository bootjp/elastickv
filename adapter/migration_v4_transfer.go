package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

func WithV4RootBarrier(barrier func(context.Context) (uint64, error)) DistributionServerOption {
	return func(s *DistributionServer) { s.v4RootBarrier = barrier }
}

// A catalog follower may be a participant leader. The local job list is
// only a hint: obtain a root ReadIndex and pin a fresh cut before proposing.
func (s *DistributionServer) runV4ParticipantTick(ctx context.Context) error {
	if s.v4RootBarrier == nil || s.v4Participant == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, v4PrepareReadTimeout)
	defer cancel()
	jobs, err := s.catalog.ListSplitJobs(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, job := range jobs {
		if job.V4Attempt == [32]byte{} || job.Phase != distribution.SplitJobPhaseDeltaCopy || !job.PostFenceDrainCompleted {
			continue
		}
		if err := s.runV4ParticipantJob(ctx, job.JobID); err != nil {
			return err
		}
	}
	return nil
}

func (s *DistributionServer) runV4ParticipantJob(ctx context.Context, job uint64) error {
	if err := s.requireReadReady(); err != nil {
		return err
	}
	index, err := s.v4RootBarrier(ctx)
	if err != nil || index == 0 {
		return errors.Join(errV4Authority, err)
	}
	ts := s.catalog.LatestCommitTS()
	pin := s.pinReadTS(ts)
	snapshot, err := s.loadCatalogSnapshotAt(ctx, ts)
	if err != nil {
		releaseReadPin(pin)
		return err
	}
	c, err := pinnedPrepareCut(ctx, s.catalog, snapshot, job)
	releaseReadPin(pin)
	if err != nil || c.Decision == nil {
		return err
	}
	source, err := s.readV4Participant(ctx, c.Job.SourceGroupID, job)
	if err != nil {
		return err
	}
	target, err := s.readV4Participant(ctx, c.Job.TargetGroupID, job)
	if err != nil {
		return err
	}
	return s.reconcileV4Ready(ctx, c, source, target, false)
}

type v4TransferParticipant interface {
	V4Leader() bool
	PreviewV4(context.Context, kv.V4TransferCommand, store.V4ResumePoint) (store.V4ResumePoint, kv.V4TransferCommand, error)
	ProposeV4(context.Context, kv.V4TransferCommand) error
}

func (s *DistributionServer) transferParticipant(id raftbootstrap.Identity) (v4TransferParticipant, error) {
	actual, reader, err := s.v4Participant(id.Group)
	p, ok := reader.(v4TransferParticipant)
	if err != nil || actual != id || !ok {
		return nil, errors.Join(errV4Authority, err)
	}
	return p, nil
}

// Each group proposes only on its own leader. After a lost response the next
// tick reconstructs one step from the two applied cuts, never a local counter.
func (s *DistributionServer) driveV4Bracket(ctx context.Context, c distribution.V4PrepareCut, source, target store.V4PreparedCut, h *pb.MigrationV4JobHeader, opened bool) error {
	d := *c.Decision
	binding, err := d.TransferBinding(source, target, c.Route.MinWriteTSExclusive, uint64(distribution.MigrationFamilyTxnLock))
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&pb.MigrationV4AuthenticatedHeader{Header: h, AuthorityProof: d.PairDigest[:]})
	if err != nil {
		return errors.WithStack(err)
	}
	left, err := s.transferParticipant(d.Source)
	if err != nil {
		return err
	}
	right, err := s.transferParticipant(d.Target)
	if err != nil {
		return err
	}
	cmd := kv.V4TransferCommand{Header: raw, Binding: binding, Op: kv.V4OpenTarget}
	return advanceV4Transfer(ctx, left, right, cmd, opened)
}

func advanceV4Transfer(ctx context.Context, left, right v4TransferParticipant, cmd kv.V4TransferCommand, opened bool) error {
	if !left.V4Leader() && !right.V4Leader() {
		return nil
	}
	proposer := right
	if opened {
		point, _, err := right.PreviewV4(ctx, cmd, store.V4ResumePoint{})
		if err != nil {
			return errors.WithStack(err)
		}
		_, next, err := left.PreviewV4(ctx, cmd, point)
		if err != nil {
			return errors.WithStack(err)
		}
		cmd = next
		if next.Op == kv.V4ExportSource {
			proposer = left
		}
	}
	if !proposer.V4Leader() {
		return nil
	}
	return errors.WithStack(proposer.ProposeV4(ctx, cmd))
}
