package etcd

import (
	"context"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

var errMVCCLearnerJoinRequired = errors.New("MVCC learner enrollment requires an explicit join until authenticated promotion")

func configureOpenLearner(cfg *OpenConfig, peerCount int) error {
	if !matchesLocalMVCCPeer(cfg.peerMVCCAuth, cfg.GroupID, cfg.NodeID) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	j := cfg.mvccWALJournal
	if j == nil || j.certificate.receipt.Enrollment.Peer == 0 {
		return nil
	}
	if err := validateOpenLearnerEnrollment(cfg, j, peerCount); err != nil {
		return err
	}
	if j.certificate.receipt.Protected != (WALIdentity{}) && cfg.RecoveredAdmission == nil {
		return errors.New("protected learner enrollment requires matching protected runtime admission")
	}
	return j.bindLearnerWALIdentity(cfg)
}

func (r *MVCCRecovery) prepareLearnerWALForPin(cfg *OpenConfig) error {
	if r == nil || !r.HasLearnerEnrollment() {
		return nil
	}
	j := r.journal
	if err := j.bindLearnerWALIdentity(cfg); err != nil {
		return err
	}
	if j.introduction.provision.Introduced != ([32]byte{}) {
		return nil
	}
	// Publish the authenticated empty WAL before pinning it on a fresh join.
	// A later publication would invalidate a selection that observed no WAL.
	if !cfg.JoinAsLearner || cfg.Bootstrap {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	return j.publishInitialLearnerWAL(context.Background())
}

// NativeIdentity normally comes from protected startup. An unprotected
// learner instead binds its WAL to its independently authenticated enrollment.
func (j *mvccWALJournal) bindLearnerWALIdentity(cfg *OpenConfig) error {
	if j == nil || j.certificate.receipt.Enrollment.Peer == 0 {
		return nil
	}
	receipt := j.certificate.receipt
	if receipt.Protected != (WALIdentity{}) {
		if cfg.NativeIdentity == nil || *cfg.NativeIdentity != receipt.Protected || cfg.LocalAddress != receipt.LearnerMember.Address {
			return errors.New("protected learner enrollment requires matching protected runtime admission")
		}
		return nil
	}
	if cfg.NativeIdentity != nil {
		return errors.New("unprotected learner enrollment cannot open a protected Raft group")
	}
	cfg.NativeIdentity = receipt.learnerWALIdentity()
	return nil
}

func validateOpenLearnerEnrollment(cfg *OpenConfig, j *mvccWALJournal, peerCount int) error {
	if cfg.peerMVCCAuth == nil || cfg.peerMVCCAuth.lineage != j.certificate.binding.Lineage {
		return errors.New("MVCC learner enrollment requires matching peer authentication")
	}
	if j.introduction == nil {
		return errors.New("MVCC learner enrollment requires an independent provision")
	}
	if cfg.Bootstrap || (cfg.JoinAsLearner && peerCount < 2) ||
		(!cfg.JoinAsLearner && j.introduction.provision.Introduced == [32]byte{}) {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	return nil
}

// Called after authenticating the selected snapshot and WAL, before building
// RawNode or opening ingress. The peer inventory is only an address cache.
func verifyPromotedLearnerRestart(cfg OpenConfig, snapshot *raftpb.Snapshot) error {
	j := cfg.mvccWALJournal
	if cfg.JoinAsLearner || j == nil || j.certificate.receipt.Enrollment.Peer == 0 {
		return nil
	}
	if !hasAuthenticatedInstalledLearner(j) {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	boundary := j.current.Boundary
	meta := snapshot.GetMetadata()
	if !matchesLearnerRestartSnapshot(meta, boundary) {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	enrollment := j.current.Enrollment
	conf, err := replayLearnerRestartConfiguration(meta.GetConfState(), boundary, j.log, enrollment.Peer)
	if err != nil {
		return err
	}
	if !confirmedLearnerVoter(conf, enrollment.Peer) {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	return verifyLearnerRestartParticipation(cfg.StateMachine, enrollment)
}

func hasAuthenticatedInstalledLearner(j *mvccWALJournal) bool {
	return j.received != nil && j.current.Binding != j.certificate.binding && !j.current.waitingLearner()
}

func matchesLearnerRestartSnapshot(meta *raftpb.SnapshotMetadata, boundary mvccWALRecoveryBoundary) bool {
	return meta.GetIndex() == boundary.SnapshotIndex && meta.GetTerm() == boundary.SnapshotTerm && meta.GetConfState() != nil
}

func confirmedLearnerVoter(conf *raftpb.ConfState, peer uint64) bool {
	return slices.Contains(conf.Voters, peer) && !slices.Contains(conf.Learners, peer) &&
		!slices.Contains(conf.LearnersNext, peer) &&
		(len(conf.VotersOutgoing) == 0 || slices.Contains(conf.VotersOutgoing, peer))
}

func replayLearnerRestartConfiguration(state *raftpb.ConfState, boundary mvccWALRecoveryBoundary,
	entries []*raftpb.Entry, local uint64,
) (*raftpb.ConfState, error) {
	p := tracker.MakeProgressTracker(defaultMaxInflightMsg, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: boundary.Last}, state)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	if p.Progress[local] == nil {
		return nil, errors.WithStack(errMVCCLearnerJoinRequired)
	}
	for _, entry := range entries {
		if entry.GetIndex() > boundary.Commit {
			break
		}
		change, err := baselineConfChange(entry)
		if err != nil {
			return nil, err
		}
		if change == nil {
			continue
		}
		if err := baselineApplyConfChange(&p, change, boundary.Last); err != nil {
			return nil, err
		}
		// A later addition of this ID must have its own enrollment.
		if p.Progress[local] == nil {
			return nil, errors.WithStack(errMVCCLearnerJoinRequired)
		}
	}
	return p.ConfState(), nil
}

func verifyLearnerRestartParticipation(fsm StateMachine, enrollment raftengine.LearnerSnapshotRequest) error {
	aware, ok := fsm.(interface {
		MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error)
	})
	if !ok {
		return errors.WithStack(errMVCCLearnerJoinRequired)
	}
	requests, err := aware.MVCCPeerParticipations(context.Background())
	if err != nil || !slices.Contains(requests, enrollment) {
		return errors.Join(errMVCCLearnerJoinRequired, err)
	}
	return nil
}
