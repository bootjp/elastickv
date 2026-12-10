package clusterbootstrap

import (
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

func publishMVCCWaitingLearner(admission *raftadmission.Arbiter, owner *peersession.Owner, files *raftbootstrap.Store,
	intent raftbootstrap.Intent, local peersession.Node, expected etcd.WALIdentity, state etcd.RecoveredState,
) error {
	request, enrollment, ok := state.WaitingMVCCLearner()
	actual, verified := state.Identity()
	if !ok || !verified || actual != expected || !matchesWaitingLearner(request, enrollment, intent, local, actual) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	policy := raftbootstrap.Policy{Identity: intent.Identity, BaselineDigest: actual.BaselineDigest, Minimum: intent.Minimum, Floor: intent.Floor}
	inspection, err := files.Inspect(raftbootstrap.Evidence{
		Identity: &actual.Identity, BaselineDigest: &actual.BaselineDigest, RaftState: raftbootstrap.Intact, Policy: &policy,
	})
	if err != nil || inspection.Class != raftbootstrap.Required {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	ticket, err := admission.Ticket(request.Group)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(admission.PublishWaitingLearnerWith(ticket, func(stage peersession.Stage, generation uint64) (func(), error) {
		// Baseline is the independently accepted roster. The candidate remains
		// prejoin until the received configuration is verified and published.
		return owner.UpdateGroupProjection(peersession.Group{
			ID: request.Group, Configuration: intent.Baseline, Floor: intent.Floor, Minimum: intent.Minimum,
			Policy: actual.PreparationDigest, Generation: generation, Stage: stage,
			State: peersession.Prejoin, Pending: peersession.PendingClear, MarkerReady: true,
		})
	}))
}

func matchesWaitingLearner(request raftengine.LearnerSnapshotRequest, enrollment raftengine.ProtectedLearnerSnapshotScope,
	intent raftbootstrap.Intent, local peersession.Node, actual etcd.WALIdentity,
) bool {
	return request.Group == intent.Identity.Group && request.Lineage == intent.Identity.Cluster &&
		request.Peer == local.Member && enrollment.MemberAddress == local.Address && enrollment.MemberKey == local.Key &&
		enrollment.Baseline == actual.BaselineDigest && enrollment.Preparation == actual.PreparationDigest &&
		enrollment.PolicyActivationIndex == intent.Floor.ActivationIndex && enrollment.MinimumPolicyGeneration <= intent.Floor.Generation
}
