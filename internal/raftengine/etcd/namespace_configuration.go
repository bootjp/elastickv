package etcd

import (
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

// Resolve the observer on the machine being examined. A snapshot candidate
// can differ from the live FSM, and support is independent of the index.
func appliedConfigurationObserver(fsm StateMachine) (raftengine.AppliedConfigurationAware, bool) {
	observer, ok := fsm.(raftengine.AppliedConfigurationAware)
	return observer, ok
}

func namespaceApplyMembers(state raftpb.ConfState) []uint64 {
	ids := append(slices.Clone(state.GetVoters()), state.GetVotersOutgoing()...)
	ids = append(ids, state.GetLearners()...)
	ids = append(ids, state.GetLearnersNext()...)
	slices.Sort(ids)
	return slices.Compact(ids)
}

func recordNamespaceConfiguration(fsm StateMachine, index uint64, state raftpb.ConfState) error {
	return recordNamespaceConfigurationWithPromotion(fsm, index, state, nil)
}

func recordNamespaceConfigurationWithPromotion(fsm StateMachine, index uint64, state raftpb.ConfState,
	promotion *raftengine.MVCCLearnerPromotionTransition,
) error {
	if promotion != nil {
		aware, ok := fsm.(raftengine.MVCCLearnerPromotionStateMachine)
		if !ok {
			return errors.WithStack(errMVCCPromotionCertificate)
		}
		learners := append(slices.Clone(state.GetLearners()), state.GetLearnersNext()...)
		return errors.WithStack(aware.RecordAppliedMVCCConfiguration(index, namespaceApplyMembers(state), learners, promotion))
	}
	if aware, ok := fsm.(raftengine.LearnerSnapshotConfigurationAware); ok {
		learners := append(slices.Clone(state.GetLearners()), state.GetLearnersNext()...)
		return errors.WithStack(aware.RecordAppliedConfigurationWithLearners(index, namespaceApplyMembers(state), learners))
	}
	if aware, ok := fsm.(raftengine.NamespaceConfigurationAware); ok {
		return errors.WithStack(aware.RecordAppliedNamespaceConfiguration(index, namespaceApplyMembers(state)))
	}
	if aware, ok := appliedConfigurationObserver(fsm); ok {
		return errors.WithStack(aware.RecordAppliedConfiguration(index))
	}
	return nil
}

func recoverNamespaceConfiguration(fsm StateMachine, snapshot raftpb.Snapshot) error {
	if aware, ok := fsm.(raftengine.NamespaceConfigurationAware); ok {
		return errors.WithStack(aware.RecoverNamespaceConfiguration(snapshot.GetMetadata().GetIndex(), namespaceApplyMembers(confStateValue(snapshot.GetMetadata().GetConfState()))))
	}
	return nil
}
