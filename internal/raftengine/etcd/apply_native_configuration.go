package etcd

import (
	"cmp"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
)

func (e *Engine) deliverApplyNativeConfiguration() func() {
	return deliverNativeConfiguration(e.fsm, e.captureApplyNativeConfiguration())
}

func deliverNativeConfiguration(fsm StateMachine, image *raftengine.NativeConfiguration) func() {
	aware, ok := fsm.(raftengine.ApplyNativeConfigurationAware)
	if !ok {
		return func() {}
	}
	if image == nil {
		aware.ClearApplyNativeConfiguration()
		return aware.ClearApplyNativeConfiguration
	}
	aware.SetApplyNativeConfiguration(*image)
	return aware.ClearApplyNativeConfiguration
}

func (e *Engine) captureApplyNativeConfiguration() *raftengine.NativeConfiguration {
	if e.rawNode == nil || !e.needsApplyNativeConfiguration() {
		return nil
	}
	config := e.rawNode.Status().Config
	image := raftengine.NativeConfiguration{Index: e.nativeConfigurationIndex, AutoLeave: config.AutoLeave}
	for id := range config.Voters[0] {
		image.Voters = append(image.Voters, id)
	}
	for id := range config.Voters[1] {
		image.VotersOutgoing = append(image.VotersOutgoing, id)
	}
	for id := range config.Learners {
		image.Learners = append(image.Learners, id)
	}
	for id := range config.LearnersNext {
		image.LearnersNext = append(image.LearnersNext, id)
	}
	slices.Sort(image.Voters)
	slices.Sort(image.VotersOutgoing)
	slices.Sort(image.Learners)
	slices.Sort(image.LearnersNext)
	for id, peer := range e.peers {
		// The durable peer inventory can already include entries past the
		// replay cursor. At A, seal the roster that RawNode has applied.

		image.Members = append(image.Members, raftengine.NativeConfigurationMember{ID: id, Address: peer.Address})
	}
	slices.SortFunc(image.Members, func(a, b raftengine.NativeConfigurationMember) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return &image
}

func (e *Engine) needsApplyNativeConfiguration() bool {
	if _, ok := e.fsm.(attemptProposalValidator); ok {
		return true
	}
	if e.recoveredIdentity != nil {
		return true
	}
	if history, ok := e.fsm.(interface{ NativeMVCCHistoryConfigured() bool }); ok && history.NativeMVCCHistoryConfigured() {
		return true
	}
	activation, ok := e.fsm.(interface{ MVCCActivationConfigured() bool })
	return ok && activation.MVCCActivationConfigured()
}

func nativeConfigurationContains(image raftengine.NativeConfiguration, id uint64) bool {
	return slices.Contains(image.Voters, id) || slices.Contains(image.VotersOutgoing, id) ||
		slices.Contains(image.Learners, id) || slices.Contains(image.LearnersNext, id)
}
