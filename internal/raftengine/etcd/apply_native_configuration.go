package etcd

import (
	"cmp"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// Owner-only immutable roster cache. Never cache progress, term or peer
// addresses. Config changes and incoming snapshots invalidate before mutation.
type nativeConfigurationCache struct {
	node   *etcdraft.RawNode
	index  uint64
	config tracker.Config
}

func (e *Engine) applyNativeTrackerConfig() tracker.Config {
	if cached := e.nativeConfigurationCache; cached != nil && cached.node == e.rawNode && cached.index == e.nativeConfigurationIndex {
		return cached.config
	}
	config := e.rawNode.Status().Config
	e.nativeConfigurationCache = &nativeConfigurationCache{node: e.rawNode, index: e.nativeConfigurationIndex, config: config}
	return config
}

// Snapshot Step may replace RawNode's roster before its durable configuration
// index is published. Invalidating only at index publication would be too late.
func (e *Engine) stepRawNode(message *raftpb.Message) error {
	if message.GetType() == raftpb.MsgSnap || !etcdraft.IsEmptySnap(message.Snapshot) {
		e.nativeConfigurationCache = nil
	}
	return errors.WithStack(e.rawNode.Step(message))
}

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
	config := e.applyNativeTrackerConfig()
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
		if e.startupReplayCleanup != nil && !nativeConfigurationContains(image, id) {
			continue
		}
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
	activation, ok := e.fsm.(interface{ MVCCActivationConfigured() bool })
	return ok && activation.MVCCActivationConfigured()
}

func nativeConfigurationContains(image raftengine.NativeConfiguration, id uint64) bool {
	return slices.Contains(image.Voters, id) || slices.Contains(image.VotersOutgoing, id) ||
		slices.Contains(image.Learners, id) || slices.Contains(image.LearnersNext, id)
}
