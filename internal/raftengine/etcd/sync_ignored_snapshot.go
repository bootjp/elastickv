package etcd

import (
	"slices"

	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// The owner may omit forced revocation only when native restore must ignore
// the body without changing authority. This never replaces receipt admission.
func (e *Engine) coveredSyncSnapshot(message *raftpb.Message) bool {
	if message.GetType() != raftpb.MsgSnap || e.nativeAdmission == nil || e.storagePipeline != nil || e.rawNode.HasReady() {
		return false
	}
	if e.configurationTransition.Load() || e.snapshotRestoring.Load() || e.snapshotTransition.Load() {
		return false
	}
	basic := e.rawNode.BasicStatus()
	return sameFollowerSnapshotSender(basic, message, e.nodeID) &&
		coveredSnapshotDescriptor(message, basic.GetCommit()) && e.coveredSnapshotConfiguration(message)
}

func sameFollowerSnapshotSender(basic etcdraft.BasicStatus, message *raftpb.Message, local uint64) bool {
	return basic.RaftState == etcdraft.StateFollower && basic.GetTerm() != 0 && message.GetTerm() == basic.GetTerm() &&
		basic.Lead != 0 && message.GetFrom() == basic.Lead && message.GetFrom() != local &&
		local != 0 && message.GetTo() == local
}

func coveredSnapshotDescriptor(message *raftpb.Message, committed uint64) bool {
	snapshot := message.GetSnapshot()
	meta := snapshot.GetMetadata()
	if meta.GetIndex() == 0 || meta.GetIndex() > committed || meta.GetTerm() == 0 || meta.GetTerm() > message.GetTerm() {
		return false
	}
	if isSnapshotToken(snapshot.GetData()) {
		index, valid := receivedFSMSnapshotTokenIndex(*message)
		return valid && index == meta.GetIndex()
	}
	return len(snapshot.GetData()) != 0
}

func (e *Engine) coveredSnapshotConfiguration(message *raftpb.Message) bool {
	index := e.nativeConfigurationIndex
	if index == 0 || index != e.currentConfigIndex() || index > message.GetSnapshot().GetMetadata().GetIndex() {
		return false
	}
	if e.hasPendingConfChange() || e.snapshotConfigurationReplayIndex != 0 {
		return false
	}
	current := tracker.ProgressTracker{Config: e.applyNativeTrackerConfig()}
	state := current.ConfState()
	if !simpleCoveredSnapshotConfiguration(state) || !slices.Contains(state.GetVoters(), message.GetFrom()) {
		return false
	}
	if !slices.Contains(state.GetVoters(), e.nodeID) && !slices.Contains(state.GetLearners(), e.nodeID) {
		return false
	}
	return state.Equivalent(message.GetSnapshot().GetMetadata().GetConfState()) == nil
}

func simpleCoveredSnapshotConfiguration(state *raftpb.ConfState) bool {
	return len(state.GetVoters()) != 0 && len(state.GetVotersOutgoing()) == 0 &&
		len(state.GetLearnersNext()) == 0 && !state.GetAutoLeave()
}
