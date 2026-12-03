package etcd

import (
	"encoding/binary"

	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// With raft v3.7 ReadOnlySafe, a later heartbeat confirms a prefix of reads,
// retaining each request's original context and issue-time commit index. Only
// omit earlier probes in a transition-free, read-only Ready. Never change the
// original Ready passed to Advance or combine callers' native admission scopes.
func coalesceProtectedReadProbes(rd etcdraft.Ready, nodeID, term uint64) []*raftpb.Message {
	if !readProbeOnlyReady(rd) {
		return rd.Messages
	}
	last, ok := lastProtectedReadProbes(rd.Messages, nodeID, term)
	if !ok || len(last) == len(rd.Messages) {
		return rd.Messages
	}
	retained := make([]*raftpb.Message, 0, len(last))
	for i, msg := range rd.Messages {
		if last[msg.GetTo()] == i {
			retained = append(retained, msg)
		}
	}
	return retained
}

func (e *Engine) readProbeDispatchMessages(rd etcdraft.Ready) []*raftpb.Message {
	if e.nativeAdmission == nil || e.admissionChanged == nil || e.storagePipeline != nil || e.rawNode == nil ||
		e.hasPendingConfChange() || e.snapshotTransition.Load() {
		return rd.Messages
	}
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader || status.Lead != e.nodeID {
		return rd.Messages
	}
	return coalesceProtectedReadProbes(rd, e.nodeID, status.GetTerm())
}

func readProbeOnlyReady(rd etcdraft.Ready) bool {
	return len(rd.Messages) >= 2 && !rd.MustSync && rd.SoftState == nil && etcdraft.IsEmptyHardState(rd.HardState) &&
		etcdraft.IsEmptySnap(rd.Snapshot) && len(rd.Entries) == 0 && len(rd.CommittedEntries) == 0 && len(rd.ReadStates) == 0
}

func lastProtectedReadProbes(messages []*raftpb.Message, nodeID, term uint64) (map[uint64]int, bool) {
	last := make(map[uint64]int)
	for i, msg := range messages {
		if !isProtectedReadProbe(msg, nodeID, term) {
			return nil, false
		}
		if previous, ok := last[msg.GetTo()]; ok {
			prior := messages[previous]
			if prior.GetCommit() != msg.GetCommit() || binary.LittleEndian.Uint64(prior.Context) > binary.LittleEndian.Uint64(msg.Context) {
				return nil, false
			}
		}
		last[msg.GetTo()] = i
	}
	return last, true
}

func isProtectedReadProbe(msg *raftpb.Message, nodeID, term uint64) bool {
	return msg != nil && readProbeHeaderMatches(msg, nodeID, term) && readProbeFieldsMatch(msg) &&
		len(msg.Context) == 8 && binary.LittleEndian.Uint64(msg.Context) != 0
}

func readProbeHeaderMatches(msg *raftpb.Message, nodeID, term uint64) bool {
	return msg.Type != nil && msg.GetType() == raftpb.MsgHeartbeat && msg.From != nil && msg.GetFrom() == nodeID &&
		msg.To != nil && readProbeDestination(msg.GetTo(), nodeID) && msg.Term != nil && msg.GetTerm() == term && msg.Commit != nil
}

func readProbeDestination(to, nodeID uint64) bool {
	return to != 0 && to != nodeID && to != etcdraft.LocalAppendThread && to != etcdraft.LocalApplyThread
}

func readProbeFieldsMatch(msg *raftpb.Message) bool {
	return msg.LogTerm == nil && msg.Index == nil && len(msg.Entries) == 0 && msg.Vote == nil &&
		msg.Snapshot == nil && msg.Reject == nil && msg.RejectHint == nil && readProbeExtensionFieldsEmpty(msg)
}

func readProbeExtensionFieldsEmpty(msg *raftpb.Message) bool {
	return len(msg.Responses) == 0 && len(msg.ProtoReflect().GetUnknown()) == 0
}
