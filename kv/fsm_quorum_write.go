package kv

import pb "github.com/bootjp/elastickv/proto"

// CanShareQuorumWriteSuccess certifies the final nil result of a replicated
// point mutation. Raft calls it on the apply worker after normal apply returns.
// A deduplicated no-op without this entry's durable marker falls back.
func (f *kvFSM) CanShareQuorumWriteSuccess(payload []byte) bool {
	if !f.CanAttemptQuorumWriteSuccess(payload) {
		return false
	}
	applied, found, err := f.LastAppliedIndex()
	return err == nil && found && applied == f.pendingApplyIdx
}

// QuorumWriteSyncEnabled checks the local apply mode before the Raft engine
// installs the receipt link.
func (f *kvFSM) QuorumWriteSyncEnabled() bool {
	syncMode, ok := f.store.(interface{ FSMApplySyncModeLabel() string })
	return ok && syncMode.FSMApplySyncModeLabel() == "sync"
}

// CanAttemptQuorumWriteSuccess checks the same operation boundary before
// collecting receipts that an eventual local apply would have to confirm.
func (f *kvFSM) CanAttemptQuorumWriteSuccess(payload []byte) bool {
	return f.QuorumWriteSyncEnabled() && quorumPointWritePayload(payload)
}

func quorumPointWritePayload(payload []byte) bool {
	if len(payload) == 0 || (payload[0] != raftEncodeSingle && payload[0] != raftEncodeBatch) {
		return false
	}
	requests, err := decodeUnframedRaftRequests(payload)
	if err != nil || len(requests) == 0 {
		return false
	}
	for _, request := range requests {
		if !quorumPointWriteRequest(request) {
			return false
		}
	}
	return true
}

func quorumPointWriteRequest(request *pb.Request) bool {
	if len(request.GetMutations()) == 0 || request.GetPhase() != pb.Phase_NONE ||
		len(request.GetTimestampBindingOperationId()) != 0 || touchesFixedCatalog(request) {
		return false
	}
	for _, mutation := range request.GetMutations() {
		if op := mutation.GetOp(); mutation == nil || (op != pb.Op_PUT && op != pb.Op_DEL) {
			return false
		}
	}
	return true
}
