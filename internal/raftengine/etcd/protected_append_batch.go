package etcd

import (
	"context"
	"math"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	protectedAppendBatchMessages = 32
	protectedAppendBatchEntries  = 64
	protectedAppendBatchBytes    = 128 << 10
)

type protectedAppendCursor struct {
	term, leader, commit, configuration, generation uint64
	index, logTerm, cutover                         uint64
	messages, entries, bytes                        int
}

func (cursor protectedAppendCursor) full() bool {
	return cursor.messages >= protectedAppendBatchMessages || cursor.entries >= protectedAppendBatchEntries || cursor.bytes >= protectedAppendBatchBytes
}

func (cursor protectedAppendCursor) boundedSuffix() bool {
	// Entries uses the half-open range [commit+1, index+1).
	return cursor.commit < cursor.index && cursor.index != math.MaxUint64 && cursor.index-cursor.commit <= protectedAppendBatchEntries
}

// Only already-waiting extensions share a Ready. Admission remains per message;
// the unchanged Ready drain owns WAL sync, ordered apply and response dispatch.
func (e *Engine) handleProtectedAppendQueue(request protectedStep, tick <-chan time.Time) {
	cursor, classifier, ok := e.beginProtectedAppendBatch(request, tick)
	if !ok {
		e.handleProtectedStep(request)
		return
	}
	for {
		if !e.handleProtectedStep(request) {
			return
		}
		if !e.canContinueProtectedAppendBatch(cursor, request, tick) {
			return
		}
		select {
		case request = <-e.protectedStepCh:
		default:
			return
		}
		next, eligible := e.extendProtectedAppendBatch(cursor, request, classifier)
		if !eligible {
			e.pendingProtectedStep = &request
			return
		}
		cursor = next
	}
}

func (e *Engine) canContinueProtectedAppendBatch(cursor protectedAppendCursor, request protectedStep, tick <-chan time.Time) bool {
	return !cursor.full() && e.protectedAppendCutoverMatches(cursor) && e.protectedAppendStateMatches(cursor) && !e.protectedAppendPriorityPending(tick) &&
		request.receipt.Check(context.Background()) == nil
}

func (e *Engine) beginProtectedAppendBatch(request protectedStep, tick <-chan time.Time) (protectedAppendCursor, raftengine.AppendBatchClassifier, bool) {
	classifier, ok := e.fsm.(raftengine.AppendBatchClassifier)
	if !ok || !e.protectedAppendRuntimeReady(request) || e.rawNode.HasReady() || e.protectedAppendPriorityPending(tick) {
		return protectedAppendCursor{}, nil, false
	}
	basic := e.rawNode.BasicStatus()
	cursor := protectedAppendCursor{term: basic.GetTerm(), leader: basic.Lead, commit: basic.GetCommit(),
		configuration: e.currentConfigIndex(), generation: request.receipt.LocalGeneration(), cutover: e.raftCutoverIndex()}
	if !e.protectedAppendStateMatches(cursor) {
		return protectedAppendCursor{}, nil, false
	}
	var err error
	cursor.index, err = e.storage.LastIndex()
	if err != nil {
		return protectedAppendCursor{}, nil, false
	}
	cursor.logTerm, err = e.storage.Term(cursor.index)
	if err != nil || !e.protectedAppendPrefixIsData(cursor, classifier) {
		return protectedAppendCursor{}, nil, false
	}
	cursor, eligible := e.extendProtectedAppendBatch(cursor, request, classifier)
	if !eligible {
		return protectedAppendCursor{}, nil, false
	}
	return cursor, classifier, true
}

func (e *Engine) protectedAppendRuntimeReady(request protectedStep) bool {
	return len(e.protectedStepCh) != 0 && e.storagePipeline == nil && e.rawNode != nil && e.storage != nil &&
		e.raftCutoverIndex != nil && request.receipt != nil && e.nativeAdmission != nil
}

func (e *Engine) protectedAppendStateMatches(cursor protectedAppendCursor) bool {
	basic := e.rawNode.BasicStatus()
	return basic.RaftState == etcdraft.StateFollower && basic.GetTerm() == cursor.term && cursor.term != 0 &&
		basic.Lead == cursor.leader && cursor.leader != 0 && basic.GetCommit() == cursor.commit &&
		e.applied == cursor.commit && e.currentConfigIndex() == cursor.configuration &&
		!e.hasPendingConfChange() && !e.snapshotTransition.Load()
}

func (e *Engine) protectedAppendCutoverMatches(cursor protectedAppendCursor) bool {
	return e.raftCutoverIndex != nil && e.raftCutoverIndex() == cursor.cutover
}

func (e *Engine) protectedAppendPriorityPending(tick <-chan time.Time) bool {
	if e.isClosing() || e.pendingProtectedBatchEvent != nil || len(e.protectedPriorityStepCh) != 0 || len(e.priorityStepCh) != 0 ||
		len(e.stepCh) != 0 || len(e.snapshotResCh) != 0 || len(e.dispatchReportCh) != 0 {
		return true
	}
	return e.captureProtectedBatchEvent(tick)
}

func (e *Engine) extendProtectedAppendBatch(cursor protectedAppendCursor, request protectedStep, classifier raftengine.AppendBatchClassifier) (protectedAppendCursor, bool) {
	msg := &request.message
	if !e.protectedAppendCutoverMatches(cursor) || !e.protectedAppendHeaderMatches(cursor, request) ||
		len(msg.Entries) == 0 || len(msg.Entries) > protectedAppendBatchEntries-cursor.entries {
		return cursor, false
	}
	size := proto.Size(msg)
	if size > protectedAppendBatchBytes-cursor.bytes {
		return cursor, false
	}
	for _, entry := range msg.Entries {
		if !protectedAppendEntryIsData(cursor, entry, classifier) {
			return cursor, false
		}
		cursor.index, cursor.logTerm = entry.GetIndex(), entry.GetTerm()
	}
	cursor.messages++
	cursor.entries += len(msg.Entries)
	cursor.bytes += size
	return cursor, true
}

func (e *Engine) protectedAppendPrefixIsData(cursor protectedAppendCursor, classifier raftengine.AppendBatchClassifier) bool {
	if !e.protectedAppendCutoverMatches(cursor) {
		return false
	}
	if cursor.index == cursor.commit {
		return true
	}
	if !cursor.boundedSuffix() {
		return false
	}
	entries, err := e.storage.Entries(cursor.commit+1, cursor.index+1, protectedAppendBatchBytes)
	if err != nil || uint64(len(entries)) != cursor.index-cursor.commit {
		return false
	}
	cursor.index = cursor.commit
	remaining := protectedAppendBatchBytes
	for _, entry := range entries {
		size := proto.Size(entry)
		if size > remaining || !protectedAppendEntryIsData(cursor, entry, classifier) {
			return false
		}
		remaining -= size
		cursor.index = entry.GetIndex()
	}
	return true
}

func protectedAppendEntryIsData(cursor protectedAppendCursor, entry *raftpb.Entry, classifier raftengine.AppendBatchClassifier) bool {
	if !protectedAppendEntryExtends(cursor, entry) {
		return false
	}
	id, payload, valid := decodeProposalEnvelope(entry.GetData())
	return valid && id != 0 && classifier.IsAppendBatchPayload(payload)
}

func (e *Engine) protectedAppendHeaderMatches(cursor protectedAppendCursor, request protectedStep) bool {
	msg := &request.message
	return request.receipt != nil && cursor.generation != 0 && request.receipt.LocalGeneration() == cursor.generation &&
		e.protectedAppendLeaderMatches(cursor, msg) && ordinaryProtectedAppendHeader(msg)
}

func (e *Engine) protectedAppendLeaderMatches(cursor protectedAppendCursor, msg *raftpb.Message) bool {
	return msg.GetType() == raftpb.MsgApp && msg.GetFrom() == cursor.leader && msg.GetTo() == e.nodeID &&
		msg.GetTerm() == cursor.term && msg.GetCommit() == cursor.commit && msg.GetIndex() == cursor.index && msg.GetLogTerm() == cursor.logTerm &&
		msg.GetFrom() != 0
}

func ordinaryProtectedAppendHeader(msg *raftpb.Message) bool {
	return msg.Snapshot == nil && !msg.GetReject() && msg.GetRejectHint() == 0 && msg.GetVote() == 0 &&
		len(msg.GetContext()) == 0 && len(msg.GetResponses()) == 0 && len(msg.ProtoReflect().GetUnknown()) == 0
}

func protectedAppendEntryExtends(cursor protectedAppendCursor, entry *raftpb.Entry) bool {
	return entry != nil && entry.GetType() == raftpb.EntryNormal && entry.GetTerm() == cursor.term &&
		cursor.index != math.MaxUint64 && entry.GetIndex() == cursor.index+1 && entry.GetIndex() <= cursor.cutover && len(entry.ProtoReflect().GetUnknown()) == 0
}
