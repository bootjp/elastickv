package etcd

import (
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraft "go.etcd.io/raft/v3"
)

const (
	maxProposalTurnCount = 32
	maxProposalTurnBytes = 128 << 10
)

type proposalTurn struct {
	term, configuration uint64
	classifier          raftengine.ProposalTurnClassifier
}

// Only the synchronous owner calls this between Ready drains. Each rendezvous
// runs the ordinary proposal handler with the caller's original request.
func (e *Engine) handleProposalTurn(first proposalRequest, tick <-chan time.Time) {
	turn := e.beginProposalTurn()
	e.handleProposal(first)
	remaining := maxProposalTurnBytes - len(first.payload)
	if turn.classifier == nil || remaining <= 0 || !e.rawNode.HasReady() || !turn.classifier.IsProposalTurnPayload(first.payload) {
		return
	}
	e.handleWaitingProposals(turn, remaining, tick)
}

func (e *Engine) beginProposalTurn() proposalTurn {
	classifier, ok := e.fsm.(raftengine.ProposalTurnClassifier)
	if !ok || e.nativeAdmission == nil || e.admissionChanged == nil || e.storagePipeline != nil || e.rawNode == nil || e.rawNode.HasReady() {
		return proposalTurn{}
	}
	turn := proposalTurn{term: e.rawNode.BasicStatus().GetTerm(), configuration: e.nativeConfigurationIndex, classifier: classifier}
	if !e.proposalTurnStateMatches(turn.term, turn.configuration) {
		return proposalTurn{}
	}
	return turn
}

func (e *Engine) handleWaitingProposals(turn proposalTurn, remaining int, tick <-chan time.Time) {
	for count := 1; count < maxProposalTurnCount && remaining > 0; count++ {
		if !e.proposalTurnStateMatches(turn.term, turn.configuration) || e.proposalTurnEventPending(tick) {
			return
		}
		select {
		case req := <-e.proposeCh:
			if len(req.payload) > remaining || !turn.classifier.IsProposalTurnPayload(req.payload) {
				e.pendingProtectedBatchEvent = &protectedBatchEvent{kind: protectedBatchProposal, proposal: req}
				return
			}
			e.handleProposal(req)
			remaining -= len(req.payload)
		default:
			return
		}
	}
}

func (e *Engine) proposalTurnStateMatches(term, configuration uint64) bool {
	status := e.rawNode.BasicStatus()
	return status.RaftState == etcdraft.StateLeader && status.Lead == e.nodeID && status.LeadTransferee == 0 &&
		term != 0 && status.GetTerm() == term && configuration != 0 && e.nativeConfigurationIndex == configuration &&
		e.proposalConfigurationMatches(configuration) && !e.configurationTransition.Load() && !e.snapshotTransition.Load()
}

func (e *Engine) proposalTurnEventPending(tick <-chan time.Time) bool {
	return e.pendingProtectedStep != nil || len(e.protectedStepCh) != 0 || e.protectedAppendPriorityPending(tick)
}
