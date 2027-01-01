package etcd

import (
	"crypto/sha256"
	"errors"
	"maps"

	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// A link binds receipts to the authenticated sender and the pinned WAL
// generation. Full or unavailable links may drop receipts without blocking Raft.
type quorumWriteLink struct {
	incoming <-chan quorumWriteReceipt
	send     func(leader uint64, receipt quorumWriteReceipt)
	voters   map[uint64]mvccWALRecoveryBinding
}

type quorumWriteReceipt struct {
	Peer, Leader, Term, Index, Configuration uint64
	Binding                                  mvccWALRecoveryBinding
	Digest                                   [sha256.Size]byte
}

type quorumWriteCandidate struct {
	id, term, configuration uint64
	digest, payload         [sha256.Size]byte
	witness                 uint64
}

type quorumWriteState struct {
	link       *quorumWriteLink
	candidates map[uint64]quorumWriteCandidate
	published  map[uint64][sha256.Size]byte
	floor      uint64
	suspended  bool // Raft owner only. An installed snapshot can replace local WAL identity.
}

// quorumWriteSuccess is an opt-in FSM contract. It permits forwarding an exact
// terminal nil result after real apply. Results that require an encoded value,
// an application error, or a local side effect use ordinary completion.
type quorumWriteSuccess interface {
	CanShareQuorumWriteSuccess(payload []byte) bool
}

type quorumWriteEligibility interface {
	quorumWriteSuccess
	QuorumWriteSyncEnabled() bool
	CanAttemptQuorumWriteSuccess(payload []byte) bool
}

const (
	quorumWriteVoterCount    = 3
	maxQuorumWriteCandidates = 128
)

func newQuorumWriteState(link *quorumWriteLink, local mvccWALRecoveryReceipt, nodeID uint64) (quorumWriteState, error) {
	if local.Version != mvccWALV2 || link.incoming == nil || link.send == nil ||
		len(link.voters) != quorumWriteVoterCount || link.voters[nodeID] != local.Binding {
		return quorumWriteState{}, errors.New("quorum write requires three pinned WAL v2 voters")
	}
	if !link.matchesLineage(local.Binding) {
		return quorumWriteState{}, errors.New("quorum write voter has invalid WAL binding")
	}
	copyLink := *link
	copyLink.voters = maps.Clone(link.voters)
	return quorumWriteState{
		link:       &copyLink,
		candidates: make(map[uint64]quorumWriteCandidate),
		published:  make(map[uint64][sha256.Size]byte),
	}, nil
}

func (link *quorumWriteLink) matchesLineage(local mvccWALRecoveryBinding) bool {
	for id, binding := range link.voters {
		if !binding.valid() || binding.Group != local.Group ||
			binding.Lineage != local.Lineage || binding.Replica != id {
			return false
		}
	}
	return true
}

func (p *engineStoragePipeline) canShareQuorumWrites() bool {
	return p.quorumWrites.link != nil && !p.quorumWrites.suspended && p.started && !p.quiescing && p.receiving == nil &&
		p.configuration == nil && p.configurationDiskFence <= p.diskRetired && p.firstFailure(nil) == nil
}

func (link *quorumWriteLink) matchesRoster(cfg tracker.Config) bool {
	if len(cfg.Voters[0]) != quorumWriteVoterCount || len(cfg.Voters[1]) != 0 ||
		len(cfg.Learners) != 0 || len(cfg.LearnersNext) != 0 {
		return false
	}
	for id := range cfg.Voters[0] {
		if _, ok := link.voters[id]; !ok {
			return false
		}
	}
	return true
}

func (e *Engine) quorumWriteReady() (etcdraft.BasicStatus, bool) {
	p := e.storagePipeline
	s := e.rawNode.BasicStatus()
	if !p.canShareQuorumWrites() || e.walV2AdmissionError() != nil ||
		e.snapshotTransition.Load() || e.hasPendingConfChange() || e.configurationTransition.Load() ||
		s.Lead == 0 || s.LeadTransferee != 0 {
		return s, false
	}
	return s, e.quorumWriteTermDurable(s) && p.quorumWrites.link.matchesRoster(e.rawNode.Status().Config)
}

func (e *Engine) quorumWriteTermDurable(s etcdraft.BasicStatus) bool {
	hs, _, err := e.storage.InitialState()
	return err == nil && hs.GetTerm() == s.GetTerm() &&
		(s.RaftState != etcdraft.StateLeader || hs.GetVote() == e.nodeID)
}

func (q *quorumWriteState) suspendForSnapshot() {
	q.suspended = true
	clear(q.candidates)
	// Keep already published results and the applied-read floor.
}

func (q *quorumWriteState) pruneCandidates(applied, term, configuration uint64) {
	for index, candidate := range q.candidates {
		if index <= applied || candidate.term != term || candidate.configuration != configuration {
			delete(q.candidates, index)
		}
	}
}

func (e *Engine) trackQuorumWrites(entries []*raftpb.Entry) {
	q := &e.storagePipeline.quorumWrites
	if q.link == nil {
		return
	}
	s, ready := e.quorumWriteReady()
	configuration := e.currentConfigIndex()
	q.pruneCandidates(e.applied, s.GetTerm(), configuration)
	if !ready || s.RaftState != etcdraft.StateLeader || s.GetVote() != e.nodeID {
		return
	}
	term, err := e.storage.Term(e.applied)
	if err != nil || term != s.GetTerm() {
		return // No current-term entry has completed normal local apply.
	}
	// Record assigned targets from Ready, before local WAL I/O. Commitment
	// is checked independently when both follower receipts arrive.
	for _, entry := range entries {
		if len(q.candidates)+len(q.published) >= maxQuorumWriteCandidates {
			return
		}
		e.trackQuorumWrite(entry, term, configuration)
	}
}

func (e *Engine) trackQuorumWrite(entry *raftpb.Entry, term, configuration uint64) {
	if entry.GetType() != raftpb.EntryNormal || entry.GetTerm() != term || entry.GetIndex() <= e.applied {
		return
	}
	id, payload, ok := decodeProposalEnvelope(entry.GetData())
	if !ok || !e.quorumWritePayloadEligible(payload) {
		return
	}
	digest := sha256.Sum256(payload)
	e.pending.Lock()
	req, found := e.pendingProposals[id]
	e.pending.Unlock()
	if !found || req.quorumTerm != term || req.payloadDigest != digest || contextErr(req.ctx) != nil {
		return
	}
	e.storagePipeline.quorumWrites.candidates[entry.GetIndex()] = quorumWriteCandidate{
		id: id, term: term, configuration: configuration,
		digest: sha256.Sum256(entry.GetData()), payload: digest,
	}
}

func (e *Engine) quorumWritePayloadEligible(payload []byte) bool {
	fsm, ok := e.fsm.(quorumWriteEligibility)
	return ok && fsm.CanAttemptQuorumWriteSuccess(payload)
}

func (e *Engine) sendQuorumWriteReceipt(receipt normalApplyReceipt) {
	q := &e.storagePipeline.quorumWrites
	if q.link == nil || !receipt.shareQuorumSuccess || receipt.walV2.term == 0 {
		return
	}
	s, ready := e.quorumWriteReady()
	wal := receipt.walV2
	if !ready || s.RaftState != etcdraft.StateFollower || receipt.term != s.GetTerm() ||
		wal.term != s.GetTerm() || wal.binding != q.link.voters[e.nodeID] {
		return
	}
	q.link.send(s.Lead, quorumWriteReceipt{
		Peer: e.nodeID, Leader: s.Lead, Term: s.GetTerm(), Index: receipt.index,
		Configuration: e.currentConfigIndex(), Binding: wal.binding, Digest: sha256.Sum256(receipt.data),
	})
}

func (e *Engine) receiveQuorumWrite(receipt quorumWriteReceipt) {
	s, ready := e.quorumWriteReady()
	if !ready || !e.isQuorumWriteTarget(s, receipt) {
		return
	}
	q := &e.storagePipeline.quorumWrites
	candidate, found := q.candidates[receipt.Index]
	if !found || !e.matchesQuorumWriteReceipt(receipt, candidate, s.GetTerm()) {
		return
	}
	if candidate.witness == 0 {
		candidate.witness = receipt.Peer
		q.candidates[receipt.Index] = candidate
		return
	}
	if candidate.witness == receipt.Peer {
		return
	}
	e.publishQuorumWrite(receipt, candidate)
}

func (e *Engine) isQuorumWriteTarget(s etcdraft.BasicStatus, receipt quorumWriteReceipt) bool {
	return s.RaftState == etcdraft.StateLeader && s.GetVote() == e.nodeID &&
		receipt.Leader == e.nodeID && receipt.Index > e.applied && receipt.Index <= s.GetCommit()
}

func (e *Engine) matchesQuorumWriteReceipt(receipt quorumWriteReceipt, candidate quorumWriteCandidate, term uint64) bool {
	binding, voter := e.storagePipeline.quorumWrites.link.voters[receipt.Peer]
	return voter && receipt.Peer != e.nodeID && receipt.Binding == binding &&
		receipt.Term == term && receipt.Term == candidate.term &&
		receipt.Configuration == e.currentConfigIndex() && receipt.Configuration == candidate.configuration &&
		receipt.Digest == candidate.digest
}

func (e *Engine) publishQuorumWrite(receipt quorumWriteReceipt, candidate quorumWriteCandidate) {
	p := e.storagePipeline
	q := &p.quorumWrites
	// A disk/apply worker can latch a failure independently of the owner.
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if p.firstFailureLocked(nil) != nil {
		return
	}
	delete(q.candidates, receipt.Index)
	req, ok, _ := e.popPendingProposalMatching(candidate.id, candidate.payload)
	if !ok {
		return
	}
	if err := contextErr(req.ctx); err != nil {
		req.done <- proposalResult{err: err}
		return
	}
	q.published[receipt.Index] = receipt.Digest
	q.floor = max(q.floor, receipt.Index)
	req.done <- proposalResult{result: &raftengine.ProposalResult{CommitIndex: receipt.Index}}
	if observe := e.phases.QuorumWriteAcknowledged; observe != nil {
		observe()
	}
}

// Ordinary apply continues after an early result. Detect a local divergence
// before advancing the reader's published applied index.
func (e *Engine) verifyQuorumWriteApply(receipt normalApplyReceipt) error {
	q := &e.storagePipeline.quorumWrites
	delete(q.candidates, receipt.index)
	digest, published := q.published[receipt.index]
	if !published {
		return nil
	}
	delete(q.published, receipt.index)
	if !receipt.shareQuorumSuccess || receipt.response != nil || sha256.Sum256(receipt.data) != digest {
		return errors.New("local MVCC result differs from quorum write receipt")
	}
	return nil
}
