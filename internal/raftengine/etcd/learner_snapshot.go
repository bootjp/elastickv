package etcd

import (
	"context"
	"io"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"golang.org/x/time/rate"
)

// Finish a send attempt locally when the retained snapshot cannot reach the
// recipient or lacks a usable roster. Raft can retry after a new checkpoint.
func (e *Engine) deferSnapshotForNewMember(msg raftpb.Message) bool {
	if msg.GetType() != raftpb.MsgSnap || (e.snapshotReqCh == nil &&
		(e.storagePipeline == nil || !e.requiresMVCCSnapshotRoutes())) {
		return false
	}
	metadata := msg.GetSnapshot().GetMetadata()
	to := msg.GetTo()
	if _, ok := e.peers[to]; !ok {
		return false
	}
	if e.snapshotDispatchEligible(msg, metadata) {
		return false
	}
	if e.snapshotDemandByPeer == nil {
		e.snapshotDemandByPeer = make(map[uint64]uint64)
	}
	e.snapshotDemandByPeer[to] = max(e.snapshotDemandByPeer[to], e.currentConfigIndex(), metadata.GetIndex()+1)
	attempt := e.beginSnapshotDispatch(msg)
	if attempt.sequence != 0 || e.rawNode == nil {
		e.deferReadyDispatchReport(snapshotOutcome(msg, attempt))
	}
	return true
}

func (e *Engine) snapshotDispatchEligible(msg raftpb.Message, metadata *raftpb.SnapshotMetadata) bool {
	to := msg.GetTo()
	if metadata.GetIndex() < e.snapshotMemberSince[to] || !e.snapshotCanReachMember(metadata, to) {
		return false
	}
	if e.peerMVCCAuth == nil || !e.isLearnerNode[to] {
		return true
	}
	// A learner can still be waiting for its first snapshot, even if a
	// retained snapshot already covers its enrollment index.
	return eligibleFirstLearnerSnapshot(metadata, msg.GetFrom(), to, e.snapshotDemandByPeer[to])
}

func (e *Engine) hasSnapshotDemand(snapshotIndex uint64) bool {
	for id, index := range e.snapshotDemandByPeer {
		if index <= snapshotIndex {
			delete(e.snapshotDemandByPeer, id)
		}
	}
	return len(e.snapshotDemandByPeer) != 0
}

func (e *Engine) reloadLearnerSnapshotDemand() error {
	if e.rawNode == nil || !hasMVCCWALJournal(e.persist) {
		return nil
	}
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader {
		return nil
	}
	now := time.Now()
	if status.GetTerm() == e.learnerRequestTerm && now.Sub(e.learnerRequestRefresh) < time.Second {
		return nil
	}
	aware, ok := e.fsm.(raftengine.LearnerSnapshotConfigurationAware)
	if !ok {
		return nil
	}
	requests, err := aware.PendingLearnerSnapshots(context.Background())
	if err != nil {
		return errors.WithStack(err)
	}
	e.replaceLearnerSnapshotRequests(requests)
	e.recordLearnerSnapshotDemand(requests)
	e.learnerRequestTerm = status.GetTerm()
	e.learnerRequestRefresh = now
	return nil
}

func (e *Engine) replaceLearnerSnapshotRequests(requests []raftengine.LearnerSnapshotRequest) {
	for _, old := range e.learnerRequests {
		if slices.ContainsFunc(requests, func(next raftengine.LearnerSnapshotRequest) bool {
			return next.Peer == old.Peer && next.Participation == old.Participation
		}) {
			continue
		}
		delete(e.snapshotDemandByPeer, old.Peer)
		delete(e.learnerSnapshotSends, old.Peer)
	}
	e.learnerRequests = requests
}

func (e *Engine) recordLearnerSnapshotDemand(requests []raftengine.LearnerSnapshotRequest) {
	for _, request := range requests {
		if !e.isLearnerNode[request.Peer] {
			continue
		}
		if e.snapshotDemandByPeer == nil {
			e.snapshotDemandByPeer = make(map[uint64]uint64)
		}
		if e.snapshotMemberSince == nil {
			e.snapshotMemberSince = make(map[uint64]uint64)
		}
		e.snapshotDemandByPeer[request.Peer] = max(e.snapshotDemandByPeer[request.Peer], request.Minimum)
		e.snapshotMemberSince[request.Peer] = max(e.snapshotMemberSince[request.Peer], request.AddedIndex)
	}
}

type learnerSnapshotSend struct {
	term          uint64
	participation [32]byte
	time          time.Time
}

func (e *Engine) sendPendingLearnerSnapshots(available uint64) error {
	if e.rawNode == nil || len(e.learnerRequests) == 0 {
		return nil
	}
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader || status.GetTerm() != e.learnerRequestTerm {
		return nil
	}
	now := time.Now()
	for _, request := range e.learnerRequests {
		if !e.shouldSendLearnerSnapshot(request, available, status.GetTerm(), now) {
			continue
		}
		if err := e.requestLearnerSnapshot(request, status.GetTerm(), now); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) shouldSendLearnerSnapshot(request raftengine.LearnerSnapshotRequest, available, term uint64, now time.Time) bool {
	if request.Minimum > available || !e.isLearnerNode[request.Peer] || e.snapshotMemberSince[request.Peer] != request.AddedIndex {
		return false
	}
	sent := e.learnerSnapshotSends[request.Peer]
	return sent.term != term || sent.participation != request.Participation || now.Sub(sent.time) >= snapshotTransferRetryDelay
}

func (e *Engine) requestLearnerSnapshot(request raftengine.LearnerSnapshotRequest, term uint64, now time.Time) error {
	return e.withNative(context.Background(), nil, func() error {
		if !e.rawNode.RequestLearnerSnapshot(request.Peer, request.Minimum) {
			return nil
		}
		if e.learnerSnapshotSends == nil {
			e.learnerSnapshotSends = make(map[uint64]learnerSnapshotSend)
		}
		e.learnerSnapshotSends[request.Peer] = learnerSnapshotSend{term: term, participation: request.Participation, time: now}
		return nil
	})
}

func (e *Engine) snapshotCanReachMember(metadata *raftpb.SnapshotMetadata, to uint64) bool {
	conf := metadata.GetConfState()
	if e.requiresMVCCSnapshotRoutes() {
		if !validSnapshotPeerConfState(conf) {
			return false
		}
		if peers := e.retainedSnapshotPeers(metadata); len(peers) != 0 {
			return slices.ContainsFunc(peers, func(peer Peer) bool { return peer.NodeID == to })
		}
		if e.snapshotRosterNeedsCheckpoint(metadata) {
			return false
		}
	}
	found := false
	for _, members := range [][]uint64{conf.GetVoters(), conf.GetLearners(), conf.GetVotersOutgoing()} {
		for _, member := range members {
			if _, ok := e.peers[member]; !ok {
				// A fresh joiner's discovery inventory may omit removed peers.
				return false
			}
		}
		found = found || slices.Contains(members, to)
	}
	return found
}

const (
	catchUpSnapshotRetryDelay  = 5 * time.Second
	snapshotTransferRetryDelay = 2 * time.Second
	snapshotBytesPerSecond     = 128 << 20
	snapshotIOBurst            = 1 << 20
)

var errCatchUpSnapshotWrite = errors.New("catch-up snapshot payload write failed")

type limitedCatchUpSnapshot struct {
	Snapshot
	ctx     context.Context
	written int64
}

func (s *limitedCatchUpSnapshot) WriteTo(w io.Writer) (int64, error) {
	writer := &snapshotRateWriter{dst: w, ctx: s.ctx, limit: rate.NewLimiter(snapshotBytesPerSecond, snapshotIOBurst)}
	n, err := s.Snapshot.WriteTo(writer)
	s.written = n
	return n, errors.WithStack(err)
}

type snapshotRateWriter struct {
	dst   io.Writer
	ctx   context.Context
	limit *rate.Limiter
}

func (w *snapshotRateWriter) Write(p []byte) (int, error) {
	total := 0
	for len(p) != 0 {
		chunk := p[:min(len(p), snapshotIOBurst)]
		if err := w.limit.WaitN(w.ctx, len(chunk)); err != nil {
			return total, errors.WithStack(err)
		}
		n, err := w.dst.Write(chunk)
		total += n
		if err != nil {
			return total, errors.WithStack(err)
		}
		if n != len(chunk) {
			return total, io.ErrShortWrite
		}
		p = p[n:]
	}
	return total, nil
}

type snapshotRateReader struct {
	src   io.Reader
	ctx   context.Context
	limit *rate.Limiter
}

func (r snapshotRateReader) Read(p []byte) (int, error) {
	n, err := r.src.Read(p[:min(len(p), snapshotIOBurst)])
	if waitErr := r.limit.WaitN(r.ctx, n); waitErr != nil {
		return 0, errors.WithStack(waitErr)
	}
	if err == io.EOF {
		return n, io.EOF
	}
	return n, errors.WithStack(err)
}

func (e *Engine) cancelStaleSnapshotWork(state raftengine.State, term uint64) {
	if e.snapshotSendCancel != nil && (state != raftengine.StateLeader || e.snapshotTerm != term) {
		e.snapshotSendCancel()
		e.snapshotSendCancel = nil
	}
}

func (e *Engine) snapshotContextForTerm(term uint64) context.Context {
	if e.snapshotSendCancel == nil || e.snapshotTerm != term {
		if e.snapshotSendCancel != nil {
			e.snapshotSendCancel()
		}
		e.snapshotSendContext, e.snapshotSendCancel = context.WithCancel(e.dispatchCtx)
		e.snapshotTerm = term
	}
	return e.snapshotSendContext
}

// Reusing a snapshot from a previous incarnation can replay the recipient's
// own removal into a wiped node and shut it down before it applies its re-add.
func (e *Engine) recordSnapshotMemberChanges(index uint64, previous, current *raftpb.ConfState) {
	before := namespaceApplyMembers(confStateValue(previous))
	after := namespaceApplyMembers(confStateValue(current))
	e.pruneSnapshotMembers(after)
	for _, id := range after {
		if !slices.Contains(before, id) {
			if e.snapshotMemberSince == nil {
				e.snapshotMemberSince = make(map[uint64]uint64)
			}
			e.snapshotMemberSince[id] = index
		}
	}
}

func (e *Engine) pruneSnapshotMembers(after []uint64) {
	for id := range e.snapshotMemberSince {
		if !slices.Contains(after, id) {
			delete(e.snapshotMemberSince, id)
		}
	}
	for id := range e.snapshotDemandByPeer {
		if !slices.Contains(after, id) {
			delete(e.snapshotDemandByPeer, id)
		}
	}
	for id := range e.snapshotAttempts {
		if !slices.Contains(after, id) {
			delete(e.snapshotAttempts, id)
		}
	}
	for id := range e.learnerSnapshotSends {
		if !slices.Contains(after, id) {
			delete(e.learnerSnapshotSends, id)
		}
	}
}

type snapshotDispatchAttempt struct {
	sequence, term, index, memberSince uint64
}

func snapshotOutcome(msg raftpb.Message, attempt snapshotDispatchAttempt) dispatchReport {
	return dispatchReport{to: msg.GetTo(), msgType: raftpb.MsgSnap, attempt: attempt}
}

// beginSnapshotDispatch is on the RawNode owner. The immutable result identity
// travels with the queued request, including local failures before transport.
func (e *Engine) beginSnapshotDispatch(msg raftpb.Message) snapshotDispatchAttempt {
	if msg.GetType() != raftpb.MsgSnap || e.rawNode == nil {
		return snapshotDispatchAttempt{}
	}
	peer, index := msg.GetTo(), msg.GetSnapshot().GetMetadata().GetIndex()
	attempt := snapshotDispatchAttempt{term: msg.GetTerm(), index: index, memberSince: e.snapshotMemberSince[peer]}
	if !e.snapshotDispatchStillPending(peer, attempt) {
		return snapshotDispatchAttempt{}
	}
	previous := e.snapshotAttempts[peer]
	attempt.sequence = previous.sequence
	if attempt.sequence != 0 && attempt == previous {
		return snapshotDispatchAttempt{}
	}
	e.nextSnapshotAttempt++
	attempt.sequence = e.nextSnapshotAttempt
	if e.snapshotAttempts == nil {
		e.snapshotAttempts = make(map[uint64]snapshotDispatchAttempt)
	}
	e.snapshotAttempts[peer] = attempt
	return attempt
}

func (e *Engine) snapshotDispatchStillPending(peer uint64, attempt snapshotDispatchAttempt) bool {
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader || status.GetTerm() != attempt.term ||
		e.snapshotMemberSince[peer] != attempt.memberSince {
		return false
	}
	waiting := false
	e.rawNode.WithProgress(func(id uint64, _ etcdraft.ProgressType, progress tracker.Progress) {
		if id == peer {
			waiting = progress.State == tracker.StateSnapshot && progress.PendingSnapshot == attempt.index
		}
	})
	return waiting
}

func (e *Engine) consumeSnapshotDispatchAttempt(report dispatchReport) bool {
	if report.attempt.sequence == 0 || e.snapshotAttempts[report.to] != report.attempt {
		return false
	}
	delete(e.snapshotAttempts, report.to)
	return e.snapshotDispatchStillPending(report.to, report.attempt)
}

func snapshotTermContext(ctx, leadership context.Context) (context.Context, func()) {
	if leadership == nil {
		return ctx, func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(leadership, cancel)
	if leadership.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}
