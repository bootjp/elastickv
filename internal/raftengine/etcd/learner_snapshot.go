package etcd

import (
	"context"
	"io"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/time/rate"
)

// etcd/raft refuses to install a snapshot whose ConfState excludes the
// recipient. Finish that send attempt locally and let Raft retry after the
// regular snapshot worker publishes a prefix containing the new member.
func (e *Engine) deferSnapshotForNewMember(msg raftpb.Message) bool {
	if msg.GetType() != raftpb.MsgSnap || e.snapshotReqCh == nil {
		return false
	}
	metadata := msg.GetSnapshot().GetMetadata()
	to := msg.GetTo()
	if _, ok := e.peers[to]; !ok {
		return false
	}
	if metadata.GetIndex() >= e.snapshotMemberSince[to] && e.snapshotCanReachMember(metadata.GetConfState(), to) {
		return false
	}
	if e.snapshotDemandByPeer == nil {
		e.snapshotDemandByPeer = make(map[uint64]uint64)
	}
	e.snapshotDemandByPeer[to] = max(e.snapshotDemandByPeer[to], e.currentConfigIndex())
	e.deferReadyDispatchReport(dispatchReport{to: to, msgType: raftpb.MsgSnap})
	return true
}

func (e *Engine) hasSnapshotDemand(snapshotIndex uint64) bool {
	for id, index := range e.snapshotDemandByPeer {
		if index <= snapshotIndex {
			delete(e.snapshotDemandByPeer, id)
		}
	}
	return len(e.snapshotDemandByPeer) != 0
}

func (e *Engine) snapshotCanReachMember(conf *raftpb.ConfState, to uint64) bool {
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
	for _, id := range after {
		if !slices.Contains(before, id) {
			if e.snapshotMemberSince == nil {
				e.snapshotMemberSince = make(map[uint64]uint64)
			}
			e.snapshotMemberSince[id] = index
		}
	}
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
