package etcd

import (
	"context"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

const (
	learnerPromotionProbeTimeout  = time.Second
	learnerPromotionProbeInterval = 25 * time.Millisecond
)

type learnerPromotionObservation struct {
	peer          Peer
	term          uint64
	configuration uint64
	requiredIndex uint64
}

func (e *Engine) observeLearnerForPromotion(ctx context.Context, id string, prevIndex, minimum uint64) (learnerPromotionObservation, error) {
	view := e.Status()
	if view.State != raftengine.StateLeader {
		return learnerPromotionObservation{}, errors.WithStack(errNotLeader)
	}
	if prevIndex != 0 && prevIndex != view.ConfigurationIndex {
		return learnerPromotionObservation{}, errors.Wrapf(errConfigIndexMismatch, "got %d want %d", prevIndex, view.ConfigurationIndex)
	}
	peer, ok := e.peerForID(id)
	progress := view.PerPeer[peer.NodeID]
	if !ok || !progress.IsLearner {
		return learnerPromotionObservation{}, errors.Wrapf(errPromoteLearnerNotLearner, "id=%q", id)
	}
	minimum = learnerPromotionCut(view, minimum)
	if progress.Match < minimum || !progress.RecentActive {
		return learnerPromotionObservation{}, errors.Wrapf(errPromoteLearnerNotCaughtUp, "id=%q match=%d want>=%d", id, progress.Match, minimum)
	}
	if e.transport == nil {
		return learnerPromotionObservation{}, errors.Wrap(errPromoteLearnerNotCaughtUp, "learner status transport unavailable")
	}
	// Probe outside the Raft loop so a slow or disconnected learner cannot
	// hold up voters. Status is already available on older peers.
	probeCtx, cancel := context.WithTimeout(ctx, learnerPromotionProbeTimeout)
	defer cancel()
	if err := e.waitLearnerApplied(probeCtx, peer, view.Term, minimum); err != nil {
		return learnerPromotionObservation{}, err
	}
	return learnerPromotionObservation{peer: peer, term: view.Term, configuration: view.ConfigurationIndex, requiredIndex: minimum}, nil
}

func learnerPromotionCut(view raftengine.Status, requested uint64) uint64 {
	if requested == 0 {
		requested = view.CommitIndex
	}
	return max(requested, view.ConfigurationIndex)
}

func (e *Engine) waitLearnerApplied(ctx context.Context, peer Peer, term, minimum uint64) error {
	ticker := time.NewTicker(learnerPromotionProbeInterval)
	defer ticker.Stop()
	for {
		status, err := e.transport.learnerStatus(ctx, peer)
		if err != nil {
			return errors.Wrapf(errPromoteLearnerNotCaughtUp, "id=%q status: %v", peer.ID, err)
		}
		if status.GetTerm() == term && status.GetLeaderId() == e.localID && status.GetAppliedIndex() >= minimum {
			return nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return errors.Wrapf(errPromoteLearnerNotCaughtUp,
				"id=%q applied=%d want>=%d learner_term=%d leader_term=%d", peer.ID, status.GetAppliedIndex(), minimum, status.GetTerm(), term)
		}
	}
}

func (t *GRPCTransport) learnerStatus(ctx context.Context, peer Peer) (*pb.RaftAdminStatusResponse, error) {
	if _, err := t.clientForPeerContext(ctx, peer); err != nil {
		return nil, err
	}
	t.mu.RLock()
	conn := t.conns[peer.Address]
	t.mu.RUnlock()
	if conn == nil {
		return nil, errors.New("learner status connection unavailable")
	}
	result, err := pb.NewRaftAdminClient(conn).Status(ctx, &pb.RaftAdminStatusRequest{})
	return result, errors.WithStack(err)
}
