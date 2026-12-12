package etcd

import (
	"context"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

func (g mvccSnapshotGeneration) learnerInstallFor(request raftengine.LearnerSnapshotRequest,
	previous *mvccSnapshotGeneration,
) *raftengine.LearnerSnapshotCompletion {
	if previous != nil && previous.Next.Binding == g.Previous.Binding &&
		previous.LearnerInstall != nil && previous.LearnerInstall.Request == request {
		return previous.LearnerInstall
	}
	return &raftengine.LearnerSnapshotCompletion{
		Request: request, Index: g.Next.Boundary.SnapshotIndex, Term: g.Next.Boundary.SnapshotTerm,
		FSMGeneration: g.Next.Binding.Generation,
	}
}

func (g mvccSnapshotGeneration) validLearnerInstall() bool {
	proof := g.LearnerInstall
	bound := g.Next.Binding
	return matchesLearnerInstallRequest(proof.Request, bound, g.Next.Activation.Index) &&
		proof.Index >= proof.Request.Minimum && proof.Index <= g.Next.Boundary.SnapshotIndex &&
		proof.Term != 0 && proof.Term <= g.Next.Boundary.SnapshotTerm &&
		proof.FSMGeneration != [16]byte{} && len(proof.Signature) == 0
}

func matchesLearnerInstallRequest(request raftengine.LearnerSnapshotRequest, bound mvccWALRecoveryBinding, activation uint64) bool {
	return request.Peer == bound.Replica && request.Group == bound.Group && request.Lineage == bound.Lineage &&
		request.AddedIndex != 0 && request.Participation != [32]byte{} &&
		request.Minimum >= max(request.AddedIndex, activation)
}

// A continuation uses the committed local participation, which outlives the
// pending request and a promotion. A first install requires a learner request
// already known to this replica before opening the snapshot.
func (e *Engine) expectedLearnerInstall(ctx context.Context, snapshot *raftpb.Snapshot,
	changes receivedSnapshotChanges,
) (*raftengine.LearnerSnapshotRequest, error) {
	conf := snapshot.GetMetadata().GetConfState()
	if !slices.Contains(namespaceApplyMembers(confStateValue(conf)), e.nodeID) {
		return nil, nil
	}
	// A committed removal ends the participation even if a later entry in
	// the same Ready adds this ID back.
	for _, change := range changes {
		if !slices.Contains(namespaceApplyMembers(confStateValue(change.State)), e.nodeID) {
			return nil, nil
		}
	}
	if proof := e.durableLearnerInstall(); proof.Index != 0 {
		same, err := hasMVCCLearnerParticipation(ctx, e.fsm, proof.Request)
		if err != nil {
			return nil, err
		}
		if same {
			return &proof.Request, nil
		}
	}
	return e.initialLearnerInstall(ctx, snapshot)
}

func (e *Engine) initialLearnerInstall(ctx context.Context, snapshot *raftpb.Snapshot) (*raftengine.LearnerSnapshotRequest, error) {
	conf := snapshot.GetMetadata().GetConfState()
	if !slices.Contains(conf.GetLearners(), e.nodeID) {
		return nil, nil
	}
	if waiting := e.awaitingMVCCLearner.Load(); waiting != nil && snapshotIndex(snapshot) >= waiting.request.Minimum {
		return &waiting.request, nil
	}
	aware, ok := e.fsm.(raftengine.LearnerSnapshotConfigurationAware)
	if !ok {
		return nil, nil
	}
	requests, err := aware.PendingLearnerSnapshots(ctx)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	for _, request := range requests {
		if request.Peer == e.nodeID && request.AddedIndex != 0 && snapshotIndex(snapshot) >= request.Minimum {
			return &request, nil
		}
	}
	return nil, nil
}

func hasMVCCLearnerParticipation(ctx context.Context, fsm StateMachine, request raftengine.LearnerSnapshotRequest) (bool, error) {
	aware, ok := fsm.(interface {
		MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error)
	})
	if !ok {
		return false, errors.New("FSM does not expose committed MVCC participations")
	}
	requests, err := aware.MVCCPeerParticipations(ctx)
	return err == nil && slices.Contains(requests, request), errors.WithStack(err)
}

func verifyReceivedLearnerParticipation(fsm StateMachine, request *raftengine.LearnerSnapshotRequest) error {
	if request == nil {
		return nil
	}
	same, err := hasMVCCLearnerParticipation(context.Background(), fsm, *request)
	if err != nil {
		return err
	}
	if !same {
		return errors.New("received snapshot candidate does not contain the expected MVCC learner participation")
	}
	return nil
}

// PendingMVCCLearnerInstall is exposed only after the authenticated WAL and
// FSM exchange has completed. The signing worker also verifies that the
// replicated request is still outstanding in this participation.
func (e *Engine) PendingMVCCLearnerInstall(ctx context.Context) (raftengine.LearnerSnapshotCompletion, bool, error) {
	if err := ctx.Err(); err != nil {
		return raftengine.LearnerSnapshotCompletion{}, false, errors.WithStack(err)
	}
	select {
	case <-e.doneCh:
		return raftengine.LearnerSnapshotCompletion{}, false, nil
	default:
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if e.snapshotRestoring.Load() || e.snapshotTransition.Load() {
		return raftengine.LearnerSnapshotCompletion{}, false, nil
	}
	proof := e.durableLearnerInstall()
	aware, ok := e.fsm.(raftengine.LearnerSnapshotConfigurationAware)
	if !ok || proof.Index == 0 {
		return raftengine.LearnerSnapshotCompletion{}, false, nil
	}
	requests, err := aware.PendingLearnerSnapshots(ctx)
	if err != nil || !slices.Contains(requests, proof.Request) {
		return raftengine.LearnerSnapshotCompletion{}, false, errors.WithStack(err)
	}
	return proof, true, nil
}

func (e *Engine) durableLearnerInstall() raftengine.LearnerSnapshotCompletion {
	return e.durableLearnerInstallAt(e.AppliedIndex())
}

func (e *Engine) durableLearnerInstallAt(applied uint64) raftengine.LearnerSnapshotCompletion {
	native, ok := e.persist.(*nativeRaftStorage)
	if !ok || native.mvccJournal == nil {
		return raftengine.LearnerSnapshotCompletion{}
	}
	native.mu.Lock()
	journal := native.mvccJournal
	var proof raftengine.LearnerSnapshotCompletion
	if generation := journal.received; generation != nil && generation.LearnerInstall != nil &&
		generation.Next.Binding == journal.current.Binding && journal.current.Boundary.Commit >= generation.Next.Boundary.Commit &&
		applied >= generation.Next.Boundary.Commit {
		proof = *generation.LearnerInstall
	}
	native.mu.Unlock()
	return proof
}
