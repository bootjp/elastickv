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
	if previous != nil && previous.LearnerInstall != nil && previous.LearnerInstall.Request == request {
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
	return proof.Request.Peer == bound.Replica && proof.Request.Group == bound.Group &&
		proof.Request.Lineage == bound.Lineage && proof.Request.AddedIndex != 0 &&
		proof.Request.Participation != [32]byte{} && proof.Request.Minimum >= max(proof.Request.AddedIndex, g.Next.Activation.Index) &&
		proof.Index >= proof.Request.Minimum && proof.Index <= g.Next.Boundary.SnapshotIndex &&
		proof.Term != 0 && proof.Term <= g.Next.Boundary.SnapshotTerm &&
		proof.FSMGeneration != [16]byte{} && len(proof.Signature) == 0
}

// expectedLearnerInstall only creates a receipt for a participation already
// known to this replica before it opens the received snapshot. A fresh replica
// needs a separately provisioned waiting generation to establish that fact.
func (e *Engine) expectedLearnerInstall(ctx context.Context, snapshot *raftpb.Snapshot) (*raftengine.LearnerSnapshotRequest, error) {
	if !slices.Contains(snapshot.GetMetadata().GetConfState().GetLearners(), e.nodeID) {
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
	native, ok := e.persist.(*nativeRaftStorage)
	if !ok || native.mvccJournal == nil {
		return raftengine.LearnerSnapshotCompletion{}, false, nil
	}
	native.mu.Lock()
	journal := native.mvccJournal
	var proof raftengine.LearnerSnapshotCompletion
	if generation := journal.received; generation != nil && generation.LearnerInstall != nil &&
		generation.Next.Binding == journal.current.Binding && journal.current.Boundary.Commit >= generation.Next.Boundary.Commit &&
		e.AppliedIndex() >= generation.Next.Boundary.Commit {
		proof = *generation.LearnerInstall
	}
	native.mu.Unlock()
	aware, ok := e.fsm.(raftengine.LearnerSnapshotConfigurationAware)
	if !ok || proof.Index == 0 {
		return raftengine.LearnerSnapshotCompletion{}, false, nil
	}
	requests, err := aware.PendingLearnerSnapshots(ctx)
	if err != nil || !slices.Contains(requests, proof.Request) {
		return raftengine.LearnerSnapshotCompletion{}, false, err
	}
	return proof, true, nil
}
