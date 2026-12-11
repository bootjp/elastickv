package etcd

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// ProtectedLearnerEnrollment exposes the exact committed join to the
// authorized AddLearner RPC, including peer generations for the waiting WAL.
func (e *Engine) ProtectedLearnerEnrollment(ctx context.Context, id string, index uint64) (raftengine.MVCCLearnerEnrollment, error) {
	var result raftengine.MVCCLearnerEnrollment
	configuration := e.currentConfigIndex()
	add, found, err := e.ReadProtectedLearnerAddForMember(ctx, raftengine.DeriveNodeID(id))
	if err != nil || !found || add.Entry.Index != index {
		return result, errors.Join(errMVCCPeerParticipation, err)
	}
	reader, ok := e.fsm.(interface {
		MVCCLearnerActivation(context.Context) (raftengine.AppliedEntryIdentity, error)
	})
	if !ok || e.peerMVCCAuth == nil {
		return result, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	activation, err := reader.MVCCLearnerActivation(ctx)
	if err != nil {
		return result, errors.WithStack(err)
	}
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return result, err
	}
	return makeProtectedLearnerEnrollment(view, configuration, add.Request, activation)
}

func makeProtectedLearnerEnrollment(view *mvccPeerParticipationView, configuration uint64, request raftengine.LearnerSnapshotRequest,
	activation raftengine.AppliedEntryIdentity,
) (raftengine.MVCCLearnerEnrollment, error) {
	if configuration != view.configuration || activation.Index == 0 || activation.Index >= request.AddedIndex ||
		view.members[request.Peer] != request {
		return raftengine.MVCCLearnerEnrollment{}, errors.WithStack(errMVCCPeerParticipation)
	}
	result := raftengine.MVCCLearnerEnrollment{Request: request, Activation: activation, SenderGenerations: make(map[uint64][32]byte)}
	for id, member := range view.members {
		if id != request.Peer {
			result.SenderGenerations[id] = member.Participation
		}
	}
	return result, nil
}
