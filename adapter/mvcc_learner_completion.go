package adapter

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func WithInternalMVCCLearnerCompletion(fsm raftengine.StateMachine) InternalOption {
	return func(i *Internal) {
		if authorizer, ok := fsm.(interface {
			PreflightMVCCLearnerCompletion(context.Context, raftengine.LearnerSnapshotCompletion) (uint64, error)
		}); ok {
			i.mvccLearnerCompletionVerifier = authorizer.PreflightMVCCLearnerCompletion
		}
	}
}

func (i *Internal) forwardMVCCLearnerCompletion(ctx context.Context, req *pb.ForwardAdminProposalRequest,
	proof raftengine.LearnerSnapshotCompletion,
) (*pb.ForwardAdminProposalResponse, error) {
	if i.mvccLearnerCompletionVerifier == nil || i.adminProposer == nil {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "MVCC learner completion is disabled"))
	}
	if !i.mvccLearnerCompletionMu.TryLock() {
		return nil, errors.WithStack(status.Error(codes.ResourceExhausted, "MVCC learner completion already in flight"))
	}
	defer i.mvccLearnerCompletionMu.Unlock()
	committed, err := i.mvccLearnerCompletionVerifier(ctx, proof)
	if err != nil {
		return nil, errors.WithStack(status.Error(codes.PermissionDenied, kv.ErrMVCCLearnerCompletion.Error()))
	}
	if committed != 0 {
		return &pb.ForwardAdminProposalResponse{CommitIndex: committed}, nil
	}
	result, err := i.adminProposer.ProposeAdmin(ctx, req.GetPayload())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return mvccLearnerCompletionResponse(result, proof.Request)
}

func mvccLearnerCompletionResponse(result *raftengine.ProposalResult, request raftengine.LearnerSnapshotRequest) (*pb.ForwardAdminProposalResponse, error) {
	if result != nil {
		if completed, ok := result.Response.(raftengine.LearnerSnapshotRequest); ok && completed == request {
			return &pb.ForwardAdminProposalResponse{CommitIndex: result.CommitIndex}, nil
		}
	}
	if err := forwardedAdminProposalResponseError(result); err != nil {
		return nil, err
	}
	return nil, errors.WithStack(kv.ErrMVCCLearnerCompletion)
}
