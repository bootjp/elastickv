package clusterbootstrap

import (
	"context"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const LearnerControllerHeader = "x-elastickv-learner-controller-token"

func handleProtectedLearnerController(ctx context.Context, token string, method string, request any, handler grpc.UnaryHandler) (any, bool, error) {
	if method != pb.RaftAdmin_AddLearner_FullMethodName {
		return nil, false, nil
	}
	req, ok := request.(*pb.RaftAdminAddLearnerRequest)
	if !ok || req.GetId() == "" || req.GetAddress() == "" {
		return nil, true, errors.WithStack(status.Error(codes.InvalidArgument, "id and address are required"))
	}
	if !protectedLearnerControllerAuthenticated(ctx, token) {
		return nil, true, errors.WithStack(status.Error(codes.PermissionDenied, "protected learner controller requires mTLS and its dedicated token"))
	}
	owned := raftengine.WithProtectedLearnerControllerRequest(ctx, req.GetId(), req.GetAddress(), req.GetPreviousIndex())
	reply, err := handler(owned, request)
	return reply, true, errors.WithStack(err)
}

func protectedLearnerCandidate(config *BootstrapPeerConfig, nodes map[uint64]peersession.Node) etcd.ProtectedLearnerCandidate {
	return func(ctx context.Context, id, address string, previous uint64) (raftbootstrap.Member, error) {
		nodeID := etcd.DeriveNodeID(id)
		node, pinned := nodes[nodeID]
		method, _ := grpc.Method(ctx)
		if method != pb.RaftAdmin_AddLearner_FullMethodName || !protectedLearnerControllerAuthenticated(ctx, config.LearnerControllerToken) ||
			!raftengine.MatchesProtectedLearnerControllerRequest(ctx, id, address, previous) ||
			!pinned || node.Cluster != config.Local.Cluster || node.Member == config.Local.Member ||
			node.Member != nodeID || node.Address != address {
			return raftbootstrap.Member{}, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
		}
		return raftbootstrap.Member{ID: node.Member, Address: node.Address, PublicKeyDigest: node.Key}, nil
	}
}

func protectedLearnerControllerAuthenticated(ctx context.Context, token string) bool {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return false
	}
	auth, ok := p.AuthInfo.(*peersession.ServerAuthInfo)
	return ok && len(auth.State.VerifiedChains) != 0 && bootstrapTokenMatches(ctx, LearnerControllerHeader, token)
}
