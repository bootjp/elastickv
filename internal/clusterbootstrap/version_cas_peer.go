package clusterbootstrap

import (
	"context"

	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

// BootstrapPeerProbeMethods lists the private capability probes exposed by
// every protected group listener.
func BootstrapPeerProbeMethods(group uint64) []peersession.Method {
	return []peersession.Method{TTLInlinePeerMethod(group), versionCASStatusPeerMethod(group)}
}

// versionCASStatusPeerMethod keeps ordinary Raft status available while binding CAS admission to the
// protected group membership and the exact session carrying the response.
func versionCASStatusPeerMethod(group uint64) peersession.Method {
	return peersession.Method{
		Name: pb.RaftAdmin_Status_FullMethodName, AllowPublic: true,
		BoundRequest: func(binding peersession.RequestBinding, body any) (peersession.Message, error) {
			req, ok := body.(*pb.RaftAdminStatusRequest)
			if !ok || !bootstrapExactProto(req) || binding.Group != group {
				return peersession.Message{}, peersession.ErrFormat
			}
			message := bootstrapControlMessage(binding)
			message.Traffic = peersession.Probe
			return message, nil
		},
		Reply: func(request peersession.Message, body any) (peersession.Message, error) {
			reply, ok := body.(*pb.RaftAdminStatusResponse)
			if !ok || !bootstrapExactProto(reply) || reply.GetTerm() == 0 || reply.GetConfigurationIndex() == 0 {
				return peersession.Message{}, peersession.ErrFormat
			}
			return bootstrapControlReply(request), nil
		},
	}
}

func (c *bootstrapControlClient) ProbeVersionCASStatus(ctx context.Context, group uint64, address string, member uint64,
) (*pb.RaftAdminStatusResponse, <-chan struct{}, error) {
	call, stop, err := c.begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer stop()
	if bootstrapControlOutgoingMetadataPresent(call) {
		return nil, nil, errors.WithStack(peersession.ErrDenied)
	}
	local, peer, err := c.target(group, address)
	if err != nil || peer.Member != member {
		return nil, nil, errors.Join(peersession.ErrDenied, err)
	}
	reply := new(pb.RaftAdminStatusResponse)
	done, err := c.invokePeerSessionWithLifetime(call, group, address, pb.RaftAdmin_Status_FullMethodName,
		&pb.RaftAdminStatusRequest{}, reply, local, peer, false)
	if err != nil {
		return nil, nil, err
	}
	return reply, done, nil
}
