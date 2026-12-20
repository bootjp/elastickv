package clusterbootstrap

import (
	"context"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// MigrationHistoryPeerMethod binds protected retention probes on the shared migration RPC.
func MigrationHistoryPeerMethod(group uint64) peersession.Method {
	return peersession.Method{
		Name: pb.Internal_ProbeMigrationState_FullMethodName, AllowPublic: true,
		BoundRequest: func(binding peersession.RequestBinding, body any) (peersession.Message, error) {
			req, ok := body.(*pb.ProbeMigrationStateRequest)
			if !ok || binding.Group != group || binding.From.Member == binding.To.Member {
				return peersession.Message{}, peersession.ErrFormat
			}
			_, digest, err := kv.MigrationV4HistoryProbe(req, group)
			if err != nil {
				return peersession.Message{}, peersession.ErrFormat
			}
			return peersession.Message{Group: group, From: binding.From.Member, To: binding.To.Member,
				Traffic: peersession.Probe, Declaration: digest}, nil
		},
		Reply: migrationHistoryPeerReply,
	}
}

func migrationHistoryPeerReply(request peersession.Message, body any) (peersession.Message, error) {
	reply, ok := body.(*pb.ProbeMigrationStateResponse)
	if !ok || !bootstrapExactProto(reply) || !reply.GetReady() || reply.GetMvccHistoryReplica() != request.To ||
		reply.GetAppliedConfigurationIndex() == 0 || reply.GetMvccHistoryPrepareIndex() <= reply.GetAppliedConfigurationIndex() {
		return peersession.Message{}, peersession.ErrFormat
	}
	return bootstrapControlReply(request), nil
}

func (c *bootstrapControlClient) ProbeMigrationHistory(ctx context.Context, group uint64, address, token string,
	req *pb.ProbeMigrationStateRequest,
) (*pb.ProbeMigrationStateResponse, error) {
	call, stop, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer stop()
	if bootstrapControlOutgoingMetadataPresent(call) || token == "" {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	return c.invokeMigrationHistoryProbe(call, group, address, token, req)
}

func (c *bootstrapControlClient) invokeMigrationHistoryProbe(ctx context.Context, group uint64, address, token string,
	req *pb.ProbeMigrationStateRequest,
) (*pb.ProbeMigrationStateResponse, error) {
	local, peer, err := c.target(group, address)
	if err != nil {
		return nil, err
	}
	input := proto.CloneOf(req)
	hold, _, err := kv.MigrationV4HistoryProbe(input, group)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	method := MigrationHistoryPeerMethod(group)
	if _, err := method.BoundRequest(peersession.RequestBinding{Group: group, From: local.Local, To: peer}, input); err != nil {
		return nil, errors.WithStack(err)
	}
	headers, _ := metadata.FromOutgoingContext(ctx)
	headers = headers.Copy()
	headers.Set("authorization", "Bearer "+token)
	ctx = metadata.NewOutgoingContext(ctx, headers)
	reply := new(pb.ProbeMigrationStateResponse)
	if err := c.invokePeerSession(ctx, group, address, method.Name, input, reply, local, peer, false); err != nil {
		return nil, err
	}
	if reply.GetAppliedConfigurationIndex() != hold.ConfigurationIndex || reply.GetMvccHistoryPrepareIndex() != hold.PrepareIndex {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	return proto.CloneOf(reply), nil
}
