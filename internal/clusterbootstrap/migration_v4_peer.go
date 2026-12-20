package clusterbootstrap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"slices"
	"sort"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// MigrationV4PeerMethod is private to activated peers in the listener's group.
// The handler also requires the catalog leader and resolves the participant role.
func MigrationV4PeerMethod(group uint64) peersession.Method {
	return peersession.Method{
		Name: pb.MigrationV4Peer_RunParticipantStep_FullMethodName,
		BoundRequest: func(binding peersession.RequestBinding, body any) (peersession.Message, error) {
			req, ok := body.(*pb.MigrationV4ParticipantStepRequest)
			if !ok || binding.Group != group || binding.From.Member == binding.To.Member {
				return peersession.Message{}, peersession.ErrFormat
			}
			digest, err := MigrationV4StepDigest(req)
			if err != nil {
				return peersession.Message{}, err
			}
			message := bootstrapControlMessage(binding)
			message.Declaration = digest
			return message, nil
		},
		Reply: func(request peersession.Message, body any) (peersession.Message, error) {
			reply, ok := body.(*pb.MigrationV4ParticipantStepResponse)
			if !ok || !bootstrapExactProto(reply) || len(reply.GetApplied()) > raftbootstrap.MaxFileSize ||
				!bytes.Equal(reply.GetRequestDigest(), request.Declaration[:]) || !validV4StepReply(reply) {
				return peersession.Message{}, peersession.ErrFormat
			}
			return bootstrapControlReply(request), nil
		},
	}
}

func validV4StepReply(reply *pb.MigrationV4ParticipantStepResponse) bool {
	switch reply.GetRejection() {
	case pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_NONE:
		return len(reply.GetApplied()) != 0
	case pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_CAPACITY,
		pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_WATERMARK_EXCEEDED:
		return len(reply.GetApplied()) == 0
	default:
		return false
	}
}

func MigrationV4StepDigest(req *pb.MigrationV4ParticipantStepRequest) ([32]byte, error) {
	if !bootstrapExactProto(req) || req.GetParticipantGroupId() == 0 || len(req.GetParameters()) > raftbootstrap.MaxFileSize {
		return [32]byte{}, peersession.ErrFormat
	}
	if !validV4StepScope(req) {
		return [32]byte{}, peersession.ErrFormat
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

func validV4StepScope(req *pb.MigrationV4ParticipantStepRequest) bool {
	step := req.GetStep()
	if step == pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_CHECK_LEADER {
		return req.GetJobId() == 0 && len(req.GetReservationDigest()) == 0 && len(req.GetParameters()) == 0
	}
	return step >= pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_HOLD_HISTORY &&
		step <= pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_READ_SOURCE_SEALS &&
		req.GetJobId() != 0 && req.GetJobId() <= store.MaxV4JobID && len(req.GetReservationDigest()) == sha256.Size
}

// MigrationV4CatalogPeerAddresses returns only provisioned destinations.
// Session setup rechecks each destination against the live configuration.
func (n *BootstrapNetwork) MigrationV4CatalogPeerAddresses(group uint64) []string {
	if n == nil || n.Control == nil {
		return nil
	}
	local, found := n.Control.groups[group]
	if !found {
		return nil
	}
	projection, found := local.owner.GroupProjection(group)
	if !found {
		return nil
	}
	out := make([]string, 0, len(projection.Configuration.State.Voters))
	for address, peer := range local.peers {
		if peer == local.Local || !slices.Contains(projection.Configuration.State.Voters, peer.Member) {
			continue
		}
		if _, _, err := n.Control.target(group, address); err == nil {
			out = append(out, address)
		}
	}
	sort.Strings(out)
	return out
}

func (c *bootstrapControlClient) RunMigrationV4ParticipantStep(ctx context.Context, group uint64, address string,
	req *pb.MigrationV4ParticipantStepRequest,
) (*pb.MigrationV4ParticipantStepResponse, error) {
	call, stop, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer stop()
	if bootstrapControlOutgoingMetadataPresent(call) {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	input := proto.CloneOf(req)
	if _, err := MigrationV4StepDigest(input); err != nil {
		return nil, err
	}
	local, peer, err := c.target(group, address)
	if err != nil {
		return nil, err
	}
	reply := new(pb.MigrationV4ParticipantStepResponse)
	if err := c.invokePeerSession(call, group, address, pb.MigrationV4Peer_RunParticipantStep_FullMethodName,
		input, reply, local, peer, false); err != nil {
		return nil, err
	}
	return reply, nil
}

// MigrationV4TransferPeerMethods admits only the immutable transfer protocol.
// The receiver still resolves every payload against the source's applied state.
func MigrationV4TransferPeerMethods(group uint64) []peersession.Method {
	return []peersession.Method{
		v4TransferPeerMethod[*pb.MigrationV4AuthenticatedHeader, *pb.MigrationV4HeaderAck](group, pb.MigrationV4_OpenJob_FullMethodName),
		v4TransferPeerMethod[*pb.MigrationV4Page, *pb.MigrationV4PageAck](group, pb.MigrationV4_StagePage_FullMethodName),
		v4TransferPeerMethod[*pb.MigrationV4Seal, *pb.MigrationV4SealAck](group, pb.MigrationV4_SealBracket_FullMethodName),
	}
}

func v4TransferPeerMethod[Request, Reply proto.Message](group uint64, name string) peersession.Method {
	return peersession.Method{
		Name: name,
		BoundRequest: func(binding peersession.RequestBinding, body any) (peersession.Message, error) {
			req, ok := body.(Request)
			if !ok || !bootstrapExactProto(req) || binding.Group != group || binding.From.Member == binding.To.Member {
				return peersession.Message{}, peersession.ErrFormat
			}
			raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
			if err != nil || len(raw) > raftbootstrap.MaxFileSize {
				return peersession.Message{}, peersession.ErrFormat
			}
			message := bootstrapControlMessage(binding)
			message.Declaration = sha256.Sum256(raw)
			return message, nil
		},
		Reply: func(request peersession.Message, body any) (peersession.Message, error) {
			reply, ok := body.(Reply)
			if !ok || !bootstrapExactProto(reply) {
				return peersession.Message{}, peersession.ErrFormat
			}
			return bootstrapControlReply(request), nil
		},
	}
}

func (c *bootstrapControlClient) InvokeMigrationV4Transfer(ctx context.Context, group uint64, address, method string,
	req, reply any, options ...grpc.CallOption,
) error {
	switch method {
	case pb.MigrationV4_OpenJob_FullMethodName, pb.MigrationV4_StagePage_FullMethodName, pb.MigrationV4_SealBracket_FullMethodName:
	default:
		return errors.WithStack(peersession.ErrDenied)
	}
	call, stop, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer stop()
	if bootstrapControlOutgoingMetadataPresent(call) {
		return errors.WithStack(peersession.ErrDenied)
	}
	local, peer, err := c.target(group, address)
	if err != nil {
		return err
	}
	_, err = c.invokePeerSessionWithLifetime(call, group, address, method, req, reply, local, peer, false, options...)
	return err
}

// Migration traffic probes multiple potential leaders. An unsuccessful probe
// retires only that migration session, leaving CAS proof lifetimes intact.
func migrationV4SessionMethod(method string) bool {
	switch method {
	case pb.MigrationV4Peer_RunParticipantStep_FullMethodName, pb.Internal_ProbeMigrationState_FullMethodName,
		pb.MigrationV4_OpenJob_FullMethodName, pb.MigrationV4_StagePage_FullMethodName, pb.MigrationV4_SealBracket_FullMethodName:
		return true
	default:
		return false
	}
}

// AuthorizeMigrationV4CatalogPeer returns the authenticated catalog member
// and a recheck for use immediately before the handler releases its result.
func AuthorizeMigrationV4CatalogPeer(ctx context.Context, group uint64) (uint64, func() error, error) {
	receipt := peersession.CapturedReceipt(ctx)
	if receipt == nil || receipt.Message().Traffic != peersession.Control || receipt.Message().Group != group {
		return 0, nil, errors.WithStack(peersession.ErrDenied)
	}
	if err := receipt.Check(ctx); err != nil {
		return 0, nil, errors.WithStack(err)
	}
	return receipt.Message().From, func() error { return errors.WithStack(receipt.Check(ctx)) }, nil
}

// RetryMigrationV4Peer allows discovery to continue after a candidate becomes
// unavailable or leaves the current peer session configuration.
func RetryMigrationV4Peer(err error) bool {
	code := status.Code(err)
	return code == codes.DeadlineExceeded || code == codes.Unavailable || code == codes.Unimplemented ||
		errors.IsAny(err, peersession.ErrDenied, peersession.ErrClosed)
}
