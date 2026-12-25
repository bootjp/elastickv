package clusterbootstrap

import (
	"context"
	"sync"
	"time"

	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type bootstrapControlClientGroup struct {
	owner *peersession.Owner
	Local peersession.Node
	creds credentials.TransportCredentials
	peers map[string]peersession.Node
}

type bootstrapControlPeerKey struct {
	Group       uint64
	address     string
	migrationV4 bool
}

type bootstrapControlPeer struct {
	serial chan struct{}
	conn   *grpc.ClientConn
	handle *peersession.Handle
}

const ttlInlinePeerProbeTimeout = 5 * time.Second

// Connections/sessions are per group and peer, never borrowed from the public
// GRPCConnCache. No received hint publishes policy or readiness. A failed call
// is never automatically retried with a refreshed session or public transport.
type bootstrapControlClient struct {
	Domain *BootstrapDomain
	groups map[uint64]bootstrapControlClientGroup
	Ctx    context.Context
	Cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	Done   chan struct{}
	active sync.WaitGroup
	peers  map[bootstrapControlPeerKey]*bootstrapControlPeer
}

// Construct after all local Owners have registered, before installing hooks or
// starting receiver work. The parent owns Close and installs Invoke explicitly
// on ShardStore and the dedicated TSO routing option.
func newBootstrapControlClient(ctx context.Context, domain *BootstrapDomain, configs map[uint64]*BootstrapPeerConfig) (*bootstrapControlClient, error) {
	if ctx == nil || domain == nil || domain.Admission == nil || domain.StartupToken == "" || len(configs) == 0 {
		return nil, errors.New("startup control client requires configured local owners and admission")
	}
	domain.mu.Lock()
	owners := make(map[uint64]*peersession.Owner, len(domain.Owners))
	for id, owner := range domain.Owners {
		owners[id] = owner
	}
	domain.mu.Unlock()
	if len(owners) != len(configs) {
		return nil, errors.New("startup control client requires every protected group configuration")
	}
	groups := make(map[uint64]bootstrapControlClientGroup, len(configs))
	for id, config := range configs {
		group, err := newBootstrapControlClientGroup(owners[id], config, id, domain.StartupToken)
		if err != nil {
			return nil, err
		}
		groups[id] = group
	}
	lifetime, cancel := context.WithCancel(ctx)
	return &bootstrapControlClient{Domain: domain, groups: groups, Ctx: lifetime, Cancel: cancel,
		Done: make(chan struct{}), peers: make(map[bootstrapControlPeerKey]*bootstrapControlPeer)}, nil
}

func newBootstrapControlClientGroup(owner *peersession.Owner, config *BootstrapPeerConfig, group uint64, token string) (bootstrapControlClientGroup, error) {
	if owner == nil || config == nil || config.ClientTLS == nil || config.StartupToken != token {
		return bootstrapControlClientGroup{}, errors.New("startup control group lacks matching identity, TLS, or startup credential")
	}
	creds, err := owner.TransportCredentials(config.ClientTLS, false)
	if err != nil {
		return bootstrapControlClientGroup{}, errors.WithStack(err)
	}
	peers := make(map[string]peersession.Node)
	for _, node := range bootstrapSessionNodes(config, group) {
		if _, duplicate := peers[node.Address]; duplicate {
			return bootstrapControlClientGroup{}, errors.New("startup control group has duplicate peer addresses")
		}
		peers[node.Address] = node
	}
	return bootstrapControlClientGroup{owner: owner, Local: config.Local, creds: creds, peers: peers}, nil
}

func (c *bootstrapControlClient) Invoke(ctx context.Context, group uint64, address, method string, request, reply any) error {
	call, stop, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer stop()
	input, output, err := bootstrapControlProtoMessages(request, reply)
	if err != nil {
		return err
	}
	local, peer, err := c.target(group, address)
	if err != nil {
		return err
	}
	descriptor, kind, found := BootstrapStartupControlDescriptor(group, method)
	if !found || bootstrapControlOutgoingMetadataPresent(call) {
		return errors.WithStack(peersession.ErrDenied)
	}
	message, err := descriptor.BoundRequest(peersession.RequestBinding{Group: group, From: local.Local, To: peer}, input)
	if err != nil || !bootstrapOutgoingControlTraffic(message.Traffic) {
		// Activation is the separately owned LOCAL recovery worker, not a
		// standalone remote client manufacturing a policy from reply hints.
		return errors.WithStack(peersession.ErrDenied)
	}
	owned, finish, err := c.Domain.Admission.Enter(call, kind, group)
	if err != nil {
		return errors.WithStack(err)
	}
	pending := output.ProtoReflect().New().Interface()
	_, err = RunBootstrapStartupControl(owned, input, func(ctx context.Context, request any) (any, error) {
		return nil, c.invokePeer(ctx, group, address, method, request, pending, local, peer)
	}, finish)
	if err != nil {
		return err
	}
	proto.Reset(output)
	proto.Merge(output, pending)
	return nil
}

// ProbeTTLInlineCapability uses only the protected peer session. In particular,
// it never sends the startup-control credential or falls back to a public call.
func (c *bootstrapControlClient) ProbeTTLInlineCapability(ctx context.Context, group uint64, address string, req *pb.GetTTLInlineCapabilityRequest) (*pb.GetTTLInlineCapabilityResponse, error) {
	call, stop, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer stop()
	call, cancel := context.WithTimeout(call, ttlInlinePeerProbeTimeout)
	defer cancel()
	if bootstrapControlOutgoingMetadataPresent(call) || !bootstrapExactProto(req) {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	local, peer, err := c.target(group, address)
	if err != nil {
		return nil, err
	}
	input := proto.CloneOf(req)
	method := TTLInlinePeerMethod(group)
	message, err := method.BoundRequest(peersession.RequestBinding{Group: group, From: local.Local, To: peer}, input)
	if err != nil || message.Traffic != peersession.Probe {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	pending := new(pb.GetTTLInlineCapabilityResponse)
	if err := c.invokePeerSession(call, group, address, method.Name, input, pending, local, peer, false); err != nil {
		return nil, err
	}
	// Handle.Invoke has already checked the bound reply; copy it so no
	// transport-owned message can be exposed to the caller.
	return proto.CloneOf(pending), nil
}

func bootstrapOutgoingControlTraffic(traffic peersession.Traffic) bool {
	return traffic == peersession.Control || traffic == peersession.Registration || traffic == peersession.LearnerCompletion
}

func bootstrapControlProtoMessages(request, reply any) (proto.Message, proto.Message, error) {
	input, ok := request.(proto.Message)
	output, replyOK := reply.(proto.Message)
	if !ok || !replyOK || !input.ProtoReflect().IsValid() || !output.ProtoReflect().IsValid() {
		return nil, nil, errors.WithStack(peersession.ErrFormat)
	}
	return proto.Clone(input), output, nil
}

func bootstrapControlOutgoingMetadataPresent(ctx context.Context) bool {
	md, _ := metadata.FromOutgoingContext(ctx)
	for _, header := range []string{BootstrapControlHeader, "x-elastickv-peer-session", "x-elastickv-peer-proof"} {
		if _, present := md[header]; present {
			return true
		}
	}
	return false
}

func (c *bootstrapControlClient) target(group uint64, address string) (bootstrapControlClientGroup, peersession.Node, error) {
	local, ok := c.groups[group]
	peer, known := local.peers[address]
	if !ok || !known {
		return local, peer, errors.WithStack(peersession.ErrDenied)
	}
	projection, found := local.owner.GroupProjection(group)
	if found {
		for _, member := range projection.Configuration.Members {
			if member.ID == peer.Member && member.Address == peer.Address && member.PublicKeyDigest == peer.Key {
				return local, peer, nil
			}
		}
	}
	return local, peer, errors.WithStack(peersession.ErrDenied)
}

func (c *bootstrapControlClient) begin(parent context.Context) (context.Context, func(), error) {
	if parent == nil {
		return nil, nil, errors.WithStack(peersession.ErrDenied)
	}
	c.mu.Lock()
	if c.closed || c.Ctx.Err() != nil {
		c.mu.Unlock()
		return nil, nil, errors.WithStack(peersession.ErrClosed)
	}
	c.active.Add(1)
	c.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	stop := context.AfterFunc(c.Ctx, func() { cancel(); close(done) })
	return ctx, func() {
		if !stop() {
			<-done
		}
		cancel()
		c.active.Done()
	}, nil
}

func (c *bootstrapControlClient) invokePeer(ctx context.Context, group uint64, address, method string, request, reply any, local bootstrapControlClientGroup, remote peersession.Node) error {
	return c.invokePeerSession(ctx, group, address, method, request, reply, local, remote, true)
}

func (c *bootstrapControlClient) invokePeerSession(ctx context.Context, group uint64, address, method string, request, reply any, local bootstrapControlClientGroup, remote peersession.Node, startupControl bool) error {
	_, err := c.invokePeerSessionWithLifetime(ctx, group, address, method, request, reply, local, remote, startupControl)
	return err
}

func (c *bootstrapControlClient) invokePeerSessionWithLifetime(ctx context.Context, group uint64, address, method string, request, reply any, local bootstrapControlClientGroup, remote peersession.Node, startupControl bool, options ...grpc.CallOption) (<-chan struct{}, error) {
	c.mu.Lock()
	key := bootstrapControlPeerKey{Group: group, address: address, migrationV4: migrationV4SessionMethod(method)}
	peer := c.peers[key]
	if peer == nil {
		peer = &bootstrapControlPeer{serial: make(chan struct{}, 1)}
		c.peers[key] = peer
	}
	c.mu.Unlock()
	select {
	case peer.serial <- struct{}{}:
		defer func() { <-peer.serial }()
	case <-ctx.Done():
		return nil, errors.WithStack(ctx.Err())
	}
	if err := peer.connect(ctx, group, address, local, remote); err != nil {
		peer.close()
		return nil, err
	}
	if startupControl {
		if err := c.Domain.Admission.ValidateResult(ctx); err != nil {
			peer.close()
			return nil, errors.WithStack(err)
		}
	}
	if startupControl {
		options = append(options, grpc.PerRPCCredentials(bootstrapControlCredential{method: method, value: c.Domain.StartupToken}))
	}
	err := peer.handle.Invoke(ctx, peer.conn, method, request, reply, options...)
	if err != nil {
		peer.close()
		return nil, errors.WithStack(err)
	}
	return peer.handle.Done(), nil
}

func (p *bootstrapControlPeer) connect(ctx context.Context, group uint64, address string, local bootstrapControlClientGroup, remote peersession.Node) error {
	if p.handle != nil {
		select {
		case <-p.handle.Done():
			// No RPC has been sent. Reconnect under the caller's existing
			// admission and deadline before using the new handle.
			p.close()
		default:
			return nil
		}
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(local.creds.Clone()), internalutil.GRPCCallOptions())
	if err != nil {
		return errors.WithStack(err)
	}
	p.conn = conn
	p.handle, err = local.owner.Handshake(ctx, conn, group, remote)
	return errors.WithStack(err)
}

func (p *bootstrapControlPeer) close() {
	if p.handle != nil {
		p.handle.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.handle, p.conn = nil, nil
}

func (c *bootstrapControlClient) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		<-c.Done
		return
	}
	c.closed = true
	c.Cancel()
	c.mu.Unlock()
	c.active.Wait()
	for _, peer := range c.peers {
		peer.close()
	}
	close(c.Done)
}

type bootstrapControlCredential struct {
	method string
	value  string
}

func (bootstrapControlCredential) RequireTransportSecurity() bool { return true }

func (c bootstrapControlCredential) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	info, ok := credentials.RequestInfoFromContext(ctx)
	if !ok || info.Method != c.method || c.value == "" {
		return nil, errors.WithStack(peersession.ErrDenied)
	}
	return map[string]string{BootstrapControlHeader: c.value}, nil
}
