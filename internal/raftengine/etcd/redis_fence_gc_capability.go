package etcd

import (
	"context"
	"crypto/rand"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const redisFenceGCProbeNonceBytes = 32

var errRedisFenceGCCapabilityUnconfirmed = errors.New("Redis fence GC capability is unconfirmed")

func (t *GRPCTransport) setRedisFenceGCObserver(observer func(*pb.EtcdRaftRedisFenceGCProbe) bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.redisFenceGCObserver = observer
}

func (t *GRPCTransport) ObserveRedisFenceGC(_ context.Context, request *pb.EtcdRaftRedisFenceGCProbe) (*pb.EtcdRaftRedisFenceGCProbe, error) {
	if len(request.GetNonce()) != redisFenceGCProbeNonceBytes {
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "invalid Redis fence GC challenge"))
	}
	t.mu.RLock()
	observer := t.redisFenceGCObserver
	t.mu.RUnlock()
	if observer == nil || !observer(request) {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "Redis fence GC capability unavailable"))
	}
	return proto.CloneOf(request), nil
}

func (e *Engine) redisFenceGCProtocol() uint32 {
	reporter, ok := e.fsm.(interface{ RedisFenceGCProtocolVersion() uint32 })
	if !ok {
		return 0
	}
	return reporter.RedisFenceGCProtocolVersion()
}

func (e *Engine) observeRedisFenceGC(request *pb.EtcdRaftRedisFenceGCProbe) bool {
	view := e.Status()
	return redisFenceGCProtocolMatches(e.redisFenceGCProtocol(), request.GetProtocol()) &&
		request.GetGroupId() == e.groupID && request.GetMemberId() == e.nodeID &&
		request.GetTerm() == view.Term && request.GetConfigurationIndex() == view.ConfigurationIndex &&
		view.AppliedIndex >= view.ConfigurationIndex && !view.PendingConfChange &&
		(view.State == raftengine.StateLeader || view.State == raftengine.StateFollower)
}

func redisFenceGCProtocolMatches(local, requested uint32) bool {
	return local != 0 && (requested == local ||
		(local == raftengine.RedisTxnCleanupProtocolVersion && requested == raftengine.LegacyFenceProtectionProtocolVersion))
}

// VerifyRedisFenceGC obtains fresh confirmations for every applied member,
// including learners. An old binary returns Unimplemented. A silent or
// differently addressed replica is indistinguishable from an unsupported one.
func (e *Engine) VerifyRedisFenceGC(ctx context.Context, term uint64) (uint64, error) {
	return e.verifyRedisFenceGC(ctx, term, true)
}

// VerifyRedisFenceGCReplicas runs the same check on a follower before
// replica-local physical reclamation. It cannot authorize proposals.
func (e *Engine) VerifyRedisFenceGCReplicas(ctx context.Context, term uint64) (uint64, error) {
	return e.verifyRedisFenceGC(ctx, term, false)
}

func (e *Engine) verifyRedisFenceGC(ctx context.Context, term uint64, requireLeader bool) (uint64, error) {
	protocol := e.redisFenceGCProtocol()
	if protocol == raftengine.RedisTxnCleanupProtocolVersion {
		protocol = raftengine.LegacyFenceProtectionProtocolVersion
	}
	return e.verifyInternalRecordProtocol(ctx, term, requireLeader, protocol)
}

func (e *Engine) VerifyRedisTxnCleanup(ctx context.Context, term uint64) (uint64, error) {
	if e.redisFenceGCProtocol() != raftengine.RedisTxnCleanupProtocolVersion {
		return 0, errors.WithStack(errRedisFenceGCCapabilityUnconfirmed)
	}
	return e.verifyInternalRecordProtocol(ctx, term, true, raftengine.RedisTxnCleanupProtocolVersion)
}

func (e *Engine) verifyInternalRecordProtocol(ctx context.Context, term uint64, requireLeader bool, protocol uint32) (uint64, error) {
	view := e.Status()
	if !redisFenceGCProbeReady(view, term, requireLeader) || protocol == 0 || e.groupID == 0 {
		return 0, errors.WithStack(errRedisFenceGCCapabilityUnconfirmed)
	}

	members, stable := e.stableRedisFenceGCMembers()
	if !stable {
		return 0, errors.WithStack(errRedisFenceGCCapabilityUnconfirmed)
	}
	if err := e.probeRedisFenceGCMembers(ctx, members, view, protocol); err != nil {
		return 0, err
	}
	after := e.Status()
	if !redisFenceGCProbeReady(after, term, requireLeader) || after.ConfigurationIndex != view.ConfigurationIndex ||
		e.currentConfigIndex() != view.ConfigurationIndex || e.hasPendingConfChange() {
		return 0, errors.WithStack(errRedisFenceGCCapabilityUnconfirmed)
	}
	return view.ConfigurationIndex, nil
}

func redisFenceGCJoint(state raftpb.ConfState) bool {
	return state.GetAutoLeave() || len(state.GetVotersOutgoing()) != 0 || len(state.GetLearnersNext()) != 0
}

func (e *Engine) stableRedisFenceGCMembers() ([]raftengine.Server, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.redisFenceGCJointConfig {
		return nil, false
	}
	return append([]raftengine.Server(nil), e.config.Servers...), true
}

func redisFenceGCProbeReady(view raftengine.Status, term uint64, requireLeader bool) bool {
	serving := view.State == raftengine.StateLeader || (!requireLeader && view.State == raftengine.StateFollower)
	return serving && term != 0 && view.Term == term &&
		view.ConfigurationIndex != 0 && view.AppliedIndex >= view.ConfigurationIndex &&
		view.LeadTransferee == 0 && !view.PendingConfChange
}

func (e *Engine) probeRedisFenceGCMembers(ctx context.Context, members []raftengine.Server, view raftengine.Status, protocol uint32) error {
	var local bool
	probes, ctx := errgroup.WithContext(ctx)
	for _, peer := range members {
		if peer.ID == e.localID {
			local = true
			continue
		}
		probes.Go(func() error { return e.probeRedisFenceGCMember(ctx, peer, view, protocol) })
	}
	err := probes.Wait()
	if !local {
		return errors.Join(errRedisFenceGCCapabilityUnconfirmed, err)
	}
	return errors.WithStack(err)
}

func (e *Engine) probeRedisFenceGCMember(ctx context.Context, peer raftengine.Server, view raftengine.Status, protocol uint32) error {
	if e.transport == nil || peer.ID == "" || peer.Address == "" {
		return errors.WithStack(errRedisFenceGCCapabilityUnconfirmed)
	}
	member := DeriveNodeID(peer.ID)
	client, err := e.transport.clientForPeerContext(ctx, Peer{ID: peer.ID, NodeID: member, Address: peer.Address})
	if err != nil {
		return errors.Wrap(err, "dial Redis fence GC capability peer")
	}
	challenge := make([]byte, redisFenceGCProbeNonceBytes)
	if _, err := rand.Read(challenge); err != nil {
		return errors.WithStack(err)
	}
	request := &pb.EtcdRaftRedisFenceGCProbe{
		GroupId: e.groupID, MemberId: member, Term: view.Term, ConfigurationIndex: view.ConfigurationIndex,
		Nonce: challenge, Protocol: protocol,
	}
	response, err := client.ObserveRedisFenceGC(ctx, request)
	if err != nil || !proto.Equal(request, response) {
		return errors.Join(errRedisFenceGCCapabilityUnconfirmed, err)
	}
	return nil
}
