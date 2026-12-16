package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	snapshotRouteNonceBytes       = 32
	snapshotRouteProbeTimeout     = 5 * time.Second
	maxConcurrentCapabilityProbes = 16
)

var errSnapshotRouteCapability = errors.New("authenticated MVCC snapshot route capability is unconfirmed")

func (a *MVCCPeerAuthentication) snapshotRouteChallenge(probe *pb.EtcdRaftSnapshotRouteProbe) []byte {
	body := binary.BigEndian.AppendUint64([]byte("EKV-Raft-Snapshot-Routes-1\x00"), probe.GetGroupId())
	body = binary.BigEndian.AppendUint64(body, probe.GetMemberId())
	body = append(body, a.lineage[:]...)
	return append(body, probe.GetNonce()...)
}

type snapshotRouteCapability struct {
	auth    *MVCCPeerAuthentication
	closing <-chan struct{}
}

func (t *GRPCTransport) CheckSnapshotRoutes(_ context.Context, request *pb.EtcdRaftSnapshotRouteProbe) (*pb.EtcdRaftSnapshotRouteProbe, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.requireSnapshotRoutes {
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "authenticated MVCC snapshot routes are disabled"))
	}
	capability := t.snapshotRouteCapability
	select {
	case <-capability.closing:
		return nil, errors.WithStack(status.Error(codes.Unavailable, "authenticated MVCC snapshot routes are shutting down"))
	default:
	}
	auth := capability.auth
	switch {
	case auth == nil:
		return nil, errors.WithStack(status.Error(codes.Unavailable, "authenticated MVCC snapshot roster has not been validated"))
	case len(request.GetNonce()) != snapshotRouteNonceBytes || len(request.GetSignature()) != 0:
		return nil, errors.WithStack(status.Error(codes.InvalidArgument, "invalid snapshot route challenge"))
	case request.GetGroupId() != auth.group || request.GetMemberId() != auth.member:
		return nil, errors.WithStack(status.Error(codes.FailedPrecondition, "snapshot route group or member mismatch"))
	}
	return &pb.EtcdRaftSnapshotRouteProbe{
		GroupId: auth.group, MemberId: auth.member, Nonce: request.GetNonce(),
		Signature: ed25519.Sign(auth.key, auth.snapshotRouteChallenge(request)),
	}, nil
}

// A validated engine can publish its signer on an already registered legacy
// transport. The engine's close signal revokes it before teardown can block.
func (t *GRPCTransport) markSnapshotRouteCapabilityReady(auth *MVCCPeerAuthentication, closing <-chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.snapshotRouteCapability = snapshotRouteCapability{auth: auth, closing: closing}
}

func (t *GRPCTransport) probeSnapshotRouteCapability(ctx context.Context, auth *MVCCPeerAuthentication, peer Peer) error {
	key := auth.peers[peer.NodeID]
	if len(key) != ed25519.PublicKeySize {
		return errors.WithStack(errSnapshotRouteCapability)
	}
	client, err := t.clientForPeerContext(ctx, peer)
	if err != nil {
		return err
	}
	nonce := make([]byte, snapshotRouteNonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return errors.WithStack(err)
	}
	request := &pb.EtcdRaftSnapshotRouteProbe{GroupId: auth.group, MemberId: peer.NodeID, Nonce: nonce}
	response, err := client.CheckSnapshotRoutes(ctx, request)
	if err != nil {
		return errors.WithStack(err)
	}
	if response.GetGroupId() != request.GetGroupId() || response.GetMemberId() != request.GetMemberId() ||
		!bytes.Equal(response.GetNonce(), nonce) || !ed25519.Verify(key, auth.snapshotRouteChallenge(request), response.GetSignature()) {
		return errors.WithStack(errSnapshotRouteCapability)
	}
	return nil
}

type snapshotRouteAdmission struct {
	term, index uint64
	peers       []Peer
}

// Probe outside the Raft owner so an unreachable peer cannot delay ticks or
// ingress. Continuing members and new voters must answer. A new learner
// may still need its admission before it can start.
func (e *Engine) prepareSnapshotRouteAdmission(ctx context.Context, req adminRequest) (*snapshotRouteAdmission, error) {
	if !e.requiresMVCCSnapshotRoutes() || req.action == adminActionTransferLeadership {
		return nil, nil
	}
	view := e.Status()
	if view.State != raftengine.StateLeader {
		return nil, errors.WithStack(errNotLeader)
	}
	if req.prevIndex != 0 && req.prevIndex != view.ConfigurationIndex {
		return nil, errors.Wrapf(errConfigIndexMismatch, "got %d want %d", req.prevIndex, view.ConfigurationIndex)
	}
	admission := &snapshotRouteAdmission{term: view.Term, index: view.ConfigurationIndex, peers: e.snapshotRouteAdmissionPeers(req)}
	return admission, e.probeSnapshotRouteMembers(ctx, admission.peers)
}

func (e *Engine) probeSnapshotRouteMembers(ctx context.Context, peers []Peer) error {
	ctx, cancel := context.WithTimeout(ctx, snapshotRouteProbeTimeout)
	defer cancel()
	probes, ctx := errgroup.WithContext(ctx)
	probes.SetLimit(maxConcurrentCapabilityProbes)
	for _, peer := range peers {
		probes.Go(func() error {
			if e.transport == nil || peer.Address == "" {
				return errors.Wrapf(errSnapshotRouteCapability, "no route to member %d", peer.NodeID)
			}
			if err := e.transport.probeSnapshotRouteCapability(ctx, e.peerMVCCAuth, peer); err != nil {
				return errors.Wrapf(errors.Join(errSnapshotRouteCapability, err), "probe member %d at %s", peer.NodeID, peer.Address)
			}
			return nil
		})
	}
	return errors.WithStack(probes.Wait())
}

func (e *Engine) snapshotRouteAdmissionPeers(req adminRequest) []Peer {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ids := namespaceApplyMembers(confStateValue(e.mvccPeerConf.Load()))
	peers := make([]Peer, 0, len(ids))
	probeSelf := req.peer.NodeID == e.nodeID && req.addressSet
	for _, id := range ids {
		if id == e.nodeID && !probeSelf {
			continue
		}
		peer := e.peers[id]
		if req.action == adminActionRemoveServer && req.peer.ID == peer.ID {
			continue
		}
		peer.NodeID = id
		peers = append(peers, e.snapshotRouteAdmissionPeerLocked(req, peer))
	}
	if req.action == adminActionAddVoter && !slices.Contains(ids, req.peer.NodeID) {
		peers = append(peers, req.peer)
	}
	return peers
}

func (e *Engine) snapshotRouteAdmissionPeerLocked(req adminRequest, peer Peer) Peer {
	if peer.NodeID == req.peer.NodeID && req.addressSet {
		return req.peer
	}
	if e.transport != nil {
		return e.transport.routeForDescriptor(peer)
	}
	return peer
}

func (e *Engine) checkSnapshotRouteAdmission(req adminRequest) error {
	if !e.requiresMVCCSnapshotRoutes() {
		return nil
	}
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader {
		return errors.WithStack(errNotLeader)
	}
	confirmation := req.snapshotRoutes
	if confirmation == nil || confirmation.term != status.GetTerm() || confirmation.index != e.currentConfigIndex() ||
		!slices.Equal(confirmation.peers, e.snapshotRouteAdmissionPeers(req)) {
		return errors.Wrap(errSnapshotRouteCapability, "configuration or leadership changed during capability check")
	}
	return nil
}
