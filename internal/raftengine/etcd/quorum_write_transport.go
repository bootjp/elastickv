package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"log/slog"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	quorumWriteDomain      = "elastickv/raft/quorum-write-receipt/v1\x00"
	quorumWriteWireSize    = len(quorumWriteDomain) + 6*8 + 2*16 + 32
	quorumWriteQueueSize   = 128
	quorumWriteVerifySlots = 4
	quorumWriteRPCTimeout  = 200 * time.Millisecond
)

type quorumWriteIngress struct {
	auth     *MVCCPeerAuthentication
	voters   map[uint64]mvccWALRecoveryBinding
	incoming chan quorumWriteReceipt
	verify   chan struct{}
}

func (e *Engine) installQuorumWriteTransport(roster *QuorumWriteRoster) {
	if roster == nil || len(roster.groups[e.groupID]) == 0 {
		return
	}
	local, ok := e.quorumWriteLocalBinding()
	auth := e.peerMVCCAuth
	voters := roster.groups[e.groupID]
	if !ok || !auth.matchesQuorumWriteRoster(local.Binding, voters) {
		slog.Warn("quorum write inactive: authenticated async MVCC, sync FSM and matching WAL v2 pins required", "group", e.groupID)
		return
	}
	in := make(chan quorumWriteReceipt, quorumWriteQueueSize)
	out := make(chan quorumWriteReceipt, quorumWriteQueueSize)
	link := &quorumWriteLink{
		incoming: in,
		voters:   voters,
		send: func(_ uint64, receipt quorumWriteReceipt) {
			select {
			case out <- receipt:
			default:
			}
		},
	}
	state, err := newQuorumWriteState(link, local, e.nodeID)
	if err != nil {
		slog.Warn("quorum write inactive: invalid WAL roster", "group", e.groupID, "error", err)
		return
	}
	e.storagePipeline.quorumWrites = state
	t := e.transport
	t.mu.Lock()
	t.quorumWriteIngress = &quorumWriteIngress{
		auth: auth, voters: state.link.voters, incoming: in, verify: make(chan struct{}, quorumWriteVerifySlots),
	}
	t.mu.Unlock()
	go t.runQuorumWriteSender(auth, out)
	slog.Info("quorum write receipt transport enabled", "group", e.groupID, "replica", e.nodeID)
}

func (e *Engine) quorumWriteLocalBinding() (mvccWALRecoveryReceipt, bool) {
	fsm, eligible := e.fsm.(quorumWriteEligibility)
	if e.storagePipeline == nil || e.peerMVCCAuth == nil || !eligible || !fsm.QuorumWriteSyncEnabled() {
		return mvccWALRecoveryReceipt{}, false
	}
	native, ok := nativeStorageFor(e.persist)
	if !ok || native.mvccJournal == nil || native.mvccJournal.current.Version != mvccWALV2 {
		return mvccWALRecoveryReceipt{}, false
	}
	return native.mvccJournal.current, true
}

func (a *MVCCPeerAuthentication) matchesQuorumWriteRoster(local mvccWALRecoveryBinding, voters map[uint64]mvccWALRecoveryBinding) bool {
	if a.group != local.Group || a.member != local.Replica || a.lineage != local.Lineage || voters[a.member] != local {
		return false
	}
	for id := range voters {
		if len(a.peers[id]) != ed25519.PublicKeySize {
			return false
		}
	}
	return true
}

func (t *GRPCTransport) runQuorumWriteSender(auth *MVCCPeerAuthentication, outgoing <-chan quorumWriteReceipt) {
	for {
		select {
		case <-t.lifecycleCtx.Done():
			return
		case receipt := <-outgoing:
			t.sendQuorumWriteReceipt(auth, receipt)
		}
	}
}

func (t *GRPCTransport) sendQuorumWriteReceipt(auth *MVCCPeerAuthentication, receipt quorumWriteReceipt) {
	ctx, cancel := context.WithTimeout(t.lifecycleCtx, quorumWriteRPCTimeout)
	defer cancel()
	client, err := t.clientForContext(ctx, receipt.Leader)
	if err != nil {
		return
	}
	statement := encodeQuorumWriteStatement(receipt)
	// An unavailable or older peer can be ignored. Ordinary Raft does not
	// depend on delivering or retrying this RPC.
	_, _ = client.OfferQuorumWriteReceipt(ctx, &pb.EtcdRaftOfferQuorumWriteReceiptRequest{
		Statement: statement, Signature: ed25519.Sign(auth.key, statement),
	})
}

func (t *GRPCTransport) OfferQuorumWriteReceipt(_ context.Context, req *pb.EtcdRaftOfferQuorumWriteReceiptRequest) (*pb.EtcdRaftOfferQuorumWriteReceiptResponse, error) {
	t.mu.RLock()
	ingress, unavailable := t.quorumWriteIngress, t.closed || t.startupIngressBlocked
	t.mu.RUnlock()
	if ingress == nil || unavailable {
		return nil, errors.WithStack(status.Error(codes.Unavailable, "quorum write ingress inactive"))
	}
	receipt, err := ingress.authenticate(req)
	if err != nil {
		return nil, err
	}
	select {
	case ingress.incoming <- receipt:
		return &pb.EtcdRaftOfferQuorumWriteReceiptResponse{}, nil
	default:
		return nil, errors.WithStack(status.Error(codes.ResourceExhausted, "quorum write queue full"))
	}
}

func (in *quorumWriteIngress) authenticate(req *pb.EtcdRaftOfferQuorumWriteReceiptRequest) (quorumWriteReceipt, error) {
	receipt, ok := decodeQuorumWriteStatement(req.GetStatement())
	if !ok || len(req.GetSignature()) != ed25519.SignatureSize || !in.matches(receipt) {
		return quorumWriteReceipt{}, errors.WithStack(status.Error(codes.InvalidArgument, "quorum write receipt does not match its recipient"))
	}
	select {
	case in.verify <- struct{}{}:
		defer func() { <-in.verify }()
	default:
		return quorumWriteReceipt{}, errors.WithStack(status.Error(codes.ResourceExhausted, "quorum write ingress busy"))
	}
	if !ed25519.Verify(in.auth.peers[receipt.Peer], req.GetStatement(), req.GetSignature()) {
		return quorumWriteReceipt{}, errors.WithStack(status.Error(codes.PermissionDenied, "invalid quorum write receipt signature"))
	}
	return receipt, nil
}

func (in *quorumWriteIngress) matches(receipt quorumWriteReceipt) bool {
	return receipt.Leader == in.auth.member && receipt.Peer != in.auth.member &&
		receipt.Term != 0 && receipt.Index != 0 && receipt.Binding.valid() &&
		in.voters[receipt.Peer] == receipt.Binding && len(in.auth.peers[receipt.Peer]) == ed25519.PublicKeySize
}

func encodeQuorumWriteStatement(r quorumWriteReceipt) []byte {
	wire := make([]byte, 0, quorumWriteWireSize)
	wire = append(wire, quorumWriteDomain...)
	for _, value := range [...]uint64{r.Binding.Group, r.Peer, r.Leader, r.Term, r.Index, r.Configuration} {
		wire = binary.BigEndian.AppendUint64(wire, value)
	}
	wire = append(wire, r.Binding.Lineage[:]...)
	wire = append(wire, r.Binding.Generation[:]...)
	return append(wire, r.Digest[:]...)
}

func decodeQuorumWriteStatement(wire []byte) (quorumWriteReceipt, bool) {
	body, ok := bytes.CutPrefix(wire, []byte(quorumWriteDomain))
	if !ok || len(wire) != quorumWriteWireSize {
		return quorumWriteReceipt{}, false
	}
	var r quorumWriteReceipt
	for _, value := range [...]*uint64{&r.Binding.Group, &r.Peer, &r.Leader, &r.Term, &r.Index, &r.Configuration} {
		*value = binary.BigEndian.Uint64(body)
		body = body[8:]
	}
	r.Binding.Replica = r.Peer
	copy(r.Binding.Lineage[:], body[:16])
	copy(r.Binding.Generation[:], body[16:32])
	copy(r.Digest[:], body[32:])
	return r, true
}
