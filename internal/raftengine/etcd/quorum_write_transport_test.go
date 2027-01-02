package etcd

import (
	"crypto/ed25519"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestQuorumWriteIngressAuthenticatesPinnedSender(t *testing.T) {
	keys := make(map[uint64][]byte)
	signers := make(map[uint64]ed25519.PrivateKey)
	voters := make(map[uint64]mvccWALRecoveryBinding)
	lineage := [16]byte{1}
	for id := uint64(1); id <= 3; id++ {
		public, private, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		keys[id], signers[id] = public, private
		voters[id] = mvccWALRecoveryBinding{Replica: id, Group: 7, Lineage: lineage, Generation: [16]byte{byte(id)}}
	}
	auth, err := NewMVCCPeerAuthentication(7, lineage, 1, signers[1], keys)
	require.NoError(t, err)
	incoming := make(chan quorumWriteReceipt, 1)
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	transport.quorumWriteIngress = &quorumWriteIngress{auth: auth, voters: voters, incoming: incoming, verify: make(chan struct{}, 1)}

	good := quorumWriteReceipt{Peer: 2, Leader: 1, Term: 3, Index: 17, Configuration: 7, Binding: voters[2], Digest: [32]byte{5}}
	for _, tc := range []struct {
		name   string
		change func(*quorumWriteReceipt)
		signer uint64
		code   codes.Code
	}{
		{"wrong signing key", func(*quorumWriteReceipt) {}, 3, codes.PermissionDenied},
		{"wrong recipient", func(r *quorumWriteReceipt) { r.Leader = 3 }, 2, codes.InvalidArgument},
		{"wrong group", func(r *quorumWriteReceipt) { r.Binding.Group++ }, 2, codes.InvalidArgument},
		{"wrong generation", func(r *quorumWriteReceipt) { r.Binding.Generation[0]++ }, 2, codes.InvalidArgument},
		{"wrong lineage", func(r *quorumWriteReceipt) { r.Binding.Lineage[0]++ }, 2, codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := good
			tc.change(&receipt)
			wire := encodeQuorumWriteStatement(receipt)
			_, err := transport.OfferQuorumWriteReceipt(t.Context(), &pb.EtcdRaftOfferQuorumWriteReceiptRequest{
				Statement: wire, Signature: ed25519.Sign(signers[tc.signer], wire),
			})
			require.Equal(t, tc.code, status.Code(err))
			require.Empty(t, incoming)
		})
	}
	wire := encodeQuorumWriteStatement(good)
	req := &pb.EtcdRaftOfferQuorumWriteReceiptRequest{Statement: wire, Signature: ed25519.Sign(signers[2], wire)}
	wire[len(wire)-1] ^= 1
	_, err = transport.OfferQuorumWriteReceipt(t.Context(), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Empty(t, incoming)
	wire[len(wire)-1] ^= 1
	_, err = transport.OfferQuorumWriteReceipt(t.Context(), req)
	require.NoError(t, err)
	_, err = transport.OfferQuorumWriteReceipt(t.Context(), req)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Equal(t, good, <-incoming)

	wireProbe := &quorumLabWire{
		peerBits: map[uint64]uint32{2: 1, 3: 2}, auth: auth, pins: voters,
		status: func() raftengine.Status { return raftengine.Status{ConfigurationIndex: good.Configuration} },
	}
	wireProbe.heldEntry.Store(&quorumLabHeldEntry{index: good.Index, term: good.Term, digest: good.Digest})
	wireProbe.observeHeldReceipt(good, req)
	wireProbe.observeHeldReceipt(good, req)
	require.EqualValues(t, 1, wireProbe.heldReceiptPeers.Load(), "repeated offers count as one sender")
	second := good
	second.Peer, second.Binding = 3, voters[3]
	statement := encodeQuorumWriteStatement(second)
	secondReq := &pb.EtcdRaftOfferQuorumWriteReceiptRequest{Statement: statement, Signature: ed25519.Sign(signers[2], statement)}
	wireProbe.observeHeldReceipt(second, secondReq)
	require.EqualValues(t, 1, wireProbe.heldReceiptPeers.Load(), "an invalid signature cannot count as the second sender")
	stale := second
	stale.Configuration--
	staleStatement := encodeQuorumWriteStatement(stale)
	wireProbe.observeHeldReceipt(stale, &pb.EtcdRaftOfferQuorumWriteReceiptRequest{
		Statement: staleStatement, Signature: ed25519.Sign(signers[3], staleStatement),
	})
	require.EqualValues(t, 1, wireProbe.heldReceiptPeers.Load(), "an offer from the old configuration cannot count")
	secondReq.Signature = ed25519.Sign(signers[3], statement)
	wireProbe.observeHeldReceipt(second, secondReq)
	require.EqualValues(t, 3, wireProbe.heldReceiptPeers.Load(), "both distinct signed senders are counted")

	transport.setStartupIngressBlocked(true)
	_, err = transport.OfferQuorumWriteReceipt(t.Context(), req)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestQuorumWriteSnapshotFenceKeepsPublishedAudit(t *testing.T) {
	f := newCommittedQuorumWrite(t)
	f.engine.receiveQuorumWrite(f.first)
	f.engine.receiveQuorumWrite(f.second)
	f.requireSuccess(t)

	p := f.engine.storagePipeline
	p.quorumWrites.candidates[f.first.Index+1] = quorumWriteCandidate{witness: f.first.Peer}
	p.quorumWrites.suspendForSnapshot()
	require.False(t, p.canShareQuorumWrites(), "even a current leader must stop using the old WAL pins")
	require.Equal(t, f.first.Index, p.quorumWrites.floor)
	require.Contains(t, p.quorumWrites.published, f.first.Index)
	require.Empty(t, p.quorumWrites.candidates)
	err := f.engine.publishPipelineReceipts([]normalApplyReceipt{{index: f.first.Index, data: f.data}})
	require.ErrorContains(t, err, "local MVCC result differs")
}

func TestQuorumWriteRosterUsesExplicitGenerations(t *testing.T) {
	empty, err := LoadQuorumWriteRoster("")
	require.NoError(t, err)
	require.Nil(t, empty)
	roster, err := parseQuorumWriteRoster([]byte(`{"0":{"lineage":"01000000000000000000000000000000","voters":{
		"7":"11000000000000000000000000000000",
		"8":"22000000000000000000000000000000",
		"9":"33000000000000000000000000000000"
	}}}`))
	require.NoError(t, err)
	require.Equal(t, mvccWALRecoveryBinding{Group: 0, Replica: 8, Lineage: [16]byte{1}, Generation: [16]byte{0x22}}, roster.groups[0][8])
	_, err = parseQuorumWriteRoster([]byte(`{"0":{"lineage":"01","voters":{}}}`))
	require.Error(t, err)
}
