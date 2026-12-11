package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"net"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

func TestMVCCPeerAuthenticationRejectsPriorLearnerParticipation(t *testing.T) {
	pub1, key1, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
	require.NoError(t, err)
	pub2, key2, err := ed25519.GenerateKey(bytes.NewReader(bytes.Repeat([]byte{2}, 32)))
	require.NoError(t, err)
	keys := map[uint64][]byte{1: pub1, 2: pub2}
	leaderAuth, err := NewMVCCPeerAuthentication(7, [16]byte{3}, 1, key1, keys)
	require.NoError(t, err)
	followerAuth, err := NewMVCCPeerAuthentication(7, [16]byte{3}, 2, key2, keys)
	require.NoError(t, err)
	leader := &Engine{nodeID: 1, peerMVCCAuth: leaderAuth}
	leader.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{
		2: {Peer: 2, Participation: [32]byte{8}, Minimum: 20},
	}})
	ack := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(9),
		Index: proto.Uint64(31), Context: []byte("raft context")}
	old, err := followerAuth.sign(ack, mvccPeerParticipation{From: [32]byte{7}}, [32]byte{})
	require.NoError(t, err)
	err = leader.verifyMVCCPeerPayload(t.Context(), old)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	fresh, err := followerAuth.sign(ack, mvccPeerParticipation{From: [32]byte{8}}, [32]byte{})
	require.NoError(t, err)
	require.NoError(t, leader.verifyMVCCPeerPayload(t.Context(), fresh))
	unwrapped, err := leader.unwrapMVCCPeerMessage(t.Context(), fresh)
	require.NoError(t, err)
	require.True(t, proto.Equal(&ack, &unwrapped))
	fresh.Index = proto.Uint64(35)
	err = leader.verifyMVCCPeerPayload(t.Context(), fresh)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}

func TestMVCCSignedRaftTrafficRechecksParticipationAfterGRPCEnqueue(t *testing.T) {
	participation := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3},
		Participation: [32]byte{8}, Minimum: 20}
	leaderAuth, followerAuth := waitingLearnerPeerKeys(t, participation)
	leader := &Engine{nodeID: 1, peerMVCCAuth: leaderAuth, startedCh: make(chan struct{}), stepCh: make(chan raftpb.Message, 1)}
	close(leader.startedCh)
	leader.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{2: participation}})
	transport := NewGRPCTransport(nil)
	defer func() { require.NoError(t, transport.Close()) }()
	transport.SetHandler(leader.handleTransportMessage)
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterEtcdRaftServer(server, transport)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///signed-raft",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	send := func(generation [32]byte) error {
		t.Helper()
		message := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
			Term: proto.Uint64(9), Index: proto.Uint64(31), Context: []byte("raft context")}
		wire, err := followerAuth.sign(message, mvccPeerParticipation{From: generation}, [32]byte{})
		require.NoError(t, err)
		body, err := proto.Marshal(&wire)
		require.NoError(t, err)
		_, err = pb.NewEtcdRaftClient(conn).Send(t.Context(), &pb.EtcdRaftMessage{Message: body})
		return err
	}
	require.NoError(t, send(participation.Participation))
	enqueued := <-leader.stepCh

	participation.Participation = [32]byte{9}
	leader.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{2: participation}})
	err = leader.stepAdmittedMessage(&enqueued)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	require.Error(t, send([32]byte{8}))
	require.Empty(t, leader.stepCh)
	require.NoError(t, send(participation.Participation))
	msg, err := leader.unwrapMVCCPeerMessage(t.Context(), <-leader.stepCh)
	require.NoError(t, err)
	require.Equal(t, []byte("raft context"), msg.Context)
}

func TestMVCCWaitingLearnerChecksVoterAtIngressAndStep(t *testing.T) {
	t.Parallel()
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3}, Participation: [32]byte{8}}
	sender, receiver := waitingLearnerPeerKeys(t, request)
	learner := &Engine{peerMVCCAuth: receiver, stepCh: make(chan raftpb.Message, 1)}
	learner.awaitingMVCCLearner.Store(&mvccWaitingLearner{
		request: request, peers: map[uint64][32]byte{1: {}}, voters: []uint64{3},
	})
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(request.Peer)}
	wire, err := sender.sign(msg, mvccPeerParticipation{To: request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, learner.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	require.Empty(t, learner.stepCh)
	require.ErrorIs(t, learner.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
}

func TestMVCCSignedRaftFrameCodecProperty(t *testing.T) {
	t.Parallel()
	sender, receiver := waitingLearnerPeerKeys(t, raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3}})
	for _, kind := range []raftpb.MessageType{raftpb.MsgHeartbeat, raftpb.MsgSnap} {
		t.Run(kind.String(), func(t *testing.T) {
			rapid.Check(t, func(t *rapid.T) {
				checkMVCCSignedRaftFrame(t, sender, receiver, kind)
			})
		})
	}
}

func checkMVCCSignedRaftFrame(t *rapid.T, sender, receiver *MVCCPeerAuthentication, kind raftpb.MessageType) {
	t.Helper()
	msg := raftpb.Message{
		Type: kind.Enum(), From: proto.Uint64(sender.member), To: proto.Uint64(receiver.member),
		Term: proto.Uint64(rapid.Uint64().Draw(t, "term")), Context: rapid.SliceOfN(rapid.Byte(), 0, 128).Draw(t, "Raft context"),
	}
	var participation mvccPeerParticipation
	copy(participation.From[:], rapid.SliceOfN(rapid.Byte(), len(participation.From), len(participation.From)).Draw(t, "sender generation"))
	copy(participation.To[:], rapid.SliceOfN(rapid.Byte(), len(participation.To), len(participation.To)).Draw(t, "receiver generation"))
	var digest [32]byte
	if kind == raftpb.MsgSnap {
		payload := rapid.SliceOfN(rapid.Byte(), 1, 128).Draw(t, "snapshot payload")
		digest = sha256.Sum256(payload)
		msg.Snapshot = &raftpb.Snapshot{Data: payload, Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(rapid.Uint64().Draw(t, "snapshot index")),
		}}
	}
	signed, err := sender.sign(msg, participation, digest)
	require.NoError(t, err)
	frame, err := receiver.verify(signed)
	require.NoError(t, err)
	require.Equal(t, participation, frame.Participation)
	require.Equal(t, digest, frame.Payload)
	require.Equal(t, msg.Context, frame.RaftContext)
	if kind == raftpb.MsgSnap {
		// The stream carries snapshot data separately from the signed Raft envelope.
		signed.Snapshot = &raftpb.Snapshot{Metadata: signed.Snapshot.GetMetadata()}
		_, err = receiver.verify(signed)
		require.NoError(t, err)
	}

	frame.Participation.To[0] ^= 1
	body, err := json.Marshal(frame)
	require.NoError(t, err)
	signed.Context = append([]byte(mvccPeerContextMagic), body...)
	_, err = receiver.verify(signed)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
}
