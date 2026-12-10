package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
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
	_, err = leader.verifyMVCCPeerMessage(t.Context(), old, true)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	fresh, err := followerAuth.sign(ack, mvccPeerParticipation{From: [32]byte{8}}, [32]byte{})
	require.NoError(t, err)
	unwrapped, err := leader.verifyMVCCPeerMessage(t.Context(), fresh, true)
	require.NoError(t, err)
	require.True(t, proto.Equal(&ack, &unwrapped))
	fresh.Index = proto.Uint64(35)
	_, err = leader.verifyMVCCPeerMessage(t.Context(), fresh, true)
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
	_, err = leader.verifyMVCCPeerMessage(t.Context(), enqueued, false)
	require.ErrorIs(t, err, errMVCCPeerParticipation)
	require.Error(t, send([32]byte{8}))
	require.Empty(t, leader.stepCh)
	require.NoError(t, send(participation.Participation))
	msg, err := leader.verifyMVCCPeerMessage(t.Context(), <-leader.stepCh, false)
	require.NoError(t, err)
	require.Equal(t, []byte("raft context"), msg.Context)
}
