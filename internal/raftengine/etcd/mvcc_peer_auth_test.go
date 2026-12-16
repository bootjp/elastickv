package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"net"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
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
	unwrapped, _, err := leader.unwrapMVCCPeerMessage(t.Context(), fresh)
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
	msg, _, err := leader.unwrapMVCCPeerMessage(t.Context(), <-leader.stepCh)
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

func TestMVCCEnrolledLearnerCannotInitiateVoterTraffic(t *testing.T) {
	t.Parallel()
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3},
		Participation: [32]byte{8}, AddedIndex: 1, Minimum: 1}
	voter, learner := waitingLearnerPeerKeys(t, request)
	storage := promotionTestStorage(t, 1, &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}})
	raw := promotionTestRawNode(t, 1, 1, storage)
	e := &Engine{nodeID: 1, storage: storage, rawNode: raw, peerMVCCAuth: voter,
		stepCh: make(chan raftpb.Message, 1)}
	e.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{
		1: {Group: 7, Peer: 1, Lineage: [16]byte{3}, Participation: [32]byte{7}},
		2: request,
	}})
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2),
		To: proto.Uint64(1), Term: proto.Uint64(2)}
	wire, err := learner.sign(message, mvccPeerParticipation{From: request.Participation, To: [32]byte{7}}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, e.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	require.Empty(t, e.stepCh)
	require.ErrorIs(t, e.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
}

func TestMVCCSignedLearnerReplicationResponsesReachRawNode(t *testing.T) {
	t.Parallel()
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3},
		Participation: [32]byte{8}, AddedIndex: 1, Minimum: 1}
	voter, learner := waitingLearnerPeerKeys(t, request)
	for _, kind := range []raftpb.MessageType{raftpb.MsgHeartbeatResp, raftpb.MsgAppResp} {
		t.Run(kind.String(), func(t *testing.T) {
			storage := promotionTestStorage(t, 1, &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}})
			raw := promotionTestRawNode(t, 1, 1, storage)
			require.NoError(t, raw.Campaign())
			for raw.HasReady() {
				advancePromotionTestReady(t, raw, storage)
			}
			require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)
			require.False(t, raw.Status().Progress[2].RecentActive)
			e := &Engine{nodeID: 1, rawNode: raw, peerMVCCAuth: voter, stepCh: make(chan raftpb.Message, 1)}
			e.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{2: request}})
			response := raftpb.Message{Type: kind.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
				Term: proto.Uint64(raw.BasicStatus().GetTerm())}
			if kind == raftpb.MsgAppResp {
				response.Index = proto.Uint64(1)
			}
			wire, err := learner.sign(response, mvccPeerParticipation{From: request.Participation}, [32]byte{})
			require.NoError(t, err)
			require.NoError(t, e.admitTransportMessage(t.Context(), wire))
			require.Len(t, e.stepCh, 1)
			queued := <-e.stepCh
			require.NoError(t, e.stepAdmittedMessage(&queued))
			progress := raw.Status().Progress[2]
			require.True(t, progress.IsLearner)
			require.True(t, progress.RecentActive)
			require.Equal(t, response.GetIndex(), progress.Match)
		})
	}
}

func TestRaftPromotedLearnerCanWinElectionWithLaggingVoter(t *testing.T) {
	t.Parallel()
	// The old leader (1) committed the entry on {1,2} and informed learner 3
	// before failing. Voter 2 has the entry but has yet to learn its commit.
	lagging := promotionTestStorage(t, 1, &raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{3}})
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(3)})
	require.NoError(t, err)
	require.NoError(t, lagging.Append([]*raftpb.Entry{{Type: raftpb.EntryConfChange.Enum(),
		Index: proto.Uint64(2), Term: proto.Uint64(1), Data: change}}))
	follower := promotionTestRawNode(t, 2, 1, lagging)
	require.Contains(t, follower.Status().Config.Learners, uint64(3))
	require.Equal(t, uint64(1), follower.BasicStatus().GetCommit())

	// The promoted member can restart from a snapshot beyond the promotion.
	promoted := promotionTestStorage(t, 3, &raftpb.ConfState{Voters: []uint64{1, 2, 3}})
	_, err = promoted.Entries(2, 3, 0)
	require.ErrorIs(t, err, etcdraft.ErrCompacted)
	candidate := promotionTestRawNode(t, 3, 3, promoted)
	require.NoError(t, candidate.Campaign())
	for _, round := range []struct{ request, response raftpb.MessageType }{
		{raftpb.MsgPreVote, raftpb.MsgPreVoteResp},
		{raftpb.MsgVote, raftpb.MsgVoteResp},
	} {
		vote := promotionTestReadyMessage(t, candidate, promoted, round.request, 2)
		require.NoError(t, follower.Step(vote))
		response := promotionTestReadyMessage(t, follower, lagging, round.response, 3)
		require.False(t, response.GetReject())
		require.NoError(t, candidate.Step(response))
	}
	require.Equal(t, etcdraft.StateLeader, candidate.BasicStatus().RaftState)
	require.Contains(t, follower.Status().Config.Learners, uint64(3))
}

func promotionTestStorage(t *testing.T, index uint64, conf *raftpb.ConfState) *etcdraft.MemoryStorage {
	t.Helper()
	storage := etcdraft.NewMemoryStorage()
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(index), Term: proto.Uint64(1), ConfState: conf,
	}}))
	require.NoError(t, storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(index)}))
	return storage
}

func promotionTestRawNode(t *testing.T, id, applied uint64, storage *etcdraft.MemoryStorage) *etcdraft.RawNode {
	t.Helper()
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: id, Applied: applied, Storage: storage,
		ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick,
		MaxInflightMsgs: defaultMaxInflightMsg, MaxSizePerMsg: defaultMaxSizePerMsg, PreVote: true, CheckQuorum: true})
	require.NoError(t, err)
	return raw
}

func promotionTestReadyMessage(t *testing.T, node *etcdraft.RawNode, storage *etcdraft.MemoryStorage,
	kind raftpb.MessageType, to uint64,
) *raftpb.Message {
	t.Helper()
	messages := advancePromotionTestReady(t, node, storage)
	i := slices.IndexFunc(messages, func(m *raftpb.Message) bool { return m.GetType() == kind && m.GetTo() == to })
	require.NotEqual(t, -1, i)
	return messages[i]
}

func advancePromotionTestReady(t *testing.T, node *etcdraft.RawNode, storage *etcdraft.MemoryStorage) []*raftpb.Message {
	t.Helper()
	rd := node.Ready()
	require.NoError(t, storage.Append(rd.Entries))
	if !etcdraft.IsEmptyHardState(rd.HardState) {
		require.NoError(t, storage.SetHardState(rd.HardState))
	}
	node.Advance(rd)
	return rd.Messages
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
