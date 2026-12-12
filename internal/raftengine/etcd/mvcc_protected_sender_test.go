package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCProtectedLearnerSenderAuthority(t *testing.T) {
	t.Parallel()
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3},
		Participation: [32]byte{8}, AddedIndex: 1, Minimum: 1}
	voter, learner := waitingLearnerPeerKeys(t, request)
	conf := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	storage := etcdraft.NewMemoryStorage()
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: conf,
	}}))
	require.NoError(t, storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}))
	raw, err := newRawNode(rawNodeTestConfig(), storage, 1)
	require.NoError(t, err)
	require.NoError(t, raw.Campaign())
	for raw.HasReady() {
		ready := raw.Ready()
		require.NoError(t, storage.Append(ready.Entries))
		if !etcdraft.IsEmptyHardState(ready.HardState) {
			require.NoError(t, storage.SetHardState(ready.HardState))
		}
		raw.Advance(ready)
	}
	e := &Engine{nodeID: 1, rawNode: raw, peerMVCCAuth: voter, recoveredIdentity: &WALIdentity{},
		stepCh: make(chan raftpb.Message, 1)}
	e.refreshVoterCache(*conf)
	e.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{2: request}})
	term := raw.BasicStatus().GetTerm()
	e.mu.Lock()
	e.status.State = raftengine.StateLeader
	e.status.Term = term
	e.mu.Unlock()
	e.appliedIndex.Store(1)
	e.dispatchFn = func(_ context.Context, req dispatchRequest) error {
		encoded, err := proto.Marshal(&req.msg)
		require.NoError(t, err)
		_, err = peerDecodeRaft(encoded)
		require.NoError(t, err, "protected Raft traffic must pass peer-session decoding")
		return nil
	}
	require.NoError(t, e.dispatchTransport(t.Context(), dispatchRequest{msg: raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(term),
	}}))
	e.dispatchFn = nil
	for _, kind := range []raftpb.MessageType{raftpb.MsgHeartbeat, raftpb.MsgPreVote, raftpb.MsgVoteResp, raftpb.MsgTimeoutNow} {
		t.Run(kind.String(), func(t *testing.T) {
			wire := signedMVCCLearnerMessage(t, learner, request, 1, term, kind)
			require.ErrorIs(t, e.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
			require.Empty(t, e.stepCh)
			require.ErrorIs(t, e.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
			require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)
		})
	}
	for _, kind := range []raftpb.MessageType{raftpb.MsgHeartbeatResp, raftpb.MsgAppResp} {
		t.Run(kind.String(), func(t *testing.T) {
			wire := signedMVCCLearnerMessage(t, learner, request, 1, term, kind)
			require.NoError(t, e.admitTransportMessage(t.Context(), wire))
			require.Len(t, e.stepCh, 1)
			queued := <-e.stepCh
			require.NoError(t, e.stepAdmittedMessage(&queued))
			progress := raw.Status().Progress[2]
			require.True(t, progress.IsLearner)
			require.True(t, progress.RecentActive)
			require.Equal(t, wire.GetIndex(), progress.Match)
		})
	}
	for _, kind := range []raftpb.MessageType{raftpb.MsgHeartbeatResp, raftpb.MsgAppResp} {
		t.Run(kind.String()+"-higher-term", func(t *testing.T) {
			wire := signedMVCCLearnerMessage(t, learner, request, 1, term+1, kind)
			require.ErrorIs(t, e.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
			require.Empty(t, e.stepCh)
			require.ErrorIs(t, e.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
			require.Equal(t, term, raw.BasicStatus().GetTerm())
		})
	}
	e.mvccPeerView.Store(&mvccPeerParticipationView{members: map[uint64]raftengine.LearnerSnapshotRequest{}})
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(request.Peer),
		To: proto.Uint64(1), Term: proto.Uint64(term)}
	zero, err := learner.sign(message, mvccPeerParticipation{}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, e.admitTransportMessage(t.Context(), zero), errMVCCPeerParticipation)
	require.Empty(t, e.stepCh)
	require.ErrorIs(t, e.stepAdmittedMessage(&zero), errMVCCPeerParticipation)
}

func signedMVCCLearnerMessage(t *testing.T, learner *MVCCPeerAuthentication, request raftengine.LearnerSnapshotRequest,
	destination, term uint64, kind raftpb.MessageType,
) raftpb.Message {
	t.Helper()
	msg := raftpb.Message{Type: kind.Enum(), From: proto.Uint64(request.Peer), To: proto.Uint64(destination), Term: proto.Uint64(term)}
	if kind == raftpb.MsgAppResp {
		msg.Index = proto.Uint64(request.Minimum)
	}
	wire, err := learner.sign(msg, mvccPeerParticipation{From: request.Participation}, [32]byte{})
	require.NoError(t, err)
	return wire
}
