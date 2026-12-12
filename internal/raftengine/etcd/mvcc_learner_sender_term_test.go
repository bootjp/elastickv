package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type noMVCCParticipationFSM struct{ *promotionReceiptTestFSM }

func (*noMVCCParticipationFSM) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return nil, nil
}

func TestMVCCPinnedLearnerWithoutParticipationCannotInitiateVoterTraffic(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	voter := f.node(t, 1, 1, f.before, nil)
	voter.fsm = &noMVCCParticipationFSM{testutil.RequireType[*promotionReceiptTestFSM](t, voter.fsm)}
	require.ErrorIs(t, voter.checkMVCCPromotionEnrollment(f.request.Peer), errMVCCPromotionCertificate)
	message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(f.request.Peer),
		To: proto.Uint64(1), Term: proto.Uint64(2)}
	wire, err := f.auth[3].sign(message, mvccPeerParticipation{}, [32]byte{})
	require.NoError(t, err)
	require.ErrorIs(t, voter.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
	require.Empty(t, voter.stepCh)
	require.ErrorIs(t, voter.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
}

func TestMVCCLearnerCannotRaiseVoterTermWithReplicationResponse(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	voter := f.node(t, 1, 1, f.before, nil)
	f.markLegacySender(voter, 1)
	testutil.RequireType[*promotionReceiptTestFSM](t, voter.fsm).add = raftengine.AppliedEntryIdentity{}
	term := voter.rawNode.BasicStatus().GetTerm()
	for _, kind := range []raftpb.MessageType{raftpb.MsgAppResp, raftpb.MsgHeartbeatResp} {
		t.Run(kind.String(), func(t *testing.T) {
			message := raftpb.Message{Type: kind.Enum(), From: proto.Uint64(f.request.Peer),
				To: proto.Uint64(1), Term: proto.Uint64(term + 1), Index: proto.Uint64(f.request.Minimum)}
			wire, err := f.auth[3].sign(message, mvccPeerParticipation{From: f.request.Participation}, [32]byte{})
			require.NoError(t, err)
			require.ErrorIs(t, voter.admitTransportMessage(t.Context(), wire), errMVCCPeerParticipation)
			require.Empty(t, voter.stepCh)
			require.ErrorIs(t, voter.stepAdmittedMessage(&wire), errMVCCPeerParticipation)
			require.Equal(t, term, voter.rawNode.BasicStatus().GetTerm())
		})
	}
	voter.mu.Lock()
	voter.status.State = raftengine.StateLeader
	voter.status.Term = term
	voter.mu.Unlock()
	ordinary := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(f.request.Peer),
		To: proto.Uint64(1), Term: proto.Uint64(term), Index: proto.Uint64(f.request.Minimum)}
	wire, err := f.auth[3].sign(ordinary, mvccPeerParticipation{From: f.request.Participation}, [32]byte{})
	require.NoError(t, err)
	require.NoError(t, voter.admitTransportMessage(t.Context(), wire))
	require.Len(t, voter.stepCh, 1)
}

func TestMVCCPromotedVoterOldTermReplyDoesNotRefreshLease(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	leader := f.node(t, 1, 1, f.before, nil)
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Applied: 1, Storage: leader.storage,
		ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick, MaxInflightMsgs: defaultMaxInflightMsg})
	require.NoError(t, err)
	leader.rawNode = raw
	require.NoError(t, leader.rawNode.Campaign())
	advancePromotionTestReady(t, raw, testutil.RequireType[*etcdraft.MemoryStorage](t, leader.storage))
	nextTerm := leader.rawNode.BasicStatus().GetTerm()
	require.NoError(t, leader.rawNode.Step(&raftpb.Message{Type: raftpb.MsgVoteResp.Enum(),
		From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(nextTerm)}))
	basic := leader.rawNode.BasicStatus()
	require.Equal(t, etcdraft.StateLeader, basic.RaftState)
	leader.isLeader.Store(true)
	leader.peers = map[uint64]Peer{2: {NodeID: 2}}
	leader.voterCount = 2
	response := raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(basic.GetTerm() - 1)}
	leader.recordQuorumAck(response)
	require.True(t, leader.ackTracker.load().IsZero(), "old-term reply cannot refresh the current lease")
	response.Term = proto.Uint64(basic.GetTerm())
	leader.recordQuorumAck(response)
	require.False(t, leader.ackTracker.load().IsZero())
}
