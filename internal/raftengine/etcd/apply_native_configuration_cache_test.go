package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func configurationCacheFixture(t *testing.T) *Engine {
	t.Helper()
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: etcdraft.NewMemoryStorage(), ElectionTick: 10, HeartbeatTick: 1, MaxInflightMsgs: 1})
	require.NoError(t, err)
	require.NoError(t, raw.Bootstrap([]etcdraft.Peer{{ID: 1}, {ID: 2}}))
	return &Engine{rawNode: raw, recoveredIdentity: &WALIdentity{}, nativeConfigurationIndex: 2,
		peers: map[uint64]Peer{1: {NodeID: 1, Address: "n1"}, 2: {NodeID: 2, Address: "n2"}, 3: {NodeID: 3, Address: "n3"}}}
}

func TestNativeConfigurationCacheTracksJointAndLearnerTransitions(t *testing.T) {
	t.Parallel()
	e := configurationCacheFixture(t)
	before := e.captureApplyNativeConfiguration()
	_, err := e.applyNativeConfChange(&raftpb.ConfChange{Type: confChangeTypePtr(raftpb.ConfChangeAddLearnerNode), NodeId: uint64Ptr(3)}, 3)
	require.NoError(t, err)
	learner := e.captureApplyNativeConfiguration()
	require.Equal(t, []uint64{3}, learner.Learners)
	_, err = e.applyNativeConfChange(&raftpb.ConfChangeV2{Transition: raftpb.ConfChangeTransitionJointExplicit.Enum(), Changes: []*raftpb.ConfChangeSingle{
		{Type: confChangeTypePtr(raftpb.ConfChangeAddNode), NodeId: uint64Ptr(3)},
		{Type: confChangeTypePtr(raftpb.ConfChangeAddLearnerNode), NodeId: uint64Ptr(2)},
	}}, 4)
	require.NoError(t, err)
	joint := e.captureApplyNativeConfiguration()
	require.Equal(t, []uint64{1, 3}, joint.Voters)
	require.Equal(t, []uint64{1, 2}, joint.VotersOutgoing)
	require.Equal(t, []uint64{2}, joint.LearnersNext)
	require.False(t, joint.AutoLeave)
	_, err = e.applyNativeConfChange(&raftpb.ConfChangeV2{}, 5)
	require.NoError(t, err)
	left := e.captureApplyNativeConfiguration()
	require.Equal(t, []uint64{1, 3}, left.Voters)
	require.Equal(t, []uint64{2}, left.Learners)
	require.Empty(t, left.VotersOutgoing)
	require.Empty(t, left.LearnersNext)
	require.False(t, left.AutoLeave)
	require.EqualValues(t, 5, left.Index)
	require.Equal(t, []uint64{1, 2}, before.Voters)
	require.Empty(t, before.Learners)
	left.Voters[0] = 99
	e.peers[1] = Peer{NodeID: 1, Address: "changed"}
	again := e.captureApplyNativeConfiguration()
	require.Equal(t, []uint64{1, 3}, again.Voters)
	require.Equal(t, "changed", again.Members[0].Address, "peer metadata is never cached")
	require.Equal(t, "n1", before.Members[0].Address)
}

func TestNativeConfigurationCacheInvalidatesBeforeSnapshotPublication(t *testing.T) {
	t.Parallel()
	e := configurationCacheFixture(t)
	before := e.captureApplyNativeConfiguration()
	require.NoError(t, e.stepRawNode(&raftpb.Message{Type: messageTypePtr(raftpb.MsgSnap), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(3),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: uint64Ptr(100), Term: uint64Ptr(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 3}, Learners: []uint64{2}}}}}))
	after := e.captureApplyNativeConfiguration()
	require.EqualValues(t, 2, after.Index, "durable configuration publication has not occurred")
	require.Equal(t, []uint64{1, 3}, after.Voters, "the native roster already changed at Snapshot Step")
	require.Equal(t, []uint64{2}, after.Learners)
	require.Equal(t, []uint64{1, 2}, before.Voters)
}

func TestNativeConfigurationCacheTracksRawNodeReplacement(t *testing.T) {
	t.Parallel()
	e := configurationCacheFixture(t)
	before := e.captureApplyNativeConfiguration()
	replacement, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: etcdraft.NewMemoryStorage(), ElectionTick: 10, HeartbeatTick: 1, MaxInflightMsgs: 1})
	require.NoError(t, err)
	require.NoError(t, replacement.Bootstrap([]etcdraft.Peer{{ID: 1}, {ID: 3}}))
	e.rawNode = replacement
	after := e.captureApplyNativeConfiguration()
	require.Equal(t, before.Index, after.Index)
	require.Equal(t, []uint64{1, 3}, after.Voters)
	require.Equal(t, []uint64{1, 2}, before.Voters)
}
