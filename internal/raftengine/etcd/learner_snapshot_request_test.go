package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

func TestMVCCLearnerExplicitSnapshotUsesNativeProgress(t *testing.T) {
	storage := etcdraft.NewMemoryStorage()
	const index = 10
	state := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	snapshot := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(1), ConfState: state},
		Data: encodeSnapshotToken(index, 123)}
	require.NoError(t, storage.ApplySnapshot(snapshot))
	require.NoError(t, storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(index)}))
	raw, err := newRawNode(OpenConfig{NodeID: 1, ElectionTick: 10, HeartbeatTick: 1, MaxSizePerMsg: 1 << 20, MaxInflightMsg: 16}, storage, index)
	require.NoError(t, err)
	advance := func(ready etcdraft.Ready) {
		t.Helper()
		require.NoError(t, storage.Append(ready.Entries))
		if !etcdraft.IsEmptyHardState(ready.HardState) {
			require.NoError(t, storage.SetHardState(ready.HardState))
		}
		raw.Advance(ready)
	}
	require.NoError(t, raw.Campaign())
	for raw.HasReady() {
		advance(raw.Ready())
	}
	term := raw.BasicStatus().GetTerm()
	require.NoError(t, raw.Step(&raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(term)}))
	for raw.HasReady() {
		ready := raw.Ready()
		for _, msg := range ready.Messages {
			require.NotEqual(t, raftpb.MsgSnap, msg.GetType(), "ordinary Raft has an append available")
		}
		advance(ready)
	}
	request := raftengine.LearnerSnapshotRequest{Peer: 2, AddedIndex: 9, Minimum: 9, Participation: [32]byte{1}}
	e := &Engine{rawNode: raw, learnerRequestTerm: term, learnerRequests: []raftengine.LearnerSnapshotRequest{request},
		isLearnerNode: map[uint64]bool{2: true}, snapshotMemberSince: map[uint64]uint64{2: request.AddedIndex + 1}}
	require.NoError(t, e.sendPendingLearnerSnapshots(index))
	if raw.HasReady() {
		ready := raw.Ready()
		for _, msg := range ready.Messages {
			require.NotEqual(t, raftpb.MsgSnap, msg.GetType(), "a stale participation must not send")
		}
		advance(ready)
	}
	e.snapshotMemberSince[2] = request.AddedIndex
	require.NoError(t, e.sendPendingLearnerSnapshots(index))
	require.True(t, raw.HasReady())
	ready := raw.Ready()
	var sent int
	for _, msg := range ready.Messages {
		if msg.GetType() == raftpb.MsgSnap {
			sent++
			require.Equal(t, uint64(2), msg.GetTo())
			require.True(t, proto.Equal(snapshot, msg.GetSnapshot()))
		}
	}
	require.Equal(t, 1, sent)
	require.Equal(t, tracker.StateSnapshot, raw.Status().Progress[2].State)
	require.Equal(t, uint64(index), raw.Status().Progress[2].PendingSnapshot)
	require.False(t, raw.RequestLearnerSnapshot(2, request.Minimum), "a second native attempt must not replace the active attempt")
	advance(ready)
}

func TestCompletedLearnerRequestStopsFurtherSnapshotDemand(t *testing.T) {
	request := raftengine.LearnerSnapshotRequest{Peer: 2, AddedIndex: 9, Minimum: 9, Participation: [32]byte{1}}
	e := &Engine{
		learnerRequests:      []raftengine.LearnerSnapshotRequest{request},
		snapshotDemandByPeer: map[uint64]uint64{2: 9, 3: 15},
		learnerSnapshotSends: map[uint64]learnerSnapshotSend{2: {participation: request.Participation}},
	}
	e.replaceLearnerSnapshotRequests(nil)
	require.Empty(t, e.learnerRequests)
	require.NotContains(t, e.snapshotDemandByPeer, uint64(2))
	require.NotContains(t, e.learnerSnapshotSends, uint64(2))
	require.Equal(t, uint64(15), e.snapshotDemandByPeer[3])
}
