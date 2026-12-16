package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

func TestSnapshotDispatchRejectsLateResultForSameTermAndIndex(t *testing.T) {
	storage := etcdraft.NewMemoryStorage()
	conf := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	const index = 8
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(index), Term: proto.Uint64(1), ConfState: conf,
	}}))
	require.NoError(t, storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(index)}))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{
		ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: storage, Applied: index, MaxInflightMsgs: 16,
	})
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
	require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)
	term := raw.BasicStatus().GetTerm()
	reject := &raftpb.Message{
		Type: raftpb.MsgAppResp.Enum(), To: proto.Uint64(1), From: proto.Uint64(2), Term: proto.Uint64(term),
		Reject: proto.Bool(true), Index: proto.Uint64(raw.Status().Progress[2].Next - 1),
	}
	require.NoError(t, raw.Step(reject))
	first := outgoingSnapshot(t, raw)
	e := &Engine{rawNode: raw, snapshotMemberSince: map[uint64]uint64{2: 6}}
	initial := e.beginSnapshotDispatch(*first)
	require.NotZero(t, initial.sequence)
	require.Zero(t, e.beginSnapshotDispatch(*first).sequence)
	stale := snapshotOutcome(*first, initial)
	e.handleDispatchReport(stale)
	require.Equal(t, tracker.StateProbe, raw.Status().Progress[2].State)

	require.NoError(t, raw.Step(&raftpb.Message{
		Type: raftpb.MsgHeartbeatResp.Enum(), To: proto.Uint64(1), From: proto.Uint64(2), Term: proto.Uint64(term),
	}))
	retry := outgoingSnapshot(t, raw)
	again := e.beginSnapshotDispatch(*retry)
	require.NotEqual(t, initial.sequence, again.sequence)
	require.Equal(t, initial.index, again.index)
	require.Equal(t, initial.term, again.term)
	e.peerDispatchers = map[uint64]*peerQueues{2: {}}
	stale.snapshotRetry = true
	e.handleDispatchReport(stale)
	stale.snapshotFinish = true
	e.handleDispatchReport(stale)
	require.True(t, e.peerDispatchers[2].snapshotRetryAt.IsZero())
	require.Equal(t, tracker.StateSnapshot, raw.Status().Progress[2].State)
	require.Equal(t, again, e.snapshotAttempts[2])

	finish := snapshotOutcome(*retry, again)
	finish.snapshotFinish = true
	e.handleDispatchReport(finish)
	require.Equal(t, tracker.StateProbe, raw.Status().Progress[2].State)
	require.Empty(t, e.snapshotAttempts)
}

func outgoingSnapshot(t *testing.T, raw *etcdraft.RawNode) *raftpb.Message {
	t.Helper()
	rd := raw.Ready()
	raw.Advance(rd)
	for _, msg := range rd.Messages {
		if msg.GetType() == raftpb.MsgSnap {
			return msg
		}
	}
	t.Fatal("no native snapshot message in Ready")
	return nil
}
