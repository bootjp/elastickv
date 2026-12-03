package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func nativeConfigurationLeaderWithInflights(t testing.TB) *Engine {
	t.Helper()
	storage := etcdraft.NewMemoryStorage()
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: uint64Ptr(1), Term: uint64Ptr(1), ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
	}}))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: storage,
		ElectionTick: 10, HeartbeatTick: 1, MaxInflightMsgs: 1024, MaxSizePerMsg: 1024})
	require.NoError(t, err)
	require.NoError(t, raw.Campaign())
	term := raw.BasicStatus().GetTerm()
	require.NoError(t, raw.Step(&raftpb.Message{Type: messageTypePtr(raftpb.MsgVoteResp), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(term)}))
	require.NoError(t, raw.Step(&raftpb.Message{Type: messageTypePtr(raftpb.MsgVoteResp), From: uint64Ptr(3), To: uint64Ptr(1), Term: uint64Ptr(term)}))
	require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)
	require.NoError(t, raw.Step(&raftpb.Message{Type: messageTypePtr(raftpb.MsgAppResp), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(term), Index: uint64Ptr(2)}))
	for range 512 {
		require.NoError(t, raw.Propose([]byte("payload")))
	}
	require.GreaterOrEqual(t, raw.Status().Progress[2].Inflights.Count(), 512)
	return &Engine{rawNode: raw, recoveredIdentity: &WALIdentity{}, nativeConfigurationIndex: 3,
		peers: map[uint64]Peer{1: {NodeID: 1, Address: "n1"}, 2: {NodeID: 2, Address: "n2"}, 3: {NodeID: 3, Address: "n3"}}}
}

func TestNativeConfigurationCaptureDoesNotCloneInflightBuffers(t *testing.T) {
	e := nativeConfigurationLeaderWithInflights(t)
	require.NotNil(t, e.captureApplyNativeConfiguration())
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			e.captureApplyNativeConfiguration()
		}
	})
	require.LessOrEqual(t, result.AllocedBytesPerOp(), int64(4096), "configuration capture must not scale with the inflight ring")
}

func BenchmarkNativeConfigurationCapture(b *testing.B) {
	e := nativeConfigurationLeaderWithInflights(b)
	e.captureApplyNativeConfiguration()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		e.captureApplyNativeConfiguration()
	}
}
