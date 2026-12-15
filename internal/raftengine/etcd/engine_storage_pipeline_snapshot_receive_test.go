package etcd

import (
	"crypto/sha256"
	"io"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestEnginePipelineDeferredSnapshotParticipationChange(t *testing.T) {
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{3}, Participation: [32]byte{8}}
	receiver, sender := waitingLearnerPeerKeys(t, request)
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	message, err := sender.sign(raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2),
		To: proto.Uint64(1), Snapshot: &snapshot}, mvccPeerParticipation{From: request.Participation}, sha256.Sum256(snapshot.Data))
	require.NoError(t, err)

	for _, tc := range []struct {
		name            string
		recoveryPending bool
	}{{"idle", false}, {"recovering", true}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newPipelineAdmissionFixture(t)
			e.peerMVCCAuth = receiver
			e.fsm = &promotionReceiptTestFSM{request: request}
			conf := &raftpb.ConfState{Voters: []uint64{1, 2}}
			e.mvccPeerConf.Store(conf)
			require.NoError(t, e.verifyMVCCPeerPayload(t.Context(), message))
			p := e.storagePipeline
			p.persist = &nativeRaftStorage{mvccJournal: &mvccWALJournal{}}
			p.diskOutstanding = 1
			require.NoError(t, e.consumePipelineIngress(pipelineIngress{message: message}))
			require.Len(t, p.deferredSnapshots, 1)
			require.True(t, e.snapshotTransition.Load())

			// The sender's participation expires before the owner retries Step.
			e.mvccPeerView.Store(&mvccPeerParticipationView{conf: conf})
			require.ErrorIs(t, e.verifyMVCCPeerPayload(t.Context(), message), errMVCCPeerParticipation)
			p.diskOutstanding = 0
			e.pipelineSnapshotRecoveryPending = tc.recoveryPending
			consumed, err := e.consumeDeferredPipelineSnapshot()
			require.NoError(t, err)
			require.True(t, consumed)
			require.Empty(t, p.deferredSnapshots)
			require.Equal(t, tc.recoveryPending, e.snapshotTransition.Load())
		})
	}
}

func TestEnginePipelineOldTermSnapshotReceiptStillAppliesSnapshot(t *testing.T) {
	c := newNativeSnapshotCluster(t, "", "save")
	c.dropThird = true
	index := c.propose(t, []byte("snapshot-term-two"))
	c.pumpUntil(t, func() bool { first, _ := c.nodes[0].engine.storage.FirstIndex(); return first > index }, "snapshot checkpoint")
	c.gates[2].minimum.Store(index)
	c.dropThird = false
	c.pumpUntil(t, func() bool { return c.gates[2].used.Load() }, "held native SaveSnap")
	c.requireReceiverHeartbeats(t, func() { require.Less(t, c.ackThird.Load(), index) })
	c.dropThird = true
	e := c.nodes[2].engine
	require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{Type: messageTypePtr(raftpb.MsgHeartbeat),
		From: proto.Uint64(2), To: proto.Uint64(3), Term: proto.Uint64(99), Commit: proto.Uint64(index)}))
	c.pumpUntil(t, func() bool { return e.Status().Term == 99 }, "higher native term before snapshot receipt")
	c.gates[2].unblock()
	c.pumpUntil(t, func() bool { return e.AppliedIndex() >= index }, "old-term snapshot publication")
	require.Equal(t, index, e.nativeConfigurationIndex)
	require.Equal(t, index, e.currentConfigIndex())
	require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{Type: messageTypePtr(raftpb.MsgApp),
		From: proto.Uint64(2), To: proto.Uint64(3), Term: proto.Uint64(99), Index: proto.Uint64(index), LogTerm: proto.Uint64(2), Commit: proto.Uint64(index + 1),
		Entries: []*raftpb.Entry{{Type: entryTypePtr(raftpb.EntryNormal), Index: proto.Uint64(index + 1), Term: proto.Uint64(99),
			Data: encodeProposalEnvelope(1000, []byte("after-old-term-snapshot-receipt"))}}}))
	c.pumpUntil(t, func() bool { return e.AppliedIndex() == index+1 }, "new-term apply after the genuine stale snapshot response")
	require.Equal(t, [][]byte{[]byte("snapshot-term-two"), []byte("after-old-term-snapshot-receipt")}, c.fsms[2].Applied())
	require.NoError(t, e.Close())
	state, _, err := e.storage.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(99), state.GetTerm())
	require.Equal(t, index+1, state.GetCommit())
	require.Empty(t, e.storagePipeline.snapshotPins)
}

func TestEnginePipelineReceivedSnapshotWaitsForActualEarlierApply(t *testing.T) {
	c := newNativeSnapshotCluster(t, "", "apply")
	c.gates[2].minimum.Store(3)
	old := c.propose(t, []byte("earlier-held-data"))
	c.pumpUntil(t, func() bool { return c.gates[2].used.Load() }, "older native Apply")
	c.dropThird = true
	// Keep the next data append partitioned until the snapshot has arrived.
	c.dropAppendThird = true
	newIndex := c.propose(t, []byte("snapshot-newer-data"))
	c.pumpUntil(t, func() bool { first, _ := c.nodes[0].engine.storage.FirstIndex(); return first > newIndex }, "newer checkpoint")
	c.dropThird = false
	// The blocked follower cannot return the probes that normally trigger
	// catch-up. Deliver the actual compacted leader checkpoint on its transport.
	leader := c.nodes[0].engine
	snap, err := leader.storage.Snapshot()
	require.NoError(t, err)
	require.NoError(t, leader.transport.Dispatch(t.Context(), raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
		Term: proto.Uint64(leader.Status().Term), Snapshot: snap,
	}))
	c.requireReceiverHeartbeats(t, func() {
		require.Less(t, c.nodes[2].engine.AppliedIndex(), old)
		require.Zero(t, c.fsms[2].restores.Load(), "restore overtook an executing earlier Apply")
		require.Less(t, c.ackThird.Load(), newIndex)
	})
	c.gates[2].unblock()
	c.pumpUntil(t, func() bool { return c.nodes[2].engine.AppliedIndex() >= newIndex }, "ordered restore after actual Apply")
	require.Positive(t, c.fsms[2].restores.Load())
	require.Equal(t, [][]byte{[]byte("earlier-held-data"), []byte("snapshot-newer-data")}, c.fsms[2].Applied())
}

func TestStableSnapshotRosterCannotAttestJointBaseline(t *testing.T) {
	state := raftbootstrap.ConfState{Voters: []uint64{1, 2}, VotersOutgoing: []uint64{1, 2, 3}, LearnersNext: []uint64{3}}
	peers := []Peer{{NodeID: 1, Suffrage: SuffrageVoter}, {NodeID: 2, Suffrage: SuffrageVoter}, {NodeID: 3, Suffrage: SuffrageVoter}}
	require.ErrorIs(t, ValidateSnapshotSuffrage(peers, state), raftbootstrap.ErrInconsistent)
}

func TestEnginePipelineRejectsSnapshotPeerRoleBeforeSave(t *testing.T) {
	for _, joint := range []bool{false, true} {
		name := "stable"
		if joint {
			name = "joint"
		}
		t.Run(name, func(t *testing.T) { checkPipelineRejectedSnapshotRole(t, joint) })
	}
}

func checkPipelineRejectedSnapshotRole(t *testing.T, joint bool) {
	t.Helper()
	smallReceivedWAL(t)
	baseline := raftbootstrap.ConfState{Voters: []uint64{1, 2, 3}}
	c := newNativeSnapshotClusterWithHook(t, "", "", nil, func(engine *Engine, i int) {
		if i == 2 {
			engine.validateReceivedSnapshot = func(peers []Peer, _ SnapshotCut, _ io.Reader) error {
				return ValidateSnapshotSuffrage(peers, baseline)
			}
		}
	})
	c.dropThird = true
	receiver := c.nodes[2]
	c.failures[3] = raftbootstrap.ErrInconsistent
	before, err := wal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(receiver.dir, walDirName))
	require.NoError(t, err)
	index := c.propose(t, []byte("committed on quorum"))
	leader := c.nodes[0].engine
	c.pumpUntil(t, func() bool { first, _ := leader.storage.FirstIndex(); return first > index }, "source checkpoint")
	s, err := leader.storage.Snapshot()
	require.NoError(t, err)
	candidate := proto.CloneOf(s)
	candidate.Metadata.ConfState.Voters = []uint64{1, 3}
	candidate.Metadata.ConfState.Learners = []uint64{2}
	if joint {
		candidate.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1, 2}, VotersOutgoing: []uint64{1, 2, 3}, LearnersNext: []uint64{3}}
	}
	_ = leader.transport.Dispatch(t.Context(), raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(3), Term: proto.Uint64(leader.Status().Term), Snapshot: candidate})
	c.pumpUntil(t, func() bool { return receiver.engine.Err() != nil || receiver.engine.AppliedIndex() >= index }, "role preflight")
	require.ErrorIs(t, receiver.engine.Close(), raftbootstrap.ErrInconsistent)
	require.Zero(t, c.fsms[2].restores.Load())
	require.Less(t, c.ackThird.Load(), index)
	for range 2 {
		cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(receiver.dir, walDirName))
		require.NoError(t, err)
		require.True(t, proto.Equal(before[len(before)-1], cuts[len(cuts)-1]))
		fsm := &testStateMachine{}
		node, err := Open(t.Context(), OpenConfig{NodeID: 3, LocalID: receiver.peer.ID, LocalAddress: receiver.peer.Address, DataDir: receiver.dir, StateMachine: fsm})
		require.NoError(t, err)
		require.Less(t, node.AppliedIndex(), index)
		require.NoError(t, node.Close())
	}
}
