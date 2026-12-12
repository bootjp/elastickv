package etcd

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func identityElectionEngine(t *testing.T, id uint64) *Engine {
	t.Helper()
	storage := etcdraft.NewMemoryStorage()
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
	}}))
	storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)})
	e := &Engine{nodeID: id, storage: storage, rawNode: mustRawNode(t, storage, id), applied: 1, leaderReady: make(chan struct{}),
		fsm: &testStateMachine{}, recoveredIdentity: identityFixture(), voterCount: 3,
		transport: NewGRPCTransport(nil), peers: map[uint64]Peer{}, peerDispatchers: map[uint64]*peerQueues{},
		pendingProposals: map[uint64]proposalRequest{}, pendingReads: map[uint64]readRequest{}, pendingConfigs: map[uint64]adminRequest{}}
	t.Cleanup(func() { require.NoError(t, e.transport.Close()) })
	e.configIndex.Store(1)
	for peer := uint64(1); peer <= 3; peer++ {
		e.peers[peer] = Peer{NodeID: peer, ID: fmt.Sprint(peer), Address: fmt.Sprintf("127.0.0.1:%d", 7000+peer)}
		if peer != id {
			e.peerDispatchers[peer] = &peerQueues{normal: make(chan dispatchRequest, 128), heartbeat: make(chan dispatchRequest, 128), readIndexResp: make(chan dispatchRequest, 128)}
		}
	}
	e.refreshStatus()
	return e
}

func TestProtectedStartupReplayDoesNotPublishIntermediateReady(t *testing.T) {
	protected := OpenConfig{RecoveredAdmission: func(RecoveredState) error { return nil }}
	require.True(t, protectedStartupReplayRequired(protected, 100, 100, 103), "ordinary crash replay must stay closed")
	require.True(t, protectedStartupReplayRequired(protected, 100, 103, 103), "configuration replay must stay closed")
	require.False(t, protectedStartupReplayRequired(protected, 103, 103, 103))
	e := identityElectionEngine(t, 1)
	e.startupAdmissionReplay = true
	e.nativeConfigurationIndex = 1
	e.configIndex.Store(3) // The recovered FSM has two later committed learner adds.
	called := 0
	e.recoveredAdmission = func(RecoveredState) error { called++; return nil }
	e.admissionChanged = func() {}
	rd := etcdraft.Ready{
		CommittedEntries: []*raftpb.Entry{{Index: proto.Uint64(2), Term: proto.Uint64(1), Type: raftpb.EntryNormal.Enum(), Data: []byte("replayed")}},
		Messages:         []*raftpb.Message{{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2)}},
	}
	require.NoError(t, e.applyAndDispatchReady(rd))
	require.Equal(t, uint64(2), e.applied)
	require.Zero(t, called)
	require.Empty(t, e.peerDispatchers[2].heartbeat)
	require.Error(t, e.publishRecoveredAdmission())

	// No intermediate Ready may seed admission; the owner clears the fence
	// only after RawNode and the FSM both reach the durable configuration.
	e.nativeConfigurationIndex = 3
	e.configIndex.Store(1)
	e.startupAdmissionReplay = false
	require.NoError(t, e.reconcileIdentityAdmission())
	require.Equal(t, 1, called)
}

func TestPipelineSnapshotRecoveryWaitsForAppliedNativeCommit(t *testing.T) {
	t.Parallel()
	e := identityElectionEngine(t, 1)
	e.peers[4] = Peer{NodeID: 4, ID: "4", Address: "127.0.0.1:7004"}
	var states []RecoveredState
	e.recoveredAdmission = func(state RecoveredState) error {
		states = append(states, state)
		return nil
	}
	e.pipelineSnapshotRecoveryPending = true
	e.snapshotTransition.Store(true)
	e.applied = 0
	require.NoError(t, e.completePipelineSnapshotRecovery())
	require.Empty(t, states)
	require.True(t, e.pipelineSnapshotRecoveryPending)
	require.True(t, e.snapshotTransition.Load())

	e.applied = e.rawNode.BasicStatus().GetCommit()
	require.NoError(t, e.completePipelineSnapshotRecovery())
	require.Len(t, states, 1)
	require.Equal(t, e.applied, states[0].AppliedIndex())
	require.Len(t, states[0].Peers(), 3)
	require.False(t, e.pipelineSnapshotRecoveryPending)
	require.False(t, e.snapshotTransition.Load())
	require.NoError(t, e.completePipelineSnapshotRecovery())
	require.Len(t, states, 1)
}

func TestPipelineSnapshotRecoveryFailureRemainsClosed(t *testing.T) {
	t.Parallel()
	e := identityElectionEngine(t, 1)
	e.recoveredIdentity = nil
	e.recoveredAdmission = func(RecoveredState) error { return nil }
	e.pipelineSnapshotRecoveryPending = true
	e.snapshotTransition.Store(true)
	require.ErrorIs(t, e.completePipelineSnapshotRecovery(), ErrWALIdentity)
	require.True(t, e.pipelineSnapshotRecoveryPending)
	require.True(t, e.snapshotTransition.Load())
}

func TestIdentityReconciliationAllowsProtectedElection(t *testing.T) {
	t.Parallel()
	nodes := map[uint64]*Engine{}
	ready := map[uint64]bool{}
	calls := map[uint64]int{}
	for id := uint64(1); id <= 3; id++ {
		e := identityElectionEngine(t, id)
		e.admissionChanged = func() { ready[id] = false }
		e.recoveredAdmission = func(state RecoveredState) error {
			require.False(t, ready[id])
			require.GreaterOrEqual(t, state.AppliedIndex(), state.HardState().GetCommit())
			ready[id] = true // models IdentityReady only, never Control/Data
			calls[id]++
			return nil
		}
		require.NoError(t, e.reconcileIdentityAdmission())
		nodes[id] = e
	}
	require.NoError(t, nodes[1].rawNode.Campaign())
	for round := 0; round < 20; round++ {
		for id, e := range nodes {
			require.NoError(t, e.drainReady())
			for target, queues := range e.peerDispatchers {
				for _, queue := range []chan dispatchRequest{queues.normal, queues.heartbeat, queues.readIndexResp} {
					for len(queue) > 0 {
						require.True(t, ready[id], "dispatch before reconciliation")
						req := <-queue
						require.NoError(t, nodes[target].rawNode.Step(&req.msg))
						require.NoError(t, req.Close())
					}
				}
			}
		}
	}
	require.Equal(t, raftengine.StateLeader, nodes[1].State())
	for id, e := range nodes {
		require.True(t, ready[id])
		require.Greater(t, calls[id], 1, "term/role changes must revalidate")
		require.Equal(t, uint64(2), e.status.Term)
	}
}

func TestIdentityReconciliationBlocksDispatchUntilCallbackCompletes(t *testing.T) {
	t.Parallel()
	for _, reject := range []bool{false, true} {
		t.Run(fmt.Sprint(reject), func(t *testing.T) {
			e := identityElectionEngine(t, 1)
			e.admissionChanged = func() {}
			entered, release := make(chan struct{}), make(chan struct{})
			denied := errors.New("policy revalidation failed")
			e.recoveredAdmission = func(RecoveredState) error {
				close(entered)
				<-release
				if reject {
					return denied
				}
				return nil
			}
			require.NoError(t, e.rawNode.Campaign())
			done := make(chan error, 1)
			go func() { done <- e.drainReady() }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("reconciliation not reached")
			}
			assertIdentityDispatchEmpty(t, e)
			close(release)
			select {
			case err := <-done:
				if reject {
					require.ErrorIs(t, err, denied)
				} else {
					require.NoError(t, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("drain did not complete")
			}
			if reject {
				assertIdentityDispatchEmpty(t, e)
				require.True(t, e.admissionDirty)
			} else {
				require.NotEmpty(t, e.peerDispatchers[2].heartbeat)
			}
		})
	}
}

func assertIdentityDispatchEmpty(t *testing.T, e *Engine) {
	t.Helper()
	for _, q := range e.peerDispatchers {
		require.Empty(t, q.normal)
		require.Empty(t, q.heartbeat)
	}
}
