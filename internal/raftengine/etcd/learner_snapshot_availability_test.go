package etcd

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/runtimehealth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

type gatedLearnerSnapshotFSM struct {
	*testStateMachine
	started chan<- string
	release <-chan struct{}
	nodeID  string
}

func (f gatedLearnerSnapshotFSM) Snapshot() (Snapshot, error) {
	snapshot, err := f.testStateMachine.Snapshot()
	if err != nil || len(f.Applied()) == 0 {
		return snapshot, err
	}
	return gatedLearnerSnapshot{snapshot, f.started, f.release, f.nodeID}, nil
}

type gatedLearnerSnapshot struct {
	Snapshot
	started chan<- string
	release <-chan struct{}
	nodeID  string
}

func (s gatedLearnerSnapshot) WriteTo(w io.Writer) (int64, error) {
	s.started <- s.nodeID
	<-s.release
	return s.Snapshot.WriteTo(w)
}

func TestLearnerSnapshotKeepsVotersServing(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "1000000")
	nodes, peers := newTransportTestNodes(t, 4)
	voters, learner := nodes[:3], nodes[3]
	startTransportTestServers(nodes, peers)
	t.Cleanup(func() { cleanupTransportTestNodes(t, nodes) })
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	started := make(chan string, len(voters)*8)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	probes := make([]*runtimehealth.Probe, 0, len(voters))
	for _, node := range voters {
		engine, err := Open(ctx, OpenConfig{
			NodeID: node.peer.NodeID, LocalID: node.peer.ID, LocalAddress: node.peer.Address,
			DataDir: node.dir, Peers: peers[:3], Bootstrap: true, Transport: node.transport,
			StateMachine: gatedLearnerSnapshotFSM{node.fsm, started, release, node.peer.ID},
		})
		require.NoError(t, err)
		node.engine = engine
		probe := runtimehealth.New(node.peer.ID)
		probe.SetSources([]runtimehealth.Source{{Engine: func() runtimehealth.Engine { return engine }}})
		probe.MarkServing()
		probes = append(probes, probe)
	}
	leader := waitForLeaderNode(t, voters)
	_, err := leader.engine.Propose(ctx, []byte("before learner"))
	require.NoError(t, err)
	learner.joinAsLearner = true
	require.NoError(t, openTransportTestNode(ctx, learner, peers, false))
	require.Eventually(t, func() bool {
		for _, probe := range probes {
			if !probe.Evaluate(ctx).Ready {
				return false
			}
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)

	add := make(chan error, 1)
	go func() {
		_, err := leader.engine.AddLearner(ctx, learner.peer.ID, learner.peer.Address, 0)
		add <- err
	}()
	select {
	case id := <-started:
		if id != leader.peer.ID {
			t.Errorf("snapshot built by follower %s", id)
		}
	case <-ctx.Done():
		t.Fatal("learner did not trigger snapshot generation")
	}
	t.Log("snapshot serialization blocked after the configuration committed")
	for _, node := range voters {
		t.Logf("%s: %+v", node.peer.ID, node.engine.Status())
	}
	request, stop := context.WithTimeout(ctx, 750*time.Millisecond)
	defer stop()
	write, err := leader.engine.Propose(request, []byte("during learner snapshot"))
	require.NoError(t, err, "existing quorum must accept writes during snapshot serialization")
	read, err := leader.engine.LinearizableRead(request)
	require.NoError(t, err)
	require.GreaterOrEqual(t, read, write.CommitIndex)
	for _, probe := range probes {
		require.True(t, probe.Evaluate(ctx).Ready)
	}
	require.NoError(t, <-add)
	addIndex := leader.engine.Status().ConfigurationIndex
	_, err = leader.engine.PromoteLearner(ctx, learner.peer.ID, addIndex, write.CommitIndex, false)
	require.ErrorIs(t, err, errPromoteLearnerNotCaughtUp)

	// Restart a voter whose WAL has the configuration and acknowledged
	// writes, while the only new snapshot is still being generated.
	follower := voters[0]
	if follower == leader {
		follower = voters[1]
	}
	require.Eventually(t, func() bool {
		return follower.engine.Status().AppliedIndex >= write.CommitIndex
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, follower.engine.Close())
	follower.fsm = &testStateMachine{}
	require.NoError(t, openTransportTestNode(ctx, follower, nil, false))
	require.Eventually(t, func() bool {
		return follower.engine.Status().AppliedIndex >= write.CommitIndex
	}, 5*time.Second, 10*time.Millisecond)
	want := [][]byte{[]byte("before learner"), []byte("during learner snapshot")}
	require.Equal(t, want, follower.fsm.Applied())
	waitForConfigSize(t, follower.engine, 4)

	unblock()
	require.Eventually(t, func() bool {
		return learner.engine.Status().AppliedIndex >= write.CommitIndex
	}, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, want, learner.fsm.Applied())
	requireLearnerPromoted(t, ctx, leader.engine, learner.peer.ID, addIndex, write.CommitIndex)
	waitForConfigSize(t, learner.engine, 4)
	requireTransportNodeSuffrage(t, ctx, learner, SuffrageVoter, 4)
	_, err = leader.engine.RemoveServer(ctx, learner.peer.ID, 0)
	require.NoError(t, err)
	requireTransportNodesConfigSize(t, ctx, voters, 3)
	require.Empty(t, started, "promotion and removal do not serialize a new FSM snapshot")
	require.NoError(t, follower.engine.Close())
	follower.fsm = &testStateMachine{}
	require.NoError(t, openTransportTestNode(ctx, follower, nil, false))
	waitForConfigSize(t, follower.engine, 3)
	require.Equal(t, want, follower.fsm.Applied())
}

type pausedLearnerApply struct {
	*testStateMachine
	started chan struct{}
	release <-chan struct{}
}

func (f pausedLearnerApply) Apply(data []byte) any {
	if string(data) == "pause learner apply" {
		close(f.started)
		<-f.release
	}
	return f.testStateMachine.Apply(data)
}

func TestPromoteLearnerRequiresFSMApplyAfterLogMatch(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	nodes, peers := newTransportTestNodes(t, 3)
	voters, learner := nodes[:2], nodes[2]
	startTransportTestServers(nodes, peers)
	t.Cleanup(func() { cleanupTransportTestNodes(t, nodes) })
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	require.NoError(t, openTransportTestNodes(ctx, voters, peers[:2]))
	leader := waitForLeaderNode(t, voters)
	follower := voters[0]
	if follower == leader {
		follower = voters[1]
	}
	fsm := pausedLearnerApply{testStateMachine: learner.fsm, started: make(chan struct{}), release: release}
	engine, err := Open(ctx, OpenConfig{
		NodeID: learner.peer.NodeID, LocalID: learner.peer.ID, LocalAddress: learner.peer.Address,
		DataDir: learner.dir, Peers: peers, JoinAsLearner: true, Transport: learner.transport, StateMachine: fsm,
	})
	require.NoError(t, err)
	learner.engine = engine
	learner.adminEngine.Store(engine)
	add, err := leader.engine.AddLearner(ctx, learner.peer.ID, learner.peer.Address, 0)
	require.NoError(t, err)
	waitForConfigSize(t, learner.engine, 3)

	// Hold the other voter's ACK at the leader's transport ingress. The
	// learner can acknowledge the durable append before the quorum commits it.
	target := add + 1
	ack := newInflightGate(t)
	leader.transport.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
		if msg.GetFrom() == follower.peer.NodeID && msg.GetType() == raftpb.MsgAppResp && !msg.GetReject() && msg.GetIndex() >= target {
			ack.hold()
		}
		return leader.engine.handleTransportMessage(ctx, msg)
	})
	var writeIndex uint64
	done := startInflightCaller(t, cancel, []*inflightGate{ack}, func() error {
		write, err := leader.engine.Propose(ctx, []byte("pause learner apply"))
		if err == nil {
			writeIndex = write.CommitIndex
		}
		return err
	})
	ack.wait(t)
	require.Eventually(t, func() bool {
		view := leader.engine.Status()
		return view.CommitIndex < target && view.PerPeer[learner.peer.NodeID].Match == target
	}, 5*time.Second, 10*time.Millisecond)
	ack.open()
	require.NoError(t, <-done)
	require.Equal(t, target, writeIndex)
	select {
	case <-fsm.started:
	case <-ctx.Done():
		t.Fatal("learner did not start applying the write")
	}
	status, err := leader.transport.learnerStatus(ctx, learner.peer)
	require.NoError(t, err)
	require.Equal(t, leader.engine.Status().Term, status.GetTerm())
	require.Equal(t, leader.peer.ID, status.GetLeaderId())
	require.Less(t, status.GetAppliedIndex(), target)

	progress := leader.engine.Status().PerPeer[learner.peer.NodeID]
	require.True(t, progress.RecentActive)
	require.Equal(t, target, progress.Match)
	// A probe deadline can also expire during its status RPC. Require an
	// observation that explicitly reports the learner's lagging applied index.
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		probe, stop := context.WithTimeout(ctx, 110*time.Millisecond)
		defer stop()
		_, err := leader.engine.PromoteLearner(probe, learner.peer.ID, add, target, false)
		require.ErrorIs(check, err, errPromoteLearnerNotCaughtUp)
		require.ErrorContains(check, err, fmt.Sprintf("applied=%d want>=%d", status.GetAppliedIndex(), target))
	}, time.Second, time.Millisecond)
	unblock()
	requireLearnerPromoted(t, ctx, leader.engine, learner.peer.ID, add, target)
}

// An append can carry both a new entry and the commit that makes it
// applicable. Inspect the dispatch queue from inside Apply, then again
// after the whole Ready has drained.
func TestCommittedAppendACKWaitsForApply(t *testing.T) {
	e := identityElectionEngine(t, 1)
	e.recoveredIdentity = nil
	e.raftCutoverIndex = orInertCutover(nil)
	e.persist = &asyncAppendRecordingStorage{}
	replies := e.peerDispatchers[2].normal
	applied := false
	e.fsm = &commitReplyFSM{onApply: func() any {
		require.Empty(t, replies)
		applied = true
		return nil
	}}
	entry := nativeReceivedEntries(2, 2, 2)[0]
	entry.Data = encodeProposalEnvelope(0, []byte("committed append"))
	require.NoError(t, e.stepPeerAndCaptureCommit(commitTestAppend(2, 1, 1, 1, 2, entry)))
	require.NoError(t, e.drainReady())
	require.True(t, applied)
	require.EqualValues(t, 2, e.applied)
	require.Len(t, replies, 1)
	reply := <-replies
	require.Equal(t, raftpb.MsgAppResp, reply.msg.GetType())
	require.False(t, reply.msg.GetReject())
	require.EqualValues(t, 2, reply.msg.GetIndex())
	require.NoError(t, reply.Close())
}
