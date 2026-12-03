package etcd

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/runtimehealth"
	"github.com/stretchr/testify/require"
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
	nodes, peers := newTransportTestNodes(t, 2)
	leader, learner := nodes[0], nodes[1]
	startTransportTestServers(nodes, peers)
	t.Cleanup(func() { cleanupTransportTestNodes(t, nodes) })
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	require.NoError(t, openTransportTestNode(ctx, leader, peers[:1], true))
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
	waitForConfigSize(t, learner.engine, 2)

	write, err := leader.engine.Propose(ctx, []byte("pause learner apply"))
	require.NoError(t, err)
	select {
	case <-fsm.started:
	case <-ctx.Done():
		t.Fatal("learner did not start applying the write")
	}
	require.Eventually(t, func() bool {
		return leader.engine.Status().PerPeer[learner.peer.NodeID].Match >= write.CommitIndex
	}, 5*time.Second, 10*time.Millisecond)
	require.Less(t, learner.engine.Status().AppliedIndex, write.CommitIndex)

	probe, stop := context.WithTimeout(ctx, 350*time.Millisecond)
	defer stop()
	_, err = leader.engine.PromoteLearner(probe, learner.peer.ID, add, write.CommitIndex, false)
	require.ErrorIs(t, err, errPromoteLearnerNotCaughtUp)
	unblock()
	requireLearnerPromoted(t, ctx, leader.engine, learner.peer.ID, add, write.CommitIndex)
}
