package etcd

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Deliver only this link, in FIFO order within each dispatch lane. The other
// voter's queued messages stay in their original production channels.
func drainDispatchLink(t *testing.T, a, b *Engine) {
	t.Helper()
	for range 20 {
		moved := false
		for _, source := range []*Engine{a, b} {
			target := a
			if source == a {
				target = b
			}
			require.NoError(t, source.drainReady())
			q := source.peerDispatchers[target.nodeID]
			for _, lane := range []chan dispatchRequest{q.heartbeat, q.readIndexResp, q.normal} {
				for len(lane) > 0 {
					req := <-lane
					require.NoError(t, target.rawNode.Step(&req.msg))
					require.NoError(t, req.Close())
					moved = true
				}
			}
		}
		if !moved {
			return
		}
	}
	t.Fatal("Raft link did not quiesce")
}

func TestDispatchHeartbeatOverloadPreservesInflightAppend(t *testing.T) {
	leader, slow, healthy := identityElectionEngine(t, 1), identityElectionEngine(t, 2), identityElectionEngine(t, 3)
	for _, node := range []*Engine{leader, slow, healthy} {
		node.raftCutoverIndex = orInertCutover(nil)
	}
	leader.dispatchReportCh = make(chan dispatchReport, 8)
	require.NoError(t, leader.rawNode.Campaign())
	drainDispatchLink(t, leader, slow)
	drainDispatchLink(t, leader, healthy)
	drainDispatchLink(t, leader, slow)
	q := leader.peerDispatchers[2]
	q.heartbeat = make(chan dispatchRequest, 1)
	index := commitWithDispatchGates(t, leader, healthy)
	require.Less(t, slow.applied, index)
	read := readRequest{ctx: t.Context(), id: leader.nextID(), done: make(chan readResult, 1)}
	leader.handleRead(read)
	require.NoError(t, leader.drainReady())
	require.Empty(t, read.done)
	require.Len(t, q.heartbeat, 1)

	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	require.NoError(t, leader.drainReady())
	require.Equal(t, uint64(1), leader.DispatchDropCount())
	before := leader.rawNode.Status().Progress[2]
	require.Equal(t, tracker.StateReplicate, before.State)
	require.Equal(t, 1, before.Inflights.Count())
	for len(leader.dispatchReportCh) > 0 {
		leader.handleDispatchReport(<-leader.dispatchReportCh)
	}
	after := leader.rawNode.Status().Progress[2]
	drainDispatchLink(t, leader, healthy)
	require.Len(t, read.done, 1)
	require.Equal(t, readResult{index: index}, <-read.done)
	// Release the earlier ReadIndex heartbeat alone, while the append stays queued.
	probe := <-q.heartbeat
	require.NotEmpty(t, probe.msg.Context)
	require.NoError(t, slow.rawNode.Step(&probe.msg))
	require.NoError(t, probe.Close())
	require.NoError(t, slow.drainReady())
	replies := slow.peerDispatchers[1].readIndexResp
	require.Len(t, replies, 1)
	reply := <-replies
	require.Equal(t, raftpb.MsgHeartbeatResp, reply.msg.GetType())
	require.Equal(t, probe.msg.Context, reply.msg.Context)
	require.NoError(t, leader.rawNode.Step(&reply.msg))
	require.NoError(t, reply.Close())
	require.NoError(t, leader.drainReady())

	var entries []uint64
	for len(q.normal) > 0 {
		req := <-q.normal
		for _, entry := range req.msg.Entries {
			entries = append(entries, entry.GetIndex())
		}
		require.NoError(t, slow.rawNode.Step(&req.msg))
		require.NoError(t, req.Close())
	}
	t.Logf("heartbeat refusal: %s -> %s, Next %d -> %d, inflights %d -> %d, queued entry indexes %v",
		before.State, after.State, before.Next, after.Next, before.Inflights.Count(), after.Inflights.Count(), entries)
	require.Equal(t, []uint64{index}, entries)
	require.Equal(t, before, after)
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index, slow.applied)

	verifyDispatchAppendLossRecovery(t, leader, slow, index)
}

func verifyDispatchAppendLossRecovery(t *testing.T, leader, slow *Engine, index uint64) {
	t.Helper()
	q := leader.peerDispatchers[slow.nodeID]
	// Lose the next actual Append. A tick and a real follower reply must
	// still drive a probe that repairs the missing entry.
	require.NoError(t, leader.rawNode.Propose(encodeProposalEnvelope(leader.nextID(), []byte("next"))))
	require.NoError(t, leader.drainReady())
	require.Len(t, q.normal, 1)
	lost := <-q.normal
	require.Equal(t, raftpb.MsgApp, lost.msg.GetType())
	require.Len(t, lost.msg.Entries, 1)
	leader.dispatchFn = func(context.Context, dispatchRequest) error { return status.Error(codes.Unavailable, "link failed") }
	leader.handleDispatchRequest(t.Context(), lost)
	require.Len(t, leader.dispatchReportCh, 1)
	leader.handleDispatchReport(<-leader.dispatchReportCh)
	require.Equal(t, tracker.StateProbe, leader.rawNode.Status().Progress[2].State)
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index+1, slow.applied)
	recovered := leader.rawNode.Status().Progress[2]
	require.Equal(t, tracker.StateReplicate, recovered.State)
	require.Equal(t, slow.applied, recovered.Match)
}

// Hold the synchronous leader's WAL Save, then its FSM Apply after the
// healthy voter's real MsgAppResp. The other voter's append stays queued.
func commitWithDispatchGates(t *testing.T, leader, healthy *Engine) uint64 {
	t.Helper()
	proposal := proposalRequest{ctx: t.Context(), id: leader.nextID(), payload: []byte("entry"), done: make(chan proposalResult, 1)}
	gate := proposalTurnWAL(t)
	leader.persist = gate
	releaseSave := sync.OnceFunc(func() { close(gate.release) })
	defer releaseSave()
	fsm := &asyncStorageFSM{payload: proposal.payload, applyEntered: make(chan uint64, 1),
		applyRelease: make(chan struct{}), applyReturned: make(chan struct{})}
	leader.fsm = fsm
	defer fsm.unblock()
	want := leader.applied + 1
	leader.handleProposal(proposal)
	drained := make(chan error, 1)
	go func() { drained <- leader.drainReady() }()
	select {
	case indexes := <-gate.entered:
		require.Equal(t, []uint64{want}, indexes)
	case err := <-drained:
		t.Fatalf("drain returned before WAL Save: %v", err)
	}
	require.Empty(t, proposal.done)
	require.Empty(t, fsm.Applied())
	releaseSave()
	require.NoError(t, <-drained)
	require.Empty(t, proposal.done)

	deliver := func(source, target *Engine, kind raftpb.MessageType) {
		t.Helper()
		queue := source.peerDispatchers[target.nodeID].normal
		require.Len(t, queue, 1)
		req := <-queue
		require.Equal(t, kind, req.msg.GetType())
		require.NoError(t, target.rawNode.Step(&req.msg))
		require.NoError(t, req.Close())
	}
	deliver(leader, healthy, raftpb.MsgApp)
	require.NoError(t, healthy.drainReady())
	deliver(healthy, leader, raftpb.MsgAppResp)
	go func() { drained <- leader.drainReady() }()
	select {
	case index := <-fsm.applyEntered:
		require.Equal(t, want, index)
	case err := <-drained:
		t.Fatalf("drain returned before FSM Apply: %v", err)
	}
	require.Empty(t, proposal.done)
	fsm.unblock()
	require.NoError(t, <-drained)
	require.Len(t, proposal.done, 1)
	result := <-proposal.done
	require.NoError(t, result.err)
	require.Equal(t, want, result.result.CommitIndex)
	drainDispatchLink(t, leader, healthy)
	require.Equal(t, want, healthy.applied)
	return want
}

func TestDispatchFullReadResponseLaneKeepsFIFO(t *testing.T) {
	q := &peerQueues{readIndexResp: make(chan dispatchRequest, 2)}
	e := &Engine{peerDispatchers: map[uint64]*peerQueues{2: q}, dispatchReportCh: make(chan dispatchReport, 1)}
	for _, id := range []string{"first", "second", "third"} {
		require.NoError(t, e.enqueueDispatchMessage(raftpb.Message{
			Type: raftpb.MsgHeartbeatResp.Enum(), To: uint64Ptr(2), Context: []byte(id),
		}))
	}
	require.Equal(t, uint64(1), e.DispatchDropCount())
	require.Len(t, e.dispatchReportCh, 1)
	require.Equal(t, dispatchReport{to: 2, msgType: raftpb.MsgHeartbeatResp}, <-e.dispatchReportCh)
	require.Len(t, q.readIndexResp, 2)
	for _, id := range []string{"first", "second"} {
		req := <-q.readIndexResp
		require.Equal(t, id, string(req.msg.Context))
		require.NoError(t, req.Close())
	}
}
