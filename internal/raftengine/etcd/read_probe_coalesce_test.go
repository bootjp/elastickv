package etcd

import (
	"context"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Consume only the dispatch view. Advance always receives the original Ready.
func takeReadProbes(t *testing.T, e *Engine, reads, peers int) map[uint64]*raftpb.Message {
	t.Helper()
	status := e.rawNode.BasicStatus()
	require.Equal(t, etcdraft.StateLeader, status.RaftState)
	rd := e.rawNode.Ready()
	require.Len(t, rd.Messages, reads*peers)
	require.Empty(t, rd.ReadStates)
	view := coalesceProtectedReadProbes(rd, status.ID, status.GetTerm())
	require.Len(t, view, peers)
	last := make(map[uint64]*raftpb.Message)
	for _, msg := range rd.Messages {
		last[msg.GetTo()] = msg
	}
	require.Len(t, last, peers)
	byPeer := make(map[uint64]*raftpb.Message)
	for _, msg := range view {
		require.Same(t, last[msg.GetTo()], msg)
		delete(last, msg.GetTo())
		byPeer[msg.GetTo()] = msg
	}
	require.Empty(t, last)
	e.rawNode.Advance(rd)
	return byPeer
}

// Quorum tests model delivery and echo exactly the selected probe's context.
func echoReadProbe(t *testing.T, e *Engine, msg *raftpb.Message) {
	t.Helper()
	require.NotNil(t, msg)
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(),
		From: msg.To, To: msg.From, Term: msg.Term, Context: msg.Context}))
}

func TestReadProbeCoalesceCallerResults(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	start := func(waitApplied bool) (readRequest, *raftadmission.Operation, <-chan readResult) {
		handle, op := newTurnRead(t, e, guard, raftadmission.Data)
		// Exercise result validation even after retiring the operation.
		ctx, cancel := context.WithCancel(context.WithoutCancel(handle.ctx))
		t.Cleanup(cancel)
		result := make(chan readResult, 1)
		go func() {
			index, err := e.submitRead(ctx, waitApplied)
			result <- readResult{index: index, err: err}
		}()
		select {
		case req := <-e.readCh:
			return req, op, result
		case res := <-result:
			t.Fatalf("read returned before issue: %v", res)
			return readRequest{}, nil, nil
		}
	}
	first, _, firstResult := start(true)
	second, revoke, secondResult := start(false)
	var scopes []*readTurnScope
	guard.inside = func(ctx context.Context, native raftengine.NativeScope) raftengine.NativeScope {
		scope := &readTurnScope{NativeScope: native, t: t, owner: ctx}
		scopes = append(scopes, scope)
		return scope
	}
	runReadTurnPair(e, first, second)
	require.Len(t, scopes, 2)
	for i, req := range []readRequest{first, second} {
		require.True(t, scopes[i].owner == req.ctx && scopes[i].checked)
		require.Contains(t, e.pendingReads, req.id)
	}
	guard.inside = nil
	pair := takeReadProbes(t, e, 2, 2)
	late, _ := newTurnRead(t, e, guard, raftadmission.Data)
	e.handleRead(late)
	next := takeReadProbes(t, e, 1, 2)
	require.NotEqual(t, pair[2].Context, next[2].Context)
	revoke.CancelAndJoin()

	// Start a follower at the same durable log and drive its real heartbeat
	// handler. This fixture shares storage for reads only during the exchange.
	follower := mustRawNode(t, e.storage, 2)
	require.NoError(t, follower.Step(pair[2]))
	reply := follower.Ready()
	var responses int
	for _, msg := range reply.Messages {
		if msg.GetType() == raftpb.MsgHeartbeatResp {
			require.NoError(t, e.rawNode.Step(msg))
			responses++
		}
	}
	require.Equal(t, 1, responses)
	follower.Advance(reply)
	index := e.rawNode.BasicStatus().GetCommit()
	rd := e.rawNode.Ready()
	require.Equal(t, []etcdraft.ReadState{turnReadState(first, index), turnReadState(second, index)}, rd.ReadStates)
	e.applied = index - 1 // Hold the local FSM one entry behind the quorum result.
	e.handleReadStates(rd.ReadStates)
	e.rawNode.Advance(rd)
	e.resolveReadyReads()
	require.Contains(t, e.pendingReads, first.id)
	require.Equal(t, index, e.pendingReads[first.id].target)
	require.Empty(t, firstResult)
	require.ErrorIs(t, (<-secondResult).err, raftengine.ErrLeadershipLost)
	e.applied = index
	e.resolveReadyReads()
	require.Equal(t, readResult{index: index}, <-firstResult)
	require.Empty(t, late.done)
	echoReadProbe(t, e, next[2])
	require.NoError(t, e.drainReady())
	require.Len(t, late.done, 1)
	require.Equal(t, readResult{index: index}, <-late.done)
}

func TestReadProbeCoalesceTickRetry(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	a, _ := newTurnRead(t, e, guard, raftadmission.Data)
	b, _ := newTurnRead(t, e, guard, raftadmission.Data)
	runReadTurnPair(e, a, b)
	lost := takeReadProbes(t, e, 2, 2)
	require.False(t, e.rawNode.HasReady())
	for range defaultHeartbeatTick {
		e.rawNode.Tick()
	}
	retry := takeReadProbes(t, e, 1, 2)
	require.Equal(t, lost[2].Context, retry[2].Context)
	require.Empty(t, a.done)
	require.Empty(t, b.done)
	echoReadProbe(t, e, retry[2])
	require.NoError(t, e.drainReady())
	for _, req := range []readRequest{a, b} {
		require.Len(t, req.done, 1)
		require.Equal(t, readResult{index: e.applied}, <-req.done)
	}
}

func TestReadProbeCoalesceJointQuorum(t *testing.T) {
	e, _ := newReadTurnEngine(t, true)
	// Exercise RawNode quorum accounting in a fixed joint configuration.
	cs := e.rawNode.ApplyConfChange(&raftpb.ConfChangeV2{Transition: raftpb.ConfChangeTransitionJointExplicit.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: uint64Ptr(2)},
			{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: uint64Ptr(3)},
			{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: uint64Ptr(4)},
			{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: uint64Ptr(5)},
			{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: uint64Ptr(6)},
		}})
	require.ElementsMatch(t, []uint64{1, 2, 3}, cs.VotersOutgoing)
	require.ElementsMatch(t, []uint64{1, 4, 5}, cs.Voters)
	require.Equal(t, []uint64{6}, cs.Learners)
	e.rawNode.Advance(e.rawNode.Ready())
	// Withhold each half in turn. A learner and a duplicate response cannot
	// supply the missing majority; acknowledgments from round one cannot
	// satisfy round two.
	for _, voters := range [][2]uint64{{2, 4}, {4, 2}} {
		first, second := []byte{byte(voters[0]), 1}, []byte{byte(voters[0]), 2}
		e.rawNode.ReadIndex(first)
		e.rawNode.ReadIndex(second)
		probes := takeReadProbes(t, e, 2, 5)
		for _, id := range []uint64{6, voters[0], voters[0]} {
			echoReadProbe(t, e, probes[id])
			rd := e.rawNode.Ready()
			require.Empty(t, rd.ReadStates, "ack from peer %d", id)
			e.rawNode.Advance(rd)
		}
		echoReadProbe(t, e, probes[voters[1]])
		rd := e.rawNode.Ready()
		require.Equal(t, []etcdraft.ReadState{{Index: e.applied, RequestCtx: first},
			{Index: e.applied, RequestCtx: second}}, rd.ReadStates)
		e.rawNode.Advance(rd)
	}
}

func readProbeReady() etcdraft.Ready {
	probe := func(to, commit uint64, opaque byte) *raftpb.Message {
		return &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), To: uint64Ptr(to), From: uint64Ptr(1),
			Term: uint64Ptr(2), Commit: uint64Ptr(commit), Context: []byte{opaque, 0, 0, 0, 0, 0, 0, 0}}
	}
	return etcdraft.Ready{Messages: []*raftpb.Message{
		probe(2, 0, 1), probe(3, 1, 1), probe(4, 0, 2), probe(2, 0, 3), probe(3, 1, 3),
	}}
}

func TestReadProbeCoalesceDispatchView(t *testing.T) {
	rd := readProbeReady()
	ptrs := slices.Clone(rd.Messages)
	values := readProbeReady()
	view := coalesceProtectedReadProbes(rd, 1, 2)
	require.Len(t, view, 3)
	for i, original := range []int{2, 3, 4} {
		require.Same(t, ptrs[original], view[i])
	}
	view[0] = nil
	for i, msg := range rd.Messages {
		require.Same(t, ptrs[i], msg)
		require.True(t, proto.Equal(values.Messages[i], msg))
	}
	rd.Messages = rd.Messages[:3]
	view = coalesceProtectedReadProbes(rd, 1, 2)
	require.Len(t, view, 3)
	require.Same(t, &rd.Messages[0], &view[0])
}

func TestReadProbeCoalesceRegressingOrdinal(t *testing.T) {
	rd := readProbeReady()
	rd.Messages[0].Context[0] = 9
	view := coalesceProtectedReadProbes(rd, 1, 2)
	require.Len(t, view, len(rd.Messages))
	require.Same(t, &rd.Messages[0], &view[0], "an unexpected ordinal discontinuity preserves all probes")
}

func TestReadProbeCoalesceDistinctCommit(t *testing.T) {
	rd := readProbeReady()
	rd.Messages[2].To = uint64Ptr(2)
	rd.Messages[3].Commit = uint64Ptr(1)
	// A changing commit is outside the transition-free optimization contract.
	view := coalesceProtectedReadProbes(rd, 1, 2)
	require.Len(t, view, len(rd.Messages))
	require.Same(t, &rd.Messages[0], &view[0])
}

func TestReadProbeCoalesceFallback(t *testing.T) {
	for name, change := range map[string]func(*etcdraft.Ready){
		"sync without state": func(r *etcdraft.Ready) { r.MustSync = true },
		"soft state":         func(r *etcdraft.Ready) { r.SoftState = &etcdraft.SoftState{} },
		"term change":        func(r *etcdraft.Ready) { r.HardState = &raftpb.HardState{Term: uint64Ptr(3)} },
		"snapshot": func(r *etcdraft.Ready) {
			r.Snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: uint64Ptr(1)}}
		},
		"unstable":           func(r *etcdraft.Ready) { r.Entries = []*raftpb.Entry{{}} },
		"committed config":   func(r *etcdraft.Ready) { r.CommittedEntries = []*raftpb.Entry{{Type: raftpb.EntryConfChangeV2.Enum()}} },
		"read state":         func(r *etcdraft.Ready) { r.ReadStates = []etcdraft.ReadState{{Index: 1}} },
		"nil":                func(r *etcdraft.Ready) { r.Messages[4] = nil },
		"response":           func(r *etcdraft.Ready) { r.Messages[4].Type = raftpb.MsgHeartbeatResp.Enum() },
		"missing type":       func(r *etcdraft.Ready) { r.Messages[4].Type = nil },
		"missing to":         func(r *etcdraft.Ready) { r.Messages[4].To = nil },
		"missing from":       func(r *etcdraft.Ready) { r.Messages[4].From = nil },
		"missing term":       func(r *etcdraft.Ready) { r.Messages[4].Term = nil },
		"missing commit":     func(r *etcdraft.Ready) { r.Messages[4].Commit = nil },
		"wrong leader":       func(r *etcdraft.Ready) { r.Messages[4].From = uint64Ptr(9) },
		"stale term":         func(r *etcdraft.Ready) { r.Messages[4].Term = uint64Ptr(1) },
		"no destination":     func(r *etcdraft.Ready) { r.Messages[4].To = uint64Ptr(0) },
		"self":               func(r *etcdraft.Ready) { r.Messages[4].To = uint64Ptr(1) },
		"local apply":        func(r *etcdraft.Ready) { r.Messages[4].To = uint64Ptr(etcdraft.LocalApplyThread) },
		"local append":       func(r *etcdraft.Ready) { r.Messages[4].To = uint64Ptr(etcdraft.LocalAppendThread) },
		"ordinary heartbeat": func(r *etcdraft.Ready) { r.Messages[4].Context = nil },
		"short":              func(r *etcdraft.Ready) { r.Messages[4].Context = []byte{1} },
		"long":               func(r *etcdraft.Ready) { r.Messages[4].Context = append(r.Messages[4].Context, 1) },
		"zero context":       func(r *etcdraft.Ready) { r.Messages[4].Context = make([]byte, 8) },
		"explicit false":     func(r *etcdraft.Ready) { r.Messages[4].Reject = proto.Bool(false) },
		"nested response":    func(r *etcdraft.Ready) { r.Messages[4].Responses = []*raftpb.Message{{}} },
		"unknown":            func(r *etcdraft.Ready) { r.Messages[4].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01}) },
	} {
		t.Run(name, func(t *testing.T) {
			rd := readProbeReady()
			change(&rd)
			before := slices.Clone(rd.Messages)
			view := coalesceProtectedReadProbes(rd, 1, 2)
			require.Len(t, view, len(before))
			require.Same(t, &rd.Messages[0], &view[0])
			require.True(t, slices.Equal(before, view))
		})
	}
}
