package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// All operation checks and result validation delegate to the real arbiter.
// These are local handles. Peer receipts and transport are outside this fixture.
type readTurnAdmission struct {
	*raftadmission.Arbiter
	inside   func(context.Context, raftengine.NativeScope) raftengine.NativeScope
	boundary func(context.Context)
}

func (a *readTurnAdmission) WithNative(ctx context.Context, group uint64, action func(raftengine.NativeScope) error) error {
	return a.Arbiter.WithNative(ctx, group, func(scope raftengine.NativeScope) error {
		if a.inside != nil {
			scope = a.inside(ctx, scope)
		}
		err := action(scope)
		if err == nil && a.boundary != nil {
			a.boundary(ctx)
		}
		return err
	})
}

type readTurnScope struct {
	raftengine.NativeScope
	t       *testing.T
	owner   context.Context
	checked bool
}

func (s *readTurnScope) Check(ctx context.Context, req raftengine.NativeRequest) error {
	require.True(s.t, ctx == s.owner, "read checked under a different caller's scope")
	require.False(s.t, s.checked, "two reads checked in one scope")
	require.Equal(s.t, raftengine.NativeReadIndex, req.Operation)
	s.checked = true
	return s.NativeScope.Check(ctx, req)
}

func newReadTurnEngine(t *testing.T, leader bool) (*Engine, *readTurnAdmission) {
	t.Helper()
	e := identityElectionEngine(t, 1)
	if leader {
		require.NoError(t, e.rawNode.Campaign())
		for _, kind := range []raftpb.MessageType{raftpb.MsgPreVoteResp, raftpb.MsgVoteResp} {
			require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: kind.Enum(), From: uint64Ptr(2), Term: uint64Ptr(2)}))
			require.NoError(t, e.drainReady())
		}
		// Acknowledge the new leader's no-op, enabling ReadOnlySafe heartbeats.
		last, err := e.storage.LastIndex()
		require.NoError(t, err)
		require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: uint64Ptr(2), Term: uint64Ptr(2), Index: &last}))
		require.NoError(t, e.drainReady())
		require.Equal(t, raftengine.StateLeader, e.State())
		require.Equal(t, last, e.applied)
		require.False(t, e.rawNode.HasReady())
	} else {
		require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(2), Term: uint64Ptr(1)}))
		require.NoError(t, e.drainReady())
	}
	a, err := raftadmission.New(raftadmission.Config{Cluster: raftbootstrap.UUID{1}, DefaultGroup: 1, Groups: []uint64{1},
		ValidatePayload: func(raftadmission.Kind, uint64, []byte) error { return nil }})
	require.NoError(t, err)
	t.Cleanup(a.Close)
	guard := &readTurnAdmission{Arbiter: a}
	e.groupID, e.nativeConfigurationIndex, e.nativeAdmission = 1, e.currentConfigIndex(), guard
	e.readCh = make(chan readRequest, 40)
	require.NoError(t, e.withNative(t.Context(), nil, func() error { return nil }))
	publishRecoveryReadProjection(t, &transportTestNode{engine: e}, &recoveryReadTestAdmission{Arbiter: a}, 1, true)
	return e, guard
}

func newTurnRead(t *testing.T, e *Engine, a *readTurnAdmission, kind raftadmission.Kind) (readRequest, *raftadmission.Operation) {
	t.Helper()
	ctx, op, err := a.Begin(t.Context(), kind)
	require.NoError(t, err)
	t.Cleanup(op.CancelAndJoin)
	return readRequest{ctx: ctx, id: e.nextID(), recovery: kind == raftadmission.Recovery, done: make(chan readResult, 1)}, op
}

func turnReadState(req readRequest, index uint64) etcdraft.ReadState {
	return etcdraft.ReadState{RequestCtx: encodeReadContext(req.id), Index: index}
}

// Return the opaque quorum tokens actually emitted to one voter. Raft's
// heartbeat token and the application's ReadState.RequestCtx are distinct.
func readTurnTokens(t *testing.T, e *Engine) [][]byte {
	t.Helper()
	require.NoError(t, e.drainReady())
	var tokens [][]byte
	queue := e.peerDispatchers[2].heartbeat
	for len(queue) > 0 {
		out := <-queue
		if out.msg.GetType() == raftpb.MsgHeartbeat && len(out.msg.GetContext()) > 0 {
			tokens = append(tokens, out.msg.GetContext())
		}
		require.NoError(t, out.Close())
	}
	return tokens
}

func acknowledgeTurnRead(t *testing.T, e *Engine, token []byte, req readRequest) {
	t.Helper()
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(),
		From: uint64Ptr(2), Term: uint64Ptr(e.nativeState().Term), Context: token}))
	require.NoError(t, e.drainReady())
	require.Len(t, req.done, 1)
	require.Equal(t, readResult{index: e.applied}, <-req.done)
}

func TestProtectedReadTurnIssuesBothWaitingReads(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	require.Empty(t, readTurnTokens(t, e))
	first, _ := newTurnRead(t, e, guard, raftadmission.Data)
	second, _ := newTurnRead(t, e, guard, raftadmission.Data)
	ids := map[context.Context]uint64{first.ctx: first.id, second.ctx: second.id}
	var scope *readTurnScope
	var checked []uint64
	guard.inside = func(owner context.Context, native raftengine.NativeScope) raftengine.NativeScope {
		scope = &readTurnScope{NativeScope: native, t: t, owner: owner}
		return scope
	}
	guard.boundary = func(owner context.Context) {
		id, ok := ids[owner]
		if !ok {
			return
		}
		require.True(t, scope.checked)
		require.True(t, e.rawNode.HasReady(), "native work must be visible before releasing the caller's scope")
		checked = append(checked, id)
	}
	e.readCh <- first
	e.readCh <- second
	e.handleReadQueue(<-e.readCh)
	require.Equal(t, []uint64{first.id, second.id}, checked, "one owner turn must check both waiting reads under their own scopes")
	require.Empty(t, e.peerDispatchers[2].heartbeat, "both issues must precede the Ready dispatch")
	tokens := readTurnTokens(t, e)
	require.Len(t, tokens, 2)
	require.NotEqual(t, tokens[0], tokens[1])
	acknowledgeTurnRead(t, e, tokens[0], first)
	require.Empty(t, second.done)
	acknowledgeTurnRead(t, e, tokens[1], second)
}

// Drive a second owner turn if the current implementation yielded after one.
// The safety cases run on either side of the scheduling change.
func runReadTurnPair(e *Engine, first, second readRequest) {
	e.readCh <- second
	e.handleReadQueue(first)
	if len(e.readCh) != 0 {
		e.handleReadQueue(<-e.readCh)
	}
}

func TestProtectedReadTurnIndependentRevocation(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	a, _ := newTurnRead(t, e, guard, raftadmission.Data)
	b, op := newTurnRead(t, e, guard, raftadmission.Data)
	// Keep the queued context live while retiring its underlying operation.
	// This forces rejection at native admission, beyond the ctx.Err fast path.
	b.ctx = context.WithoutCancel(b.ctx)
	op.CancelAndJoin()
	runReadTurnPair(e, a, b)
	require.Len(t, b.done, 1)
	require.ErrorIs(t, (<-b.done).err, raftengine.ErrNativeAdmissionDenied)
	tokens := readTurnTokens(t, e)
	require.Len(t, tokens, 1)
	acknowledgeTurnRead(t, e, tokens[0], a)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(b, 9)})
	require.Empty(t, b.done)
}

func TestProtectedReadTurnLateArrival(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	first, _ := newTurnRead(t, e, guard, raftadmission.Data)
	late, _ := newTurnRead(t, e, guard, raftadmission.Data)
	guard.boundary = func(ctx context.Context) {
		if ctx == first.ctx {
			e.readCh <- late
		}
	}
	e.handleReadQueue(first)
	tokens := readTurnTokens(t, e)
	require.Len(t, tokens, 2)
	require.NotEqual(t, tokens[0], tokens[1], "a late caller must issue its own newer quorum context")
	acknowledgeTurnRead(t, e, tokens[0], first)
	require.Empty(t, late.done)
	acknowledgeTurnRead(t, e, tokens[1], late)
}

func TestProtectedReadTurnCanceledFirstAndAppliedTarget(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	first, op := newTurnRead(t, e, guard, raftadmission.Data)
	read, _ := newTurnRead(t, e, guard, raftadmission.Data)
	read.waitApplied = true
	runReadTurnPair(e, first, read)
	op.CancelAndJoin()
	e.cancelPendingRead(first.id)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(first, 8), turnReadState(read, 9)})
	e.applied = 8
	e.resolveReadyReads()
	require.Empty(t, read.done)
	e.applied = 9
	e.resolveReadyReads()
	require.Len(t, read.done, 1)
	require.Equal(t, readResult{index: 9}, <-read.done)
	require.Empty(t, first.done)
}

func TestProtectedReadTurnResultLosesAuthority(t *testing.T) {
	for _, loss := range []string{"term", "configuration"} {
		t.Run(loss, func(t *testing.T) {
			e, guard := newReadTurnEngine(t, true)
			read, _ := newTurnRead(t, e, guard, raftadmission.Data)
			// Mask cancellation so submitReadRequest must exercise ValidateResult.
			ctx, cancel := context.WithCancel(context.WithoutCancel(read.ctx))
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- e.VerifyLeader(ctx) }()
			req := <-e.readCh
			e.handleReadQueue(req)
			require.Empty(t, req.done)
			require.Contains(t, e.pendingReads, req.id)
			if loss == "term" {
				require.NoError(t, e.withNative(t.Context(), nil, func() error {
					return e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(2), Term: uint64Ptr(3)})
				}))
			} else {
				_, err := e.applyNativeConfChange(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: uint64Ptr(4)}, 3)
				require.NoError(t, err)
			}
			e.handleReadStates([]etcdraft.ReadState{turnReadState(req, 9)})
			require.ErrorIs(t, <-result, raftengine.ErrLeadershipLost)
		})
	}
}

func TestProtectedReadTurnValidatesEachResult(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	start := func() (readRequest, *raftadmission.Operation, <-chan error) {
		read, op := newTurnRead(t, e, guard, raftadmission.Data)
		ctx, cancel := context.WithCancel(context.WithoutCancel(read.ctx))
		t.Cleanup(cancel)
		result := make(chan error, 1)
		go func() { result <- e.VerifyLeader(ctx) }()
		return <-e.readCh, op, result
	}
	first, _, firstResult := start()
	second, revoke, secondResult := start()
	runReadTurnPair(e, first, second)
	require.Contains(t, e.pendingReads, first.id)
	require.Contains(t, e.pendingReads, second.id)
	revoke.CancelAndJoin()
	e.handleReadStates([]etcdraft.ReadState{turnReadState(first, 8), turnReadState(second, 9)})
	require.NoError(t, <-firstResult)
	require.ErrorIs(t, <-secondResult, raftengine.ErrLeadershipLost)
}

func TestProtectedReadTurnDefersQueuedRecovery(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	data, _ := newTurnRead(t, e, guard, raftadmission.Data)
	recovery, _ := newTurnRead(t, e, guard, raftadmission.Recovery)
	e.readCh <- recovery
	e.handleReadQueue(data)
	tokens := readTurnTokens(t, e)
	require.Len(t, tokens, 1)
	acknowledgeTurnRead(t, e, tokens[0], data)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(recovery, 9)})
	require.Empty(t, recovery.done, "a queued recovery read must wait for a separate turn")
	require.NotNil(t, e.pendingProtectedBatchEvent)
	require.Equal(t, recovery.id, e.pendingProtectedBatchEvent.read.id)
	handled, err := e.handlePendingProtectedBatchEvent(nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Nil(t, e.pendingProtectedBatchEvent)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(recovery, 9)})
	require.Equal(t, readResult{index: 9}, <-recovery.done)
}

func TestProtectedReadTurnDeferredRecoveryFailsOnClose(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	data, _ := newTurnRead(t, e, guard, raftadmission.Data)
	recovery, _ := newTurnRead(t, e, guard, raftadmission.Recovery)
	e.readCh <- recovery
	e.handleReadQueue(data)
	require.NotNil(t, e.pendingProtectedBatchEvent)
	e.failPending(errClosed)
	require.ErrorIs(t, (<-data.done).err, errClosed)
	require.ErrorIs(t, (<-recovery.done).err, errClosed)
	require.Nil(t, e.pendingProtectedBatchEvent)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(data, 9), turnReadState(recovery, 9)})
	require.Empty(t, data.done)
	require.Empty(t, recovery.done)
}

func TestProtectedReadTurnCloseBetweenMembers(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	first, _ := newTurnRead(t, e, guard, raftadmission.Data)
	second, _ := newTurnRead(t, e, guard, raftadmission.Data)
	e.closeCh = make(chan struct{})
	guard.boundary = func(ctx context.Context) {
		if ctx == first.ctx {
			close(e.closeCh)
		}
	}
	e.readCh <- second
	e.handleReadQueue(first)
	require.Len(t, e.readCh, 1, "close yields before receiving another caller")
	require.Empty(t, second.done)
	tokens := readTurnTokens(t, e)
	require.Len(t, tokens, 1)
	e.failPending(errClosed)
	require.ErrorIs(t, (<-first.done).err, errClosed)
	require.Empty(t, second.done)
}

func TestProtectedReadTurnRecoveryRole(t *testing.T) {
	e, guard := newReadTurnEngine(t, false)
	recovery, _ := newTurnRead(t, e, guard, raftadmission.Recovery)
	data, _ := newTurnRead(t, e, guard, raftadmission.Data)
	e.readCh <- data
	e.handleReadQueue(recovery)
	require.Empty(t, recovery.done)
	require.Empty(t, data.done, "recovery cannot consume the ordinary caller's turn")
	require.Len(t, e.readCh, 1)
	e.handleReadQueue(<-e.readCh)
	require.Len(t, data.done, 1)
	require.ErrorIs(t, (<-data.done).err, errNotLeader)
	e.handleReadStates([]etcdraft.ReadState{turnReadState(recovery, 9)})
	require.Len(t, recovery.done, 1)
	require.Equal(t, readResult{index: 9}, <-recovery.done)
}

func TestProtectedReadTurnBound(t *testing.T) {
	e, guard := newReadTurnEngine(t, true)
	for range 33 {
		req, _ := newTurnRead(t, e, guard, raftadmission.Data)
		e.readCh <- req
	}
	e.handleReadQueue(<-e.readCh)
	issued := len(readTurnTokens(t, e))
	require.Equal(t, maxReadIndexBatch, issued, "process the bounded already-waiting ordinary prefix")
	require.Len(t, e.readCh, 1, "yield to other owner work after at most 32 reads including the first")
}
