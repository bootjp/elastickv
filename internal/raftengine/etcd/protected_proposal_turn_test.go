package etcd

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

type proposalTurnFSM struct{ StateMachine }

func (*proposalTurnFSM) IsProposalTurnPayload(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte("data-"))
}

func newProposalTurnEngine(t *testing.T) (*Engine, *readTurnAdmission) {
	t.Helper()
	e, a := newReadTurnEngine(t, true)
	e.admissionChanged = func() {}
	e.raftCutoverIndex = orInertCutover(nil)
	e.proposeCh = make(chan proposalRequest, 40)
	e.fsm = &proposalTurnFSM{e.fsm}
	return e, a
}

func turnProposal(t *testing.T, e *Engine, a *readTurnAdmission, payload string) (proposalRequest, *raftadmission.Operation) {
	t.Helper()
	ctx, op, err := a.Begin(t.Context(), raftadmission.Data)
	require.NoError(t, err)
	t.Cleanup(op.CancelAndJoin)
	req, err := e.ownedNativeProposal(ctx, []byte(payload))
	require.NoError(t, err)
	return req, op
}

func turnOwnerEvent(t *testing.T, e *Engine) {
	t.Helper()
	ok, err := e.handleEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
}

func proposalTurnWAL(t *testing.T) *appendBatchSaveGate {
	t.Helper()
	log := zap.NewNop()
	w, err := wal.Create(log, filepath.Join(t.TempDir(), "wal"), nil)
	require.NoError(t, err)
	disk := etcdstorage.NewStorage(log, w, snap.New(log, t.TempDir()))
	t.Cleanup(func() { require.NoError(t, disk.Close()) })
	return &appendBatchSaveGate{Storage: disk, entered: make(chan []uint64, 2), release: make(chan struct{})}
}

func TestProtectedProposalTurnSharesOneWALSave(t *testing.T) {
	e, a := newProposalTurnEngine(t)
	first, _ := turnProposal(t, e, a, "data-first")
	second, _ := turnProposal(t, e, a, "data-second")
	e.proposeCh <- first
	e.proposeCh <- second
	gate := proposalTurnWAL(t)
	close(gate.release)
	e.persist = gate
	for len(e.proposeCh) != 0 {
		turnOwnerEvent(t, e)
		require.NoError(t, e.drainReady())
	}
	var saves [][]uint64
	for len(gate.entered) != 0 {
		saves = append(saves, <-gate.entered)
	}
	require.Equal(t, [][]uint64{{3, 4}}, saves, "WAL Saves containing entries for the two already-waiting proposals")
	require.Empty(t, first.done)
	require.Empty(t, second.done)
	ackProposalPrefix(t, e, 4)
	require.NoError(t, e.drainReady())
	for i, req := range []proposalRequest{first, second} {
		require.Len(t, req.done, 1)
		res, err := e.nativeProposalResult(req.ctx, <-req.done)
		require.NoError(t, err)
		require.Equal(t, uint64(i+3), res.CommitIndex)
		require.Equal(t, string(req.payload), res.Response)
	}
}

func ackProposalPrefix(t *testing.T, e *Engine, index uint64) {
	t.Helper()
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: uint64Ptr(2), Term: uint64Ptr(2), Index: &index}))
}

func TestProtectedProposalTurnWaitsForSaveQuorumAndApply(t *testing.T) {
	e, a := newProposalTurnEngine(t)
	first, _ := turnProposal(t, e, a, "data-one")
	second, _ := turnProposal(t, e, a, "data-two")
	e.proposeCh <- first
	e.proposeCh <- second
	gate := proposalTurnWAL(t)
	e.persist = gate
	fsm := &asyncStorageFSM{payload: second.payload, applyEntered: make(chan uint64, 1), applyRelease: make(chan struct{}), applyReturned: make(chan struct{})}
	releaseSave := sync.OnceFunc(func() { close(gate.release) })
	defer releaseSave()
	defer fsm.unblock()
	e.fsm = &proposalTurnFSM{fsm}
	beforeDispatch := len(e.peerDispatchers[2].normal)
	turnOwnerEvent(t, e)
	done := make(chan error, 1)
	go func() { done <- e.drainReady() }()
	select {
	case indexes := <-gate.entered:
		require.Equal(t, []uint64{3, 4}, indexes)
		require.Empty(t, first.done)
		require.Empty(t, second.done)
		require.Empty(t, fsm.Applied())
		require.Len(t, e.peerDispatchers[2].normal, beforeDispatch)
		releaseSave()
	case err := <-done:
		t.Fatalf("expected WAL Save, drain returned %v", err)
	}
	require.NoError(t, <-done)
	require.Empty(t, first.done)
	require.Empty(t, second.done)
	require.Empty(t, fsm.Applied())
	ackProposalPrefix(t, e, 4)
	go func() { done <- e.drainReady() }()
	select {
	case <-fsm.applyEntered:
		require.Len(t, first.done, 1, "index 3 completed after its own apply")
		require.Empty(t, second.done, "index 4 is still inside Apply")
	case err := <-done:
		t.Fatalf("expected FSM Apply, drain returned %v", err)
	}
	fsm.unblock()
	require.NoError(t, <-done)
	require.Equal(t, [][]byte{first.payload, second.payload}, fsm.Applied())
	require.Len(t, second.done, 1)
}

type proposalTurnScope struct {
	raftengine.NativeScope
	req     proposalRequest
	t       *testing.T
	checked bool
}

func (s *proposalTurnScope) Check(ctx context.Context, req raftengine.NativeRequest) error {
	require.False(s.t, s.checked)
	require.True(s.t, s.req.ctx == ctx)
	require.Equal(s.t, raftengine.NativeProposal, req.Operation)
	require.Equal(s.t, s.req.payload, req.Payload)
	require.Equal(s.t, s.req.payloadDigest, req.PayloadDigest)
	s.checked = true
	return s.NativeScope.Check(ctx, req)
}

// The boundary hook runs after the real arbiter releases its mutex.
type proposalTurnAdmission struct {
	*readTurnAdmission
	after func(context.Context)
}

func (a *proposalTurnAdmission) WithNative(ctx context.Context, group uint64, action func(raftengine.NativeScope) error) error {
	err := a.readTurnAdmission.WithNative(ctx, group, action)
	a.after(ctx)
	return err
}

func TestProtectedProposalTurnChecksEachCallerAcrossRevocation(t *testing.T) {
	e, a := newProposalTurnEngine(t)
	first, _ := turnProposal(t, e, a, "data-first")
	second, revoke := turnProposal(t, e, a, "data-second")
	second.ctx = context.WithoutCancel(second.ctx)
	requests := map[context.Context]proposalRequest{first.ctx: first, second.ctx: second}
	var scopes []*proposalTurnScope
	a.inside = func(ctx context.Context, scope raftengine.NativeScope) raftengine.NativeScope {
		req, ok := requests[ctx]
		if !ok {
			return scope
		}
		s := &proposalTurnScope{NativeScope: scope, req: req, t: t}
		scopes = append(scopes, s)
		return s
	}
	e.nativeAdmission = &proposalTurnAdmission{a, func(ctx context.Context) {
		if ctx == first.ctx {
			revoke.CancelAndJoin()
		}
	}}
	e.proposeCh <- first
	e.proposeCh <- second
	turnOwnerEvent(t, e)
	require.Len(t, scopes, 2)
	require.True(t, scopes[0].checked && scopes[1].checked)
	require.Len(t, second.done, 1)
	require.ErrorIs(t, (<-second.done).err, raftengine.ErrNativeAdmissionDenied)
	require.NoError(t, e.drainReady())
	last, err := e.storage.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), last)
	ackProposalPrefix(t, e, last)
	require.NoError(t, e.drainReady())
	require.Len(t, first.done, 1)
	require.Empty(t, second.done)
}

func TestProtectedProposalTurnPublicLateCancelAndResultValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, a := newProposalTurnEngine(t)
		e.proposeCh = make(chan proposalRequest)
		type caller struct {
			result chan proposalResult
			op     *raftadmission.Operation
			cancel context.CancelFunc
		}
		var callers []caller
		for _, data := range []string{"data-cancel", "data-stale", "data-ok"} {
			ctx, op, err := a.Begin(t.Context(), raftadmission.Data)
			require.NoError(t, err)
			t.Cleanup(op.CancelAndJoin)
			ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			t.Cleanup(cancel)
			done := make(chan proposalResult, 1)
			callers = append(callers, caller{done, op, cancel})
			go func() {
				res, err := e.Propose(ctx, []byte(data))
				done <- proposalResult{res, err}
			}()
			synctest.Wait()
		}
		turnOwnerEvent(t, e)
		require.Len(t, e.pendingProposals, 3)
		callers[0].cancel()
		res := <-callers[0].result
		require.Nil(t, res.result)
		require.ErrorIs(t, res.err, context.Canceled)
		require.Len(t, e.pendingProposals, 2)
		callers[1].op.CancelAndJoin()
		require.NoError(t, e.drainReady())
		ackProposalPrefix(t, e, 5)
		require.NoError(t, e.drainReady())
		res = <-callers[1].result
		require.Nil(t, res.result)
		require.ErrorIs(t, res.err, raftengine.ErrLeadershipLost)
		res = <-callers[2].result
		require.NoError(t, res.err)
		require.Equal(t, uint64(5), res.result.CommitIndex)
		require.Equal(t, "data-ok", res.result.Response)
		require.Empty(t, e.pendingProposals)
	})
}

func TestProtectedProposalTurnBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		first   string
		next    int
		pending int
	}{
		{"count", "data-x", 32, 32},
		{"bytes", "data-" + strings.Repeat("x", (128<<10)-11), 2, 2},
		{"oversize-first", "data-" + strings.Repeat("x", 128<<10), 1, 1},
		{"unknown-first", "control", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a := newProposalTurnEngine(t)
			first, _ := turnProposal(t, e, a, tc.first)
			e.proposeCh <- first
			for range tc.next {
				next, _ := turnProposal(t, e, a, "data-y")
				e.proposeCh <- next
			}
			turnOwnerEvent(t, e)
			require.Len(t, e.pendingProposals, tc.pending)
			require.Len(t, e.proposeCh, tc.next+1-tc.pending)
			require.Nil(t, e.pendingProtectedBatchEvent)
		})
	}
}

func TestProtectedProposalTurnHonorsEachProposalFence(t *testing.T) {
	e, a := newProposalTurnEngine(t)
	first, _ := turnProposal(t, e, a, "data-current")
	term, _ := turnProposal(t, e, a, "data-old-term")
	config, _ := turnProposal(t, e, a, "data-old-config")
	term.expectedTerm = 1
	config.ctx = raftengine.WithProposalConfigurationFence(config.ctx, 9)
	e.proposeCh <- first
	e.proposeCh <- term
	e.proposeCh <- config
	turnOwnerEvent(t, e)
	require.Len(t, term.done, 1)
	require.ErrorIs(t, (<-term.done).err, raftengine.ErrStaleAdmissionTerm)
	require.Len(t, config.done, 1)
	require.ErrorIs(t, (<-config.done).err, raftengine.ErrProposalConfigurationChanged)
	require.Len(t, e.pendingProposals, 1)
	require.Contains(t, e.pendingProposals, first.id)
	require.NoError(t, e.drainReady())
	last, err := e.storage.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), last)
}
