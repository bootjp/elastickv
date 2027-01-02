package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type ownerTestEngine struct{ *recordingTSOEngine }

func (*ownerTestEngine) RequiresTxnOwners() bool { return true }

type ownerTestParticipant struct {
	*localApplyTransactional
	after      func(*pb.Request) error
	before     func(*pb.Request) error
	entries    []*pb.Request
	emptyPhase pb.Phase
}

func (p *ownerTestParticipant) Commit(ctx context.Context, reqs []*pb.Request) (*TransactionResponse, error) {
	for _, req := range reqs {
		if p.emptyPhase != pb.Phase_NONE && req.Phase == p.emptyPhase {
			return &TransactionResponse{}, nil
		}
		p.entries = append(p.entries, proto.CloneOf(req))
		if p.before != nil {
			if err := p.before(req); err != nil {
				return nil, err
			}
		}
		if _, err := p.localApplyTransactional.Commit(ctx, []*pb.Request{req}); err != nil {
			return nil, err
		}
		if p.after != nil {
			if err := p.after(req); err != nil {
				return nil, err
			}
		}
	}
	return &TransactionResponse{CommitIndex: uint64(len(p.entries))}, nil
}

type ownerTestCluster struct {
	engine *distribution.Engine
	groups map[uint64]*ownerTestParticipant
}

func newOwnerTestCluster(t testing.TB, evidence bool) *ownerTestCluster {
	t.Helper()
	e := distribution.NewEngine()
	e.UpdateRoute([]byte("a"), []byte("m"), 1)
	e.UpdateRoute([]byte("m"), nil, 2)
	c := &ownerTestCluster{engine: e, groups: make(map[uint64]*ownerTestParticipant)}
	for _, gid := range []uint64{1, 2} {
		st := store.NewMVCCStore()
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, gid))
		if evidence {
			require.Nil(t, f.Apply(EncodePrepareEvidenceFence(0)))
		}
		c.groups[gid] = &ownerTestParticipant{localApplyTransactional: &localApplyTransactional{fsm: f}}
	}
	return c
}

func (c *ownerTestCluster) coordinator() *ShardedCoordinator {
	return NewShardedCoordinator(c.engine, c.shards(), 1, NewHLC(), nil).WithTSOAllocator(&phaseDTestAllocator{})
}

func (c *ownerTestCluster) shards() map[uint64]*ShardGroup {
	groups := make(map[uint64]*ShardGroup)
	for gid, p := range c.groups {
		groups[gid] = &ShardGroup{Store: p.fsm.store, Txn: p, Engine: &ownerTestEngine{&recordingTSOEngine{state: raftengine.StateLeader}}}
	}
	return groups
}

func ownerTestRequest(value string, start, commit uint64) *OperationGroup[OP] {
	return &OperationGroup[OP]{IsTxn: true, StartTS: start, CommitTS: commit, PrimaryKey: []byte("z"),
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("a"), Value: []byte(value)},
			{Op: Put, Key: []byte("z"), Value: []byte(value)},
		}}
}

// Interleave two independent dispatches after the first primary FSM apply,
// before its acknowledgement. Group 2 owns the primary and sorts last.
func TestTxnOwnerCrossCoordinator(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		evidence bool
		value    string
		ts       uint64
	}{
		{"legacy", false, "second", 31},
		{"same_timestamp", true, "second", 30},
		{"identical_writes", true, "first", 30},
		{"different_evidence", true, "second", 31},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOwnerTestCluster(t, tc.evidence)
			first, second := c.coordinator(), c.coordinator()
			called := false
			var losingErr error
			c.groups[2].after = func(r *pb.Request) error {
				if r.Phase == pb.Phase_PREPARE && !called {
					called = true
					_, losingErr = second.Dispatch(t.Context(), ownerTestRequest(tc.value, 10, tc.ts))
				}
				return nil
			}
			_, firstErr := first.Dispatch(t.Context(), ownerTestRequest("first", 10, 30))
			require.True(t, called)
			require.ErrorIs(t, losingErr, store.ErrWriteConflict, "loser must not own the primary, winner returned %v", firstErr)
			require.NoError(t, firstErr)
			for group, key := range map[uint64]string{1: "a", 2: "z"} {
				p := c.groups[group]
				v, err := p.fsm.store.GetAt(t.Context(), []byte(key), 100)
				require.NoError(t, err)
				require.Equal(t, []byte("first"), v)
				if group == 1 {
					require.Len(t, p.entries, 2, "loser cannot prepare or abort a secondary")
				}
			}
		})
	}
}

// The benchmark excludes the test participant's per-request recording,
// but still acknowledges each applied phase with its own index.
type benchmarkTxnParticipant struct {
	*localApplyTransactional
	index uint64
}

func (p *benchmarkTxnParticipant) Commit(ctx context.Context, reqs []*pb.Request) (*TransactionResponse, error) {
	response, err := p.localApplyTransactional.Commit(ctx, reqs)
	if err != nil {
		return nil, err
	}
	p.index++
	response.CommitIndex = p.index
	return response, nil
}

// BenchmarkTxnOwnerDispatch compares the uncontended coordinator and
// in-memory FSM paths with two 64-byte writes and no network or Raft I/O.
func BenchmarkTxnOwnerDispatch(b *testing.B) {
	for _, mode := range []string{"legacy", "owner"} {
		b.Run(mode, func(b *testing.B) {
			cluster := newOwnerTestCluster(b, false)
			groups := cluster.shards()
			for id, g := range groups {
				g.Txn = &benchmarkTxnParticipant{localApplyTransactional: cluster.groups[id].localApplyTransactional}
				if mode == "legacy" {
					g.Engine = &recordingTSOEngine{state: raftengine.StateLeader}
				}
			}
			c := NewShardedCoordinator(cluster.engine, groups, 1, NewHLC(), nil).WithTSOAllocator(&phaseDTestAllocator{})
			value := string(make([]byte, 64))
			start := uint64(10)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.Dispatch(b.Context(), ownerTestRequest(value, start, start+1)); err != nil {
					b.Fatal(err)
				}
				start += 2
			}
			lock := txnLock{StartTS: 10, TTLExpireAt: 300, PrimaryKey: []byte("z"), IsPrimaryKey: true}
			if mode == "owner" {
				lock.Owner[0] = 1
			}
			b.ReportMetric(float64(len(encodeTxnLock(lock))), "bytes/lock")
		})
	}
}

func TestTxnOwnerMixedGroupsRejectedBeforePrepare(t *testing.T) {
	t.Parallel()
	for _, legacy := range []uint64{1, 2} {
		cluster := newOwnerTestCluster(t, false)
		groups := cluster.shards()
		groups[legacy].Engine = &recordingTSOEngine{state: raftengine.StateLeader}
		c := NewShardedCoordinator(cluster.engine, groups, 1, NewHLC(), nil).WithTSOAllocator(&phaseDTestAllocator{})
		_, err := c.Dispatch(t.Context(), ownerTestRequest("unused", 10, 30))
		require.ErrorIs(t, err, ErrTxnOwnerInactive)
		for _, p := range cluster.groups {
			require.Empty(t, p.entries)
		}
	}
}

func TestTxnOwnerRequiresIndexedAcknowledgement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		group              uint64
		phase              pb.Phase
		primary, secondary int
	}{
		{"primary prepare", 2, pb.Phase_PREPARE, 0, 0},
		{"secondary prepare", 1, pb.Phase_PREPARE, 1, 0},
		{"primary commit", 2, pb.Phase_COMMIT, 1, 1},
		{"strict secondary commit", 1, pb.Phase_COMMIT, 2, 1},
		{"primary abort", 2, pb.Phase_ABORT, 2, 1},
		{"secondary abort", 1, pb.Phase_ABORT, 3, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOwnerTestCluster(t, false)
			c.groups[tc.group].emptyPhase = tc.phase
			if tc.phase == pb.Phase_ABORT {
				c.groups[2].before = func(r *pb.Request) error {
					if r.Phase == pb.Phase_COMMIT {
						return store.NewWriteConflictError([]byte("z"))
					}
					return nil
				}
			}
			request := ownerTestRequest("saved", 10, 30)
			request.RequireAllParticipants = tc.phase == pb.Phase_COMMIT && tc.group == 1
			if request.RequireAllParticipants {
				c.engine = distribution.NewEngine()
				applyComposed1Snapshot(t, c.engine, 7, []distribution.RouteDescriptor{
					{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1},
					{RouteID: 2, Start: []byte("m"), GroupID: 2},
				})
			}
			_, err := c.coordinator().Dispatch(t.Context(), request)
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			require.Len(t, c.groups[2].entries, tc.primary)
			require.Len(t, c.groups[1].entries, tc.secondary)
		})
	}
}

func TestTxnOwnerPreAppendRejectionDoesNotLeaveReservation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	requireOwnerTestDir(t, dir)
	g, stop := openItemReceiptEngine(t, dir, dynamoReceiptFixture(t))
	defer stop()
	txn := NewTransactionWithProposer(g.Engine)
	defer txn.Close()
	g.Txn = txn
	groupMap := newOwnerTestCluster(t, false).shards()
	groupMap[1] = g
	routes := distribution.NewEngine()
	routes.UpdateRoute([]byte("a"), []byte("m"), 2)
	routes.UpdateRoute([]byte("m"), nil, 1)
	c := NewShardedCoordinator(routes, groupMap, 1, NewHLC(), nil).WithTSOAllocator(&phaseDTestAllocator{})

	_, firstErr := c.Dispatch(ctx, ownerTestRequest("first", 10, 30))
	require.ErrorIs(t, firstErr, ErrTxnOwnerInactive)
	require.NotErrorIs(t, firstErr, ErrTransactionOutcomeUnknown)
	_, readErr := g.Store.GetAt(ctx, txnLockKey([]byte("z")), ^uint64(0))
	require.ErrorIs(t, readErr, store.ErrKeyNotFound)
	require.NoError(t, g.activateAttempts(ctx, func(context.Context, string) error { return nil }))
	require.NoError(t, g.activateGroupFormats(ctx, func(context.Context, string, uint64, uint64) error { return nil }))
	_, secondErr := c.Dispatch(ctx, ownerTestRequest("first", 10, 30))
	require.NoError(t, secondErr, "the same snapshot was never used by a prior append; first error: %v, reservations retained: %d", firstErr, c.retainedTxnCount.Load())
}

func TestTxnOwnerPrepareDistinguishesAdmissionFromApplyFailure(t *testing.T) {
	owned := ownerPrepareRequests()
	_, err := bindTxnOwner(owned, 2)
	require.NoError(t, err)
	reqs := []*pb.Request{owned[2]}
	frame, err := marshalTxnOwnerFrame(reqs[0])
	require.NoError(t, err)

	refused := errors.Mark(ErrTxnOwnerInactive, raftengine.ErrProposalAdmissionRejected)
	require.True(t, IsOwnerPrepareNotSubmitted(classifyProposalFailure(reqs, frame, refused)))
	require.ErrorIs(t, classifyProposalFailure(reqs, frame, ErrTxnOwnerInactive), ErrTransactionOutcomeUnknown)
}

func TestTxnOwnerForwardDecisionIsScopedToOwnedPrepare(t *testing.T) {
	legacy := ownerPrepareRequests()
	owned := ownerPrepareRequests()
	_, err := bindTxnOwner(owned, 2)
	require.NoError(t, err)

	const phase = pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_PREPARE
	conflict := ForwardDecisionStatus(phase, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT,
		pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED)
	refusal := ForwardDecisionStatus(phase, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE,
		pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_REJECTED_BEFORE_SUBMISSION)

	require.ErrorIs(t, classifyForwardRPCError(conflict, []*pb.Request{owned[2]}), store.ErrWriteConflict)
	require.ErrorIs(t, classifyForwardRPCError(conflict, []*pb.Request{owned[1]}), ErrTransactionOutcomeUnknown)
	require.ErrorIs(t, classifyForwardRPCError(conflict, []*pb.Request{legacy[2]}), ErrTransactionOutcomeUnknown)
	require.True(t, IsOwnerPrepareNotSubmitted(classifyForwardRPCError(refusal, []*pb.Request{owned[2]})))
	require.True(t, IsOwnerPrepareNotSubmitted(classifyForwardRPCError(refusal, []*pb.Request{owned[1]})))
	require.ErrorIs(t, classifyForwardRPCError(refusal, []*pb.Request{legacy[2]}), ErrTransactionOutcomeUnknown)
}
