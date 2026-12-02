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
)

func TestAdaptiveVersionCASPrecheck(t *testing.T) {
	for _, name := range []string{"match", "mismatch", "absent", "stale hint", "read failure", "admission failure", "locked", "route change"} {
		t.Run(name, func(t *testing.T) {
			f, st := newCommitTSFenceFSM(t)
			enableCASApplyForTest(t, f)
			key := []byte("key")
			if name != "absent" {
				require.NoError(t, st.PutAt(t.Context(), key, []byte("before"), 10, 0))
			}
			routes := distribution.NewEngine()
			require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
				{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
			}}))
			fences := 0
			engine := &recordingTSOEngine{state: raftengine.StateLeader, readIndex: func(context.Context) (uint64, error) {
				fences++
				switch name {
				case "stale hint":
					require.NoError(t, st.PutAt(t.Context(), key, []byte("new"), 20, 0))
				case "read failure":
					return 0, context.DeadlineExceeded
				case "route change":
					require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 2, Routes: []distribution.RouteDescriptor{
						{RouteID: 1, GroupID: 2, State: distribution.RouteStateActive},
					}}))
				}
				return 1, nil
			}}
			group := &ShardGroup{Engine: engine, Store: st}
			group.ConfigureVersionReadAdmission(func(context.Context) error {
				if name == "admission failure" {
					return ErrVersionCASUnavailable
				}
				return nil
			})
			if name == "locked" {
				require.NoError(t, st.PutAt(t.Context(), txnLockKey(key), []byte("malformed lock must not be resolved"), 11, 0))
			}
			groups := map[uint64]*ShardGroup{1: group}
			shards := NewShardStore(routes, groups)
			coord := NewShardedCoordinator(routes, groups, 1, NewHLC(), shards)
			t.Cleanup(func() { require.NoError(t, coord.Close()) })
			expected := max(uint64(5), map[string]uint64{"match": 10, "stale hint": 20}[name])
			req := casApplyRequest(30, 40, expected, string(key), "after")
			got := coord.adaptiveVersionCASMismatch(t.Context(), group, req, nil)
			wantMismatch := map[string]bool{"mismatch": true, "absent": true}
			require.Equal(t, wantMismatch[name], got)
			if name == "match" {
				require.Zero(t, fences, "matching hint must leave the decision to the FSM without a read barrier")
			} else {
				require.Equal(t, 1, fences)
			}
		})
	}
}

func TestAdaptiveVersionCASRejectsBeforeAnyProposal(t *testing.T) {
	f, st := newCommitTSFenceFSM(t)
	enableCASApplyForTest(t, f)
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("before"), 10, 0))
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	engine := &recordingTSOEngine{state: raftengine.StateLeader}
	group := &ShardGroup{Engine: engine, Store: st}
	group.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	proxy := NewLeaderProxyForShardGroup(group, WithVersionCASAdmission(func(ctx context.Context) (context.Context, error) {
		return raftengine.WithVersionCASProof(ctx, raftengine.VersionCASProof{Term: 1, ConfigurationIndex: 1}), nil
	}))
	proposals := 0
	proxy.tm.proposer = casCatalogProposer(func(context.Context, []byte) (*raftengine.ProposalResult, error) {
		proposals++
		return nil, context.DeadlineExceeded
	})
	group.Txn = proxy
	groups := map[uint64]*ShardGroup{1: group}
	shards := NewShardStore(routes, groups)
	coord := NewShardedCoordinator(routes, groups, 1, NewHLC(), shards).WithAdaptiveVersionCASPrecheck(nil)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	req := casApplyRequest(20, 30, 5, "key", "must-not-commit")
	req.ObservedRouteVersion = 0
	_, err := group.ForwardTransaction(1).Commit(t.Context(), []*pb.Request{req})
	require.True(t, IsCertifiedCASPrecheckMismatch(err))
	require.Zero(t, proposals)
	row, err := store.GetVersionAt(t.Context(), st, []byte("key"), 40)
	require.NoError(t, err)
	require.EqualValues(t, 10, row.TS)

	// A matching hint is never a success certificate. The original proposal
	// still runs and its lost/empty reply remains indeterminate.
	req.Mutations[1].ExpectedCommitTs = 10
	_, err = group.ForwardTransaction(1).Commit(t.Context(), []*pb.Request{req})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.False(t, IsCertifiedCASMismatch(err))
	require.Equal(t, 1, proposals)
	require.Empty(t, proxy.tm.versionCASProposals.active, "an unknown result releases admission, not its outcome")
	require.Empty(t, proxy.tm.versionCASProposals.slots)
}

func TestCASPrecheckMismatchCertificate(t *testing.T) {
	proof := &casPrecheckMismatch{}
	require.True(t, IsCertifiedCASMismatch(proof))
	require.False(t, IsCertifiedOnePhaseConflict(proof), "precheck has no indexed apply receipt")
	for _, err := range []error{ErrCASMismatch, errors.Join(proof, ErrCASMismatch), errors.Join(proof, ErrTransactionOutcomeUnknown), errors.WithSecondaryError(proof, ErrCASMismatch)} {
		require.False(t, IsCertifiedCASMismatch(err))
	}
	require.False(t, casPrecheckDiffers(store.VersionedValue{}, 10, errors.Join(store.ErrKeyNotFound, context.DeadlineExceeded)))
	forwarded := classifyDedicatedCASForwardFailure(pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CAS_MISMATCH,
		pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_REJECTED_BEFORE_SUBMISSION)
	require.True(t, IsCertifiedCASPrecheckMismatch(forwarded))
}

func TestAdaptiveLocalCASPrecheckPrecedesWriteStampAndAdmission(t *testing.T) {
	engine := &recordingTSOEngine{state: raftengine.StateLeader}
	admissions, stamps, checks := 0, 0, 0
	proxy := NewLeaderProxyWithEngine(engine, WithVersionCASAdmission(func(ctx context.Context) (context.Context, error) {
		admissions++
		return ctx, nil
	}))
	proxy.tm.versionCASPrecheck = func(context.Context, *pb.Request) bool {
		checks++
		return true
	}
	req := casApplyRequest(0, 0, 5, "key", "replacement")
	req.ObservedRouteVersion = 0
	_, err := proxy.commitWithLocalStamp(t.Context(), []*pb.Request{req}, func(context.Context, []*pb.Request) (uint64, error) {
		stamps++
		return 0, errors.New("must not stamp a proven pre-submission mismatch")
	})
	require.True(t, IsCertifiedCASPrecheckMismatch(err))
	require.Equal(t, 1, checks)
	require.Zero(t, stamps)
	require.Zero(t, admissions)
	require.Empty(t, engine.proposedPayloads())

	// A malformed request cannot be certified just because a callback says yes.
	req.WriteFenceBypassKeys = [][]byte{[]byte("key")}
	_, err = proxy.commitWithLocalStamp(t.Context(), []*pb.Request{req}, nil)
	require.False(t, IsCertifiedCASMismatch(err))
	require.Equal(t, 1, checks)
}
