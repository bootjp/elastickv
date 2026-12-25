package kv

import (
	"context"
	"errors"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestCommitSecondaryTxnsRequiresEveryAcknowledgement(t *testing.T) {
	t.Parallel()

	failure := errors.New("secondary unavailable")
	secondary := &scriptedTransactional{errs: map[uint64]error{0: failure, 1: failure, 2: failure}}
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{
		2: {Txn: secondary},
	}}
	grouped := map[uint64][]*pb.Mutation{2: {{Key: []byte("secondary")}}}
	_, err := coord.commitSecondaryTxns(context.Background(), &multiShardTxn{
		startTS:                10,
		primaryKey:             []byte("primary"),
		grouped:                grouped,
		gids:                   []uint64{1, 2},
		commitTS:               20,
		requireAllParticipants: true,
	}, 1, 7)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.ErrorIs(t, err, failure)
	require.EqualValues(t, txnSecondaryCommitRetryAttempts, secondary.commits.Load())
}

func TestCommitSecondaryTxnsRequiresPresentParticipant(t *testing.T) {
	t.Parallel()
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{}}
	_, err := coord.commitSecondaryTxns(context.Background(), &multiShardTxn{
		startTS:                10,
		primaryKey:             []byte("primary"),
		gids:                   []uint64{1, 2},
		commitTS:               20,
		requireAllParticipants: true,
	}, 1, 7)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}

func TestCommitSecondaryTxnsRequiresNonNilDecision(t *testing.T) {
	t.Parallel()
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{2: {Txn: nilDecisionTransactional{}}}}
	_, err := coord.commitSecondaryTxns(context.Background(), &multiShardTxn{
		startTS:                10,
		primaryKey:             []byte("primary"),
		grouped:                map[uint64][]*pb.Mutation{2: {{Key: []byte("secondary")}}},
		gids:                   []uint64{1, 2},
		commitTS:               20,
		requireAllParticipants: true,
	}, 1, 7)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}

func TestSingleShardTxnRequiresNonNilDecision(t *testing.T) {
	t.Parallel()
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{1: {Txn: nilDecisionTransactional{}}}}
	_, err := coord.dispatchSingleShardTxn(t.Context(), 1, singleShardTxn{
		startTS: 10, meta: TxnMeta{PrimaryKey: []byte("primary"), CommitTS: 20},
		mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("primary"), Value: []byte("value")}},
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}

func TestPrimaryTxnRequiresNonNilDecision(t *testing.T) {
	t.Parallel()
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{1: {Txn: nilDecisionTransactional{}}}}
	_, _, err := coord.commitPrimaryTxn(context.Background(), &multiShardTxn{
		startTS:    10,
		primaryKey: []byte("primary"),
		grouped:    map[uint64][]*pb.Mutation{1: {{Op: pb.Op_PUT, Key: []byte("primary")}}},
		gids:       []uint64{1},
		commitTS:   20,
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}

type nilDecisionTransactional struct{}

func (nilDecisionTransactional) Commit(context.Context, []*pb.Request) (*TransactionResponse, error) {
	return nil, nil
}

func (nilDecisionTransactional) Abort(context.Context, []*pb.Request) (*TransactionResponse, error) {
	return nil, nil
}

type lostPrimaryCommitReplyTxn struct {
	Transactional
}

func (t lostPrimaryCommitReplyTxn) Commit(ctx context.Context, reqs []*pb.Request) (*TransactionResponse, error) {
	response, err := t.Transactional.Commit(ctx, reqs)
	if err == nil && len(reqs) == 1 && reqs[0].Phase == pb.Phase_COMMIT {
		return nil, errors.New("committed primary reply lost")
	}
	return response, err
}

func TestLostPrimaryReplyResolvesPreparedSecondaryFromDurableDecision(t *testing.T) {
	t.Parallel()
	lr, ss, groups, cleanup := setupLockResolverEnv(t)
	defer cleanup()
	groups[1].Txn = lostPrimaryCommitReplyTxn{Transactional: groups[1].Txn}
	coord := NewShardedCoordinator(ss.engine, groups, 1, NewHLC(), ss)
	ctx := context.Background()
	_, err := coord.dispatchMultiShardTxn(ctx, &multiShardTxn{
		startTS:    10,
		commitTS:   20,
		primaryKey: []byte("b"),
		grouped: map[uint64][]*pb.Mutation{
			1: {{Op: pb.Op_PUT, Key: []byte("b"), Value: []byte("primary")}},
			2: {{Op: pb.Op_PUT, Key: []byte("x"), Value: []byte("secondary")}},
		},
		gids:                   []uint64{1, 2},
		requireAllParticipants: true,
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)

	primary, err := ss.GetAt(ctx, []byte("b"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("primary"), primary)
	rawLock, err := groups[2].Store.GetAt(ctx, txnLockKey([]byte("x")), ^uint64(0))
	require.NoError(t, err)
	lock, err := decodeTxnLock(rawLock)
	require.NoError(t, err)
	require.NoError(t, lr.resolveExpiredLock(ctx, groups[2], []byte("x"), lock))
	secondary, err := ss.GetAt(ctx, []byte("x"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("secondary"), secondary)
}

func TestRepeatedTwoGroupCommitReleasesSecondaryLocks(t *testing.T) {
	t.Parallel()
	_, ss, groups, cleanup := setupLockResolverEnv(t)
	defer cleanup()
	coord := NewShardedCoordinator(ss.engine, groups, 1, NewHLC(), ss)
	ctx := context.Background()
	for _, tc := range []struct {
		start, commit uint64
		value         string
	}{{10, 20, "first"}, {30, 40, "second"}} {
		_, err := coord.dispatchMultiShardTxn(ctx, &multiShardTxn{
			startTS:    tc.start,
			commitTS:   tc.commit,
			primaryKey: []byte("b"),
			grouped: map[uint64][]*pb.Mutation{
				1: {{Op: pb.Op_PUT, Key: []byte("b"), Value: []byte(tc.value)}},
				2: {{Op: pb.Op_PUT, Key: []byte("x"), Value: []byte(tc.value)}},
			},
			gids:                   []uint64{1, 2},
			requireAllParticipants: true,
		})
		require.NoError(t, err)
	}
	value, err := ss.GetAt(ctx, []byte("x"), 40)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), value)
}

func TestStrictSecondaryRouteShiftNeverStartsANewTransaction(t *testing.T) {
	t.Parallel()
	router := distribution.NewEngine()
	applyComposed1Snapshot(t, router, 7, []distribution.RouteDescriptor{
		{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1},
		{RouteID: 2, Start: []byte("m"), GroupID: 2},
	})
	primary := &recordingTransactional{}
	secondaryErrors := []error{nil}
	for range txnSecondaryCommitRetryAttempts {
		secondaryErrors = append(secondaryErrors, ErrComposed1Violation)
	}
	secondary := &recordingTransactional{errs: secondaryErrors}
	coord := NewShardedCoordinator(router, map[uint64]*ShardGroup{
		1: {Txn: primary}, 2: {Txn: secondary},
	}, 1, NewHLC(), nil)
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true,
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("b"), Value: []byte("record")},
			{Op: Put, Key: []byte("x"), Value: []byte("effect")},
		},
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.Len(t, primary.requests, 2)
	require.Len(t, secondary.requests, 1+txnSecondaryCommitRetryAttempts)
}

func TestStrictLostPrimaryCommitReplyDoesNotAbortPreparedParticipants(t *testing.T) {
	t.Parallel()
	router := distribution.NewEngine()
	applyComposed1Snapshot(t, router, 7, []distribution.RouteDescriptor{
		{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1},
		{RouteID: 2, Start: []byte("m"), GroupID: 2},
	})
	responseLost := raftengine.ErrLeadershipLost
	primary := &recordingTransactional{errs: []error{nil, responseLost}}
	secondary := &recordingTransactional{}
	coord := NewShardedCoordinator(router, map[uint64]*ShardGroup{
		1: {Txn: primary}, 2: {Txn: secondary},
	}, 1, NewHLC(), nil)
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true, PrimaryKey: []byte("b"),
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("b"), Value: []byte("record")},
			{Op: Put, Key: []byte("x"), Value: []byte("effect")},
		},
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.ErrorIs(t, err, responseLost)
	require.Len(t, primary.requests, 2)
	require.Equal(t, pb.Phase_PREPARE, primary.requests[0].Phase)
	require.Equal(t, pb.Phase_COMMIT, primary.requests[1].Phase)
	require.Len(t, secondary.requests, 1)
	require.Equal(t, pb.Phase_PREPARE, secondary.requests[0].Phase)
}

func TestStrictDefinitivePrimaryConflictAbortsPreparedParticipants(t *testing.T) {
	t.Parallel()
	router := distribution.NewEngine()
	applyComposed1Snapshot(t, router, 7, []distribution.RouteDescriptor{
		{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1},
		{RouteID: 2, Start: []byte("m"), GroupID: 2},
	})
	primary := &recordingTransactional{errs: []error{nil, store.ErrWriteConflict}}
	secondary := &recordingTransactional{}
	coord := NewShardedCoordinator(router, map[uint64]*ShardGroup{
		1: {Txn: primary}, 2: {Txn: secondary},
	}, 1, NewHLC(), nil)
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true, PrimaryKey: []byte("b"),
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("b"), Value: []byte("record")},
			{Op: Put, Key: []byte("x"), Value: []byte("effect")},
		},
	})
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.NotErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.Len(t, primary.requests, 3)
	require.Equal(t, pb.Phase_ABORT, primary.requests[2].Phase)
	require.Len(t, secondary.requests, 2)
	require.Equal(t, pb.Phase_ABORT, secondary.requests[1].Phase)
}

func TestPrimaryCommitDecisionClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		err      error
		rejected bool
	}{
		{"conflict", store.ErrWriteConflict, true},
		{"route version", ErrComposed1VersionGCd, true},
		{"route moved", ErrComposed1Violation, true},
		{"not leader before append", raftengine.ErrNotLeader, true},
		{"ambiguous wrapped conflict", errors.Join(ErrTransactionOutcomeUnknown, store.ErrWriteConflict), false},
		{"unclassified transport", errors.New("response lost"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.rejected, primaryCommitDefinitelyRejected(tc.err))
		})
	}
}

func TestPrimaryRouteVerdictAbortsPreparedParticipants(t *testing.T) {
	t.Parallel()
	primary := &recordingTransactional{errs: []error{nil, ErrComposed1VersionGCd}}
	secondary := &recordingTransactional{}
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{
		1: {Txn: primary}, 2: {Txn: secondary},
	}}
	grouped := map[uint64][]*pb.Mutation{
		1: {{Key: []byte("b"), Value: []byte("record")}},
		2: {{Key: []byte("x"), Value: []byte("effect")}},
	}
	_, err := coord.dispatchMultiShardTxn(context.Background(), &multiShardTxn{
		startTS:                10,
		commitTS:               20,
		primaryKey:             []byte("b"),
		grouped:                grouped,
		gids:                   []uint64{1, 2},
		observedRouteVersion:   7,
		requireAllParticipants: true,
	})
	require.ErrorIs(t, err, ErrComposed1VersionGCd)
	require.NotErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.Equal(t, pb.Phase_ABORT, primary.requests[2].Phase)
	require.Equal(t, pb.Phase_ABORT, secondary.requests[1].Phase)
}

func TestStrictTxnRejectsEffectRouteChangedAfterReceiptPlacement(t *testing.T) {
	t.Parallel()
	router := distribution.NewEngine()
	applyComposed1Snapshot(t, router, 7, []distribution.RouteDescriptor{
		{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1},
		{RouteID: 3, Start: []byte("m"), GroupID: 3},
	})
	first := &recordingTransactional{}
	third := &recordingTransactional{}
	coord := NewShardedCoordinator(router, map[uint64]*ShardGroup{
		1: {Txn: first}, 3: {Txn: third},
	}, 1, NewHLC(), nil)
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true,
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("b"), Value: []byte("record")},
			{Op: Put, Key: []byte("x"), Value: []byte("effect"), ExpectedGroupID: 2, RequireGroupMatch: true},
		},
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.Empty(t, first.requests)
	require.Empty(t, third.requests)
}

func TestStrictTxnRequiresVersionedRouteSnapshot(t *testing.T) {
	t.Parallel()
	router := distribution.NewEngine()
	router.UpdateRoute([]byte("a"), nil, 1)
	participant := &recordingTransactional{}
	coord := NewShardedCoordinator(router, map[uint64]*ShardGroup{
		1: {Txn: participant},
	}, 1, NewHLC(), nil)
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true, RequireAllParticipants: true,
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("b"), Value: []byte("value")}},
	})
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.Empty(t, participant.requests)
}

func TestStrictSecondaryRetriesUnknownWithoutOperationAdmission(t *testing.T) {
	t.Parallel()
	txn := &recordingTransactional{errs: []error{ErrTransactionOutcomeUnknown}, responses: []*TransactionResponse{nil, {CommitIndex: 11}}}
	coord := &ShardedCoordinator{groups: map[uint64]*ShardGroup{2: {Txn: txn}}}
	plan := &multiShardTxn{startTS: 10, commitTS: 20, primaryKey: []byte("primary"), gids: []uint64{1, 2}, requireAllParticipants: true}
	index, err := coord.commitSecondaryTxns(t.Context(), plan, 1, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(11), index)
	require.Len(t, txn.requests, 2)
}
