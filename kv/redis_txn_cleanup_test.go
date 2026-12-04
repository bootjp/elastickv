package kv

import (
	"context"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type cleanupTestCoordinator struct{ Coordinator }

func (cleanupTestCoordinator) Next(context.Context) (uint64, error) { return hlcWallNow(), nil }

func (cleanupTestCoordinator) NextAfter(_ context.Context, ts uint64) (uint64, error) {
	return max(ts+1, hlcWallNow()), nil
}

func TestRedisTxnCleanupReplicatesMetadataOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	local := leader.group.Store
	m := NewLegacyRedisFenceMaintenance(leader.fsm, leader.group)
	require.NotNil(t, m)

	through := hlcWallFromNowMs(1000)
	start := hlcWallNow()
	primary := []byte("!redis|str|primary")
	target := []byte("!redis|str|expired-secondary")
	protected := []byte("!redis|str|protected:live")
	dynamo := []byte("!ddb|item|live")

	require.NoError(t, redisFenceGCTestPropose(t, ctx, leader, &pb.Request{
		IsTxn: true, Phase: pb.Phase_PREPARE, Ts: start,
		Mutations: []*pb.Mutation{
			{Key: txnMetaPrefixBytes, Op: pb.Op_PUT, Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primary, LockTTLms: 1})},
			{Key: primary, Op: pb.Op_PUT, Value: []byte("primary value")},
			{Key: target, Op: pb.Op_PUT, Value: []byte("do not resurrect")},
		},
	}))
	require.NoError(t, redisFenceGCTestPropose(t, ctx, leader, &pb.Request{
		IsTxn: true, Phase: pb.Phase_COMMIT, Ts: start,
		Mutations: []*pb.Mutation{txnMetaMutation(primary, start+1), {Key: primary, Op: pb.Op_PUT}},
	}))
	require.NoError(t, redisFenceGCTestWrite(t, ctx, leader, start+1, through, nil, []*pb.Mutation{
		{Key: protected, Op: pb.Op_PUT, Value: []byte("keep protected")},
		{Key: dynamo, Op: pb.Op_PUT, Value: []byte("keep DynamoDB")},
	}))
	retention, ok := local.(store.RetentionController)
	require.True(t, ok)
	retention.SetMinRetainedTS(through)

	require.Eventually(t, func() bool {
		plan, err := m.InspectRedisTxnCleanup(ctx, [][]byte{target}, nil)
		return err == nil && len(plan.GetCandidates()) == 1
	}, 4*time.Second, 20*time.Millisecond)

	plan, err := m.InspectRedisTxnCleanup(ctx, [][]byte{target}, nil)
	require.NoError(t, err)
	require.True(t, plan.Candidates[0].GetCommitted())
	require.False(t, plan.Candidates[0].GetRolledBack())
	for _, reject := range [][]byte{protected, dynamo, txnLockKey(target)} {
		_, err := m.InspectRedisTxnCleanup(ctx, [][]byte{reject}, &pb.RedisTxnCleanupScope{ProtectedPrefix: []byte("protected:")})
		require.ErrorIs(t, err, ErrRedisTxnCleanupRejected)
	}
	follower := nodes[0]
	if follower == leader {
		follower = nodes[1]
	}
	follower.legacyProbe.Store(true)
	_, err = m.ApplyRedisTxnCleanup(ctx, cleanupTestCoordinator{}, plan)
	require.Error(t, err, "an unconfirmed replica must block the new opcode")
	follower.legacyProbe.Store(false)

	count, err := m.ApplyRedisTxnCleanup(ctx, cleanupTestCoordinator{}, plan)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	for _, node := range nodes {
		st := node.group.Store
		fsm, ok := node.fsm.(*kvFSM)
		require.True(t, ok)
		require.Eventually(t, func() bool {
			return fsm.verifyRedisFenceGCTransactionDrain(ctx) == nil
		}, 5*time.Second, 20*time.Millisecond)
		for key, expected := range map[string]string{string(protected): "keep protected", string(dynamo): "keep DynamoDB", string(primary): "primary value"} {
			actual, err := st.GetAt(ctx, []byte(key), ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, expected, string(actual))
		}
		_, err := st.GetAt(ctx, target, ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
	_, err = m.ApplyRedisTxnCleanup(ctx, cleanupTestCoordinator{}, plan)
	require.ErrorIs(t, err, ErrRedisTxnCleanupRejected)
}

func TestRedisTxnCleanupRejectsChangedEvidence(t *testing.T) {
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	exact, ok := st.(redisTxnCleanupStore)
	require.True(t, ok)
	key := []byte("legacy:old")
	primary := []byte("!lst|meta|primary")
	// Interleave extensions sharing the bare key's prefix with its own
	// versions. A general point read may miss the exact old key.
	require.NoError(t, st.PutAt(ctx, txnIntentKey(append(append([]byte(nil), key...), 'x')), []byte("untouched"), 23, 0))
	require.NoError(t, st.PutAt(ctx, txnLockKey(key), encodeTxnLock(txnLock{StartTS: 10, TTLExpireAt: 20, PrimaryKey: primary}), 12, 0))
	require.NoError(t, st.PutAt(ctx, txnIntentKey(key), encodeTxnIntent(txnIntent{StartTS: 10}), 12, 0))
	require.NoError(t, st.PutAt(ctx, txnCommitKey(primary, 10), encodeTxnCommitRecord(21), 21, 0))
	require.NoError(t, st.PutAt(ctx, txnRollbackKey(primary, 10), encodeTxnRollbackRecord(), 22, 0))
	_, err = inspectRedisTxnCleanup(ctx, exact, 1, 19, [][]byte{key}, &pb.RedisTxnCleanupScope{LegacyPrefix: []byte("legacy:")})
	require.ErrorIs(t, err, ErrRedisTxnCleanupRejected)
	_, err = inspectRedisTxnCleanup(ctx, exact, 1, 30, [][]byte{key}, nil)
	require.ErrorIs(t, err, ErrRedisTxnCleanupRejected)
	plan, err := inspectRedisTxnCleanup(ctx, exact, 1, 30, [][]byte{key}, &pb.RedisTxnCleanupScope{LegacyPrefix: []byte("legacy:")})
	require.NoError(t, err)
	require.True(t, plan.GetCandidates()[0].GetCommitted())
	require.True(t, plan.GetCandidates()[0].GetRolledBack())
	require.NoError(t, st.PutAt(ctx, txnIntentKey(key), encodeTxnIntent(txnIntent{StartTS: 10, Value: []byte("changed")}), 25, 0))
	_, err = checkedRedisTxnCleanup(ctx, exact, 1, plan, false)
	require.ErrorIs(t, err, ErrRedisTxnCleanupRejected)
}

func TestRedisTxnCleanupChecksOperatorScope(t *testing.T) {
	key := []byte("!redis|str|protected:item")
	require.NoError(t, validateRedisTxnCleanupKeys([][]byte{key}, nil))
	scope := &pb.RedisTxnCleanupScope{ProtectedPrefix: []byte("protected:")}
	require.ErrorIs(t, validateRedisTxnCleanupKeys([][]byte{key}, scope), ErrRedisTxnCleanupRejected)

	legacy := []byte("legacy:old")
	require.ErrorIs(t, validateRedisTxnCleanupKeys([][]byte{legacy}, scope), ErrRedisTxnCleanupRejected)
	scope.LegacyPrefix = []byte("legacy:")
	require.NoError(t, validateRedisTxnCleanupKeys([][]byte{legacy}, scope))

	scope.LegacyPrefix = []byte("!ddb|")
	require.ErrorIs(t, validateRedisTxnCleanupKeys([][]byte{[]byte("!ddb|item|active")}, scope), ErrRedisTxnCleanupRejected)
}
