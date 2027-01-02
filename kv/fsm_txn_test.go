package kv

import (
	"context"
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func applyFSMRequest(t *testing.T, fsm *kvFSM, req *pb.Request) error {
	t.Helper()

	data, err := proto.Marshal(req)
	require.NoError(t, err)

	resp := fsm.Apply(data)
	if resp == nil {
		return nil
	}
	if err, ok := resp.(error); ok {
		return err
	}
	return fmt.Errorf("unexpected apply response type: %T", resp)
}

func TestTxnDuplicateMutations_LastWriteWins(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(10)
	commitTS := uint64(20)
	key := []byte("k")

	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v1")},
			{Op: pb.Op_DEL, Key: key},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: key},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, commit))

	_, err := st.GetAt(ctx, key, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestPrepareAllowsIdempotentRetryForSameStartTSAndPrimary(t *testing.T) {
	t.Parallel()

	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(10)
	primaryKey := []byte("p")
	key := []byte("k")

	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v")},
		},
	}

	require.NoError(t, applyFSMRequest(t, fsm, prepare))
	require.NoError(t, applyFSMRequest(t, fsm, prepare))
}

func TestPrepareRejectsSameStartTSDifferentPrimary(t *testing.T) {
	t.Parallel()

	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(10)
	key := []byte("k")

	first := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: []byte("p1"), LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v1")},
		},
	}
	second := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: []byte("p2"), LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v2")},
		},
	}

	require.NoError(t, applyFSMRequest(t, fsm, first))
	err := applyFSMRequest(t, fsm, second)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTxnLocked)
}

func TestOnePhaseBatchLockCheckPreservesMutationOrder(t *testing.T) {
	t.Parallel()

	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    10,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: []byte("p"), LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: []byte("z"), Value: []byte("vz")},
			{Op: pb.Op_PUT, Key: []byte("a"), Value: []byte("va")},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	onePhase := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_NONE,
		Ts:    20,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: []byte("z"), CommitTS: 30})},
			{Op: pb.Op_PUT, Key: []byte("z"), Value: []byte("new-z")},
			{Op: pb.Op_PUT, Key: []byte("a"), Value: []byte("new-a")},
		},
	}
	err := applyFSMRequest(t, fsm, onePhase)
	require.ErrorIs(t, err, ErrTxnLocked)
	key, _, ok := TxnLockedDetails(err)
	require.True(t, ok)
	require.Equal(t, []byte("z"), key)
}

func TestCommitIsIdempotentAfterCommitRecordExists(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(13)
	commitTS := uint64(23)
	key := []byte("k")

	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v")},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: key},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, commit))
	require.NoError(t, applyFSMRequest(t, fsm, commit))

	value, err := st.GetAt(ctx, key, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), value)

	_, err = st.GetAt(ctx, txnLockKey(key), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, txnIntentKey(key), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)

	commitRecord, err := st.GetAt(ctx, txnCommitKey(key, startTS), ^uint64(0))
	require.NoError(t, err)
	gotCommitTS, err := decodeTxnCommitRecord(commitRecord)
	require.NoError(t, err)
	require.Equal(t, commitTS, gotCommitTS)
}

func TestCommitApplyStartTSUsesStagedCommitRecord(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	primary := []byte("pk")
	startTS := uint64(10)
	commitTS := uint64(20)
	readKeys := [][]byte{distribution.MigrationStagedDataKey(9, primary)}
	stagedCommitKey := distribution.MigrationStagedDataKey(9, txnCommitKey(primary, startTS))
	require.NoError(t, st.PutAt(ctx, stagedCommitKey, encodeTxnCommitRecord(commitTS), commitTS, 0))

	applyStartTS, err := fsm.commitApplyStartTS(ctx, TxnMeta{PrimaryKey: primary, CommitTS: commitTS}, startTS, readKeys)
	require.NoError(t, err)
	require.Equal(t, commitTS, applyStartTS)
}

func TestCommitRejectsStagedRollbackRecord(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	primary := []byte("pk")
	startTS := uint64(10)
	commitTS := uint64(20)
	readKeys := [][]byte{distribution.MigrationStagedDataKey(9, primary)}
	stagedRollbackKey := distribution.MigrationStagedDataKey(9, txnRollbackKey(primary, startTS))
	require.NoError(t, st.PutAt(ctx, stagedRollbackKey, encodeTxnRollbackRecord(), startTS, 0))

	_, err := fsm.commitApplyStartTS(ctx, TxnMeta{PrimaryKey: primary, CommitTS: commitTS}, startTS, readKeys)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTxnAlreadyAborted)
}

func TestCommitCleansUpStagedPreparedArtifacts(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	primary := []byte("pk")
	startTS := uint64(10)
	commitTS := uint64(20)
	jobID := uint64(9)
	stagedLockKey := distribution.MigrationStagedDataKey(jobID, txnLockKey(primary))
	stagedIntentKey := distribution.MigrationStagedDataKey(jobID, txnIntentKey(primary))
	require.NoError(t, st.PutAt(ctx, stagedLockKey, encodeTxnLock(txnLock{
		StartTS:      startTS,
		PrimaryKey:   primary,
		IsPrimaryKey: true,
	}), startTS, 0))
	require.NoError(t, st.PutAt(ctx, stagedIntentKey, encodeTxnIntent(txnIntent{
		StartTS: startTS,
		Op:      txnIntentOpPut,
		Value:   []byte("v"),
	}), startTS, 0))

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		ReadKeys: [][]byte{
			distribution.MigrationStagedDataKey(jobID, primary),
		},
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primary, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primary},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, commit))

	value, err := st.GetAt(ctx, primary, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), value)
	_, err = st.GetAt(ctx, stagedLockKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, stagedIntentKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestCommitIsIdempotentOnSecondaryShardWhenKeyAlreadyCommitted(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(15)
	commitTS := uint64(25)
	primaryKey := []byte("p") // lives on another shard; no txnCommitKey here
	userKey := []byte("k")

	// PREPARE: write lock and intent for userKey.
	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: userKey, Value: []byte("v")},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	// Simulate a partial commit: the data key is written at commitTS but the
	// txn lock/intent are still present (inconsistent state that the
	// secondary-shard idempotency check must handle).
	require.NoError(t, st.PutAt(ctx, userKey, []byte("v"), commitTS, 0))

	// COMMIT on this secondary shard (no txnCommitKey for primaryKey here).
	// Without the secondary-shard LatestCommitTS check this would fail with a
	// write-conflict error because userKey@commitTS > startTS.
	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: userKey},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, commit))

	// The committed value should still be readable.
	v, err := st.GetAt(ctx, userKey, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), v)

	// The lock and intent should be cleaned up.
	_, err = st.GetAt(ctx, txnLockKey(userKey), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, txnIntentKey(userKey), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestCommitPropagatesSecondaryShardLatestCommitTSError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	underlying := store.NewMVCCStore()
	userKey := []byte("k")
	startTS := uint64(16)
	commitTS := uint64(26)
	primaryKey := []byte("p") // no txnCommitKey in store → secondary-shard path

	// Set up a PREPARED state directly in the underlying store.
	lockVal := encodeTxnLock(txnLock{StartTS: startTS, PrimaryKey: primaryKey})
	require.NoError(t, underlying.PutAt(ctx, txnLockKey(userKey), lockVal, startTS, 0))
	intentVal := encodeTxnIntent(txnIntent{StartTS: startTS, Op: txnIntentOpPut, Value: []byte("v")})
	require.NoError(t, underlying.PutAt(ctx, txnIntentKey(userKey), intentVal, startTS, 0))

	// Write a conflicting version that will cause ApplyMutations to return a
	// write-conflict, triggering the LatestCommitTS fallback path.
	require.NoError(t, underlying.PutAt(ctx, userKey, []byte("other"), commitTS+1, 0))

	errorStore := erroringLatestCommitStore{MVCCStore: underlying, key: userKey}
	fsm, ok := NewKvFSMWithHLC(errorStore, NewHLC()).(*kvFSM)
	require.True(t, ok)

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primaryKey, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: userKey},
		},
	}
	err := applyFSMRequest(t, fsm, commit)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTestLatestCommitTS)
}

func TestCommitRejectsMissingPrimaryKey(t *testing.T) {
	t.Parallel()

	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(12)
	commitTS := uint64(22)
	key := []byte("k")

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: nil, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: key},
		},
	}
	err := applyFSMRequest(t, fsm, commit)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTxnPrimaryKeyRequired)
}

func TestCommitRejectsMissingPrimaryLockWithoutCommitRecord(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	primary := []byte("p")
	startTS := uint64(10)
	commitTS := uint64(20)
	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primary, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: primary},
		},
	}

	err := applyFSMRequest(t, fsm, commit)
	require.ErrorIs(t, err, ErrTxnInvalidMeta)
	_, err = st.GetAt(ctx, txnCommitKey(primary, startTS), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound, "a missing primary lock must not produce only a commit record")
}

func TestCommitRejectsMismatchedPrimaryKey(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(11)
	commitTS := uint64(21)
	key := []byte("k")
	primary := []byte("p1")
	wrongPrimary := []byte("p2")

	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: primary, LockTTLms: defaultTxnLockTTLms})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v1")},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: wrongPrimary, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: key},
		},
	}
	err := applyFSMRequest(t, fsm, commit)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTxnInvalidMeta)

	_, err = st.GetAt(ctx, key, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, txnLockKey(key), ^uint64(0))
	require.NoError(t, err)
}

func TestPrepareClampsHugeLockTTL(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(12)
	key := []byte("k")
	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, LockTTLms: ^uint64(0)})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v")},
		},
	}
	require.NoError(t, applyFSMRequest(t, fsm, prepare))

	lockBytes, err := st.GetAt(ctx, txnLockKey(key), ^uint64(0))
	require.NoError(t, err)
	lock, err := decodeTxnLock(lockBytes)
	require.NoError(t, err)
	require.NotEqual(t, ^uint64(0), lock.TTLExpireAt)

	now := hlcWallNow()
	require.Greater(t, lock.TTLExpireAt, now)
	maxDelta := maxTxnLockTTLms << hlcLogicalBits
	require.LessOrEqual(t, lock.TTLExpireAt-now, maxDelta)
}

func TestOnePhaseTxnCommitsWithoutTxnArtifacts(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	startTS := uint64(15)
	commitTS := uint64(25)
	key := []byte("k")
	req := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_NONE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, CommitTS: commitTS})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("v")},
		},
	}

	require.NoError(t, applyFSMRequest(t, fsm, req))

	value, err := st.GetAt(ctx, key, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), value)

	_, err = st.GetAt(ctx, txnLockKey(key), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, txnIntentKey(key), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = st.GetAt(ctx, txnCommitKey(key, startTS), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
