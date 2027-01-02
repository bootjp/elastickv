package kv

import (
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func (c *ownerTestCluster) preparedSecondary(t *testing.T) (txnLock, *store.KVPair) {
	t.Helper()
	key := txnLockKey([]byte("a"))
	data := c.groups[1].readOwnerRecord(t, key)
	lock, err := decodeTxnLock(data)
	require.NoError(t, err)
	require.NotZero(t, lock.Owner)
	return lock, &store.KVPair{Key: key, Value: data}
}

func TestTxnOwnerLostCommitResolution(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"foreground", "background", "scan", "backup", "foreign"} {
		t.Run(method, func(t *testing.T) {
			ctx := t.Context()
			c := newOwnerTestCluster(t, true)
			c.groups[2].after = loseOwnerReply(pb.Phase_COMMIT)
			_, err := c.coordinator().Dispatch(ctx, ownerTestRequest("first", 10, 30))
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			c.groups[2].after = nil
			groups := c.shards()
			s := NewShardStore(c.engine, groups)
			lock, kvp := c.preparedSecondary(t)
			key := []byte("a")
			switch method {
			case "foreground":
				err = s.resolveTxnLockForKey(ctx, groups[1], key, lock)
			case "background":
				err = (&LockResolver{store: s}).resolveExpiredLock(ctx, groups[1], key, lock)
			case "foreign":
				lock.Owner[0] ^= 1
				_, _, err = s.primaryTxnStatus(ctx, lock)
				require.ErrorIs(t, err, ErrTxnInvalidMeta)
				return
			case "scan", "backup":
				plan := newScanLockPlan(2)
				var schedule func(*store.KVPair) error
				if method == "scan" {
					schedule = func(kv *store.KVPair) error { return s.planScanLockFromLockKVP(ctx, plan, kv) }
				} else {
					schedule = func(kv *store.KVPair) error {
						return s.planBackupLockResolutionAt(ctx, BackupRouteSnapshot{}, plan, kv, 40)
					}
				}
				require.NoError(t, schedule(kvp))
				foreign := lock
				foreign.Owner[0] ^= 1
				require.ErrorIs(t, schedule(&store.KVPair{Key: txnLockKey([]byte("b")), Value: encodeTxnLock(foreign)}), ErrTxnInvalidMeta, "a cached decision cannot authorize a different owner")
				err = applyScanLockResolutions(ctx, groups[1], plan)
			}
			require.NoError(t, err)
			require.Equal(t, []byte("first"), c.groups[1].readOwnerRecord(t, key))
		})
	}
}

func TestTxnOwnerExpiredSecondaryRequiresRollback(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		ctx := t.Context()
		c := newOwnerTestCluster(t, false)
		c.groups[1].after = loseOwnerReply(pb.Phase_PREPARE)
		_, err := c.coordinator().Dispatch(ctx, ownerTestRequest("abandoned", 10, 30))
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
		c.groups[1].after = nil
		lock, _ := c.preparedSecondary(t)
		require.True(t, txnLockExpired(lock))
		if missing {
			c.groups[2] = newOwnerTestCluster(t, false).groups[2]
		}
		groups := c.shards()
		s := NewShardStore(c.engine, groups)
		if missing {
			status, _, statusErr := (&LockResolver{store: s}).backgroundPrimaryTxnStatus(ctx, lock)
			require.NoError(t, statusErr)
			require.Equal(t, txnStatusPending, status)
			status, _, statusErr = s.primaryTxnStatus(ctx, lock)
			require.NoError(t, statusErr)
			require.Equal(t, txnStatusPending, status)
			continue
		}
		require.NoError(t, s.resolveTxnLockForKey(ctx, groups[1], []byte("a"), lock))
		_, err = c.groups[1].fsm.store.GetAt(ctx, txnLockKey([]byte("a")), 40)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		status, _, err := s.primaryTxnStatus(ctx, lock)
		require.NoError(t, err)
		require.Equal(t, txnStatusRolledBack, status)
		lock.Owner[0] ^= 1
		_, _, err = s.primaryTxnStatus(ctx, lock)
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
	}
}

func TestTxnOwnerNeverEligibleForLegacyCleanup(t *testing.T) {
	t.Parallel()
	lock := txnLock{StartTS: 10, TTLExpireAt: 20, PrimaryKey: []byte("!lst|meta|primary")}
	require.True(t, validRedisTxnCleanupLock(lock, 25, true))
	lock.Owner[0] = 1
	require.False(t, validRedisTxnCleanupLock(lock, 25, true))
	require.False(t, validRedisTxnCleanupLock(lock, 25, false))
}

type missingOwnerReply struct {
	Transactional
	calls int
	reply *TransactionResponse
}

func (tx *missingOwnerReply) Commit(context.Context, []*pb.Request) (*TransactionResponse, error) {
	tx.calls++
	return tx.reply, nil
}

func TestTxnOwnerMissingAbortReply(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"foreground", "background", "admitted", "explicit"} {
		for _, tc := range []struct {
			name  string
			reply *TransactionResponse
		}{{"nil", nil}, {"zero index", &TransactionResponse{}}} {
			t.Run(method+"/"+tc.name, func(t *testing.T) { checkMissingAbortReply(t, method, tc.reply) })
		}
	}
}

func checkMissingAbortReply(t *testing.T, method string, reply *TransactionResponse) {
	t.Helper()
	ctx := t.Context()
	c := newOwnerTestCluster(t, false)
	c.groups[1].after = loseOwnerReply(pb.Phase_PREPARE)
	_, err := c.coordinator().Dispatch(ctx, ownerTestRequest("saved", 10, 30))
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	c.groups[1].after = nil
	groups := c.shards()
	missing := &missingOwnerReply{Transactional: groups[2].Txn, reply: reply}
	groups[2].Txn = missing
	s := NewShardStore(c.engine, groups)
	lock, original := c.preparedSecondary(t)
	key := []byte("a")
	switch method {
	case "foreground":
		err = s.resolveTxnLockForKey(ctx, groups[1], key, lock)
		require.ErrorIs(t, err, ErrTxnLocked)
	case "background":
		// A best-effort resolver yields while the primary remains pending.
		require.NoError(t, (&LockResolver{store: s}).resolveExpiredLock(ctx, groups[1], key, lock))
	case "admitted":
		resolver := &LockResolver{store: s, operationAdmission: func(ctx context.Context, _ uint64, _ AdmissionPurpose) (context.Context, func(error) error, error) {
			return ctx, func(err error) error { return err }, nil
		}}
		err = resolver.resolveExpiredLock(ctx, groups[1], key, lock)
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	case "explicit":
		_, err = abortOwnedPrimary(ctx, missing, []*pb.Request{c.groups[2].entries[0]})
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	}
	require.Equal(t, 1, missing.calls)
	require.Equal(t, original.Value, c.groups[1].readOwnerRecord(t, original.Key))
	require.Len(t, c.groups[1].entries, 1)
	_, err = c.groups[2].Commit(ctx, []*pb.Request{ownerTerminal(t, c.groups[2], pb.Phase_COMMIT)})
	require.NoError(t, err)
	require.NoError(t, s.resolveTxnLockForKey(ctx, groups[1], key, lock))
	require.Equal(t, []byte("saved"), c.groups[1].readOwnerRecord(t, key))
}
