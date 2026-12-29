package kv

import (
	"bytes"
	"context"
	"math"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/txnrecord"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func loseOwnerReply(phase pb.Phase) func(*pb.Request) error {
	return func(r *pb.Request) error {
		if r.Phase == phase {
			return ErrTransactionOutcomeUnknown
		}
		return nil
	}
}

func (p *ownerTestParticipant) readOwnerRecord(t *testing.T, key []byte) []byte {
	t.Helper()
	b, err := p.fsm.store.GetAt(t.Context(), key, ^uint64(0))
	require.NoError(t, err)
	return b
}

func ownerTerminal(t *testing.T, p *ownerTestParticipant, phase pb.Phase) *pb.Request {
	t.Helper()
	req := proto.CloneOf(p.entries[0])
	meta, muts, err := extractTxnMeta(req.Mutations)
	require.NoError(t, err)
	require.NotZero(t, meta.Owner)
	plan := multiShardTxn{primaryKey: meta.PrimaryKey, owner: meta.Owner}
	req.Phase = phase
	req.Mutations = append([]*pb.Mutation{plan.terminalMeta(meta.CommitTS)}, keyMutations(muts)...)
	return req
}

func TestTxnOwnerUncertainPrepareReplay(t *testing.T) {
	t.Parallel()
	for _, evidence := range []bool{true, false} {
		c := newOwnerTestCluster(t, evidence)
		secondary := c.groups[1]
		secondary.after = loseOwnerReply(pb.Phase_PREPARE)
		_, err := c.coordinator().Dispatch(t.Context(), ownerTestRequest("original", 10, 30))
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
		secondary.after = nil
		require.Len(t, secondary.entries, 1)
		prepared := proto.CloneOf(secondary.entries[0])
		before := secondary.readOwnerRecord(t, txnLockKey([]byte("a")))
		_, err = c.coordinator().Dispatch(t.Context(), ownerTestRequest("foreign", 10, 30))
		require.ErrorIs(t, err, store.ErrWriteConflict)
		require.Len(t, secondary.entries, 1)
		// The exact PREPARE can be delivered after coordinator replacement.
		_, err = secondary.Commit(t.Context(), []*pb.Request{prepared})
		require.NoError(t, err)
		require.Equal(t, before, secondary.readOwnerRecord(t, txnLockKey([]byte("a"))))
		altered := proto.CloneOf(prepared)
		altered.Mutations[1].Key = []byte("b")
		_, err = secondary.Commit(t.Context(), []*pb.Request{altered})
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
		_, err = secondary.fsm.store.GetAt(t.Context(), txnLockKey([]byte("b")), 100)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		for _, p := range []*ownerTestParticipant{c.groups[2], secondary} {
			_, err = p.Commit(t.Context(), []*pb.Request{ownerTerminal(t, p, pb.Phase_COMMIT)})
			require.NoError(t, err)
		}
		require.Equal(t, "original", string(secondary.readOwnerRecord(t, []byte("a"))))
		_, err = c.coordinator().Dispatch(t.Context(), ownerTestRequest("fresh", 50, 60))
		require.NoError(t, err)
		require.Equal(t, "fresh", string(secondary.readOwnerRecord(t, []byte("a"))))
	}
}

func TestTxnOwnerRejectedCleanupDoesNotFreeOtherLocks(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		before, after func(*pb.Request) error
		committed     bool
	}{
		{"rollback reply lost", nil, loseOwnerReply(pb.Phase_ABORT), false},
		{"commit won", nil, nil, true},
		{"primary unreachable", loseOwnerReply(pb.Phase_ABORT), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOwnerTestCluster(t, false)
			primary := c.groups[2]
			primary.before = func(r *pb.Request) error {
				if r.Phase == pb.Phase_COMMIT {
					if tc.committed {
						_, err := primary.localApplyTransactional.Commit(t.Context(), []*pb.Request{r})
						require.NoError(t, err)
					}
					return store.NewWriteConflictError([]byte("z"))
				}
				if tc.before != nil {
					return tc.before(r)
				}
				return nil
			}
			primary.after = tc.after
			_, err := c.coordinator().Dispatch(t.Context(), ownerTestRequest("first", 10, 30))
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			require.Len(t, c.groups[1].entries, 1, "no secondary ABORT without primary rollback proof")
			primary.before, primary.after = nil, nil
			_, err = c.coordinator().Dispatch(t.Context(), ownerTestRequest("other", 10, 40))
			require.ErrorIs(t, err, store.ErrWriteConflict)
			require.Len(t, c.groups[1].entries, 1)
			lock, _ := c.preparedSecondary(t)
			s := NewShardStore(c.engine, c.shards())
			require.NoError(t, s.resolveTxnLockForKey(t.Context(), c.shards()[1], []byte("a"), lock))
			_, err = c.groups[1].fsm.store.GetAt(t.Context(), txnLockKey([]byte("a")), ^uint64(0))
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			value, err := c.groups[1].fsm.store.GetAt(t.Context(), []byte("a"), ^uint64(0))
			if tc.committed {
				require.NoError(t, err)
				require.Equal(t, []byte("first"), value)
			} else {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
		})
	}
}

func TestTxnOwnerDecisionMutations(t *testing.T) {
	t.Parallel()

	primary := []byte("primary")
	for _, owner := range []txnOwner{{}, {1, 2, 3}} {
		meta := TxnMeta{PrimaryKey: primary, Owner: owner}
		slot := meta.decisionSlot(10)
		commit := slot.commitMutation(20)
		rollback := slot.rollbackMutation()

		require.Equal(t, store.OpTypePut, commit.Op)
		require.Equal(t, store.OpTypePut, rollback.Op)
		require.Equal(t, txnCommitKey(primary, 10), commit.Key)
		require.Equal(t, txnRollbackKey(primary, 10), rollback.Key)
		require.Equal(t, txnrecord.WithOwner(encodeTxnCommitRecord(20), owner), commit.Value)
		require.Equal(t, txnrecord.WithOwner(encodeTxnRollbackRecord(), owner), rollback.Value)

		ts, err := slot.decode(commit.Value, true)
		require.NoError(t, err)
		require.Equal(t, uint64(20), ts)
		_, err = slot.decode(rollback.Value, false)
		require.NoError(t, err)
	}
}

func TestTxnOwnerTerminalIsolation(t *testing.T) {
	t.Parallel()
	for _, phase := range []pb.Phase{pb.Phase_COMMIT, pb.Phase_ABORT} {
		c := newOwnerTestCluster(t, false)
		primary := c.groups[2]
		primary.after = loseOwnerReply(pb.Phase_PREPARE)
		_, err := c.coordinator().Dispatch(t.Context(), ownerTestRequest("first", 10, 30))
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
		primary.after = nil
		own := ownerTerminal(t, primary, phase)
		foreign := proto.CloneOf(own)
		m, _, err := extractTxnMeta(foreign.Mutations)
		require.NoError(t, err)
		expected := m.Owner
		m.Owner[0] ^= 1
		foreign.Mutations[0].Value = EncodeTxnMeta(m)
		legacy := proto.CloneOf(own)
		legacy.Mutations[0].Value = ownerBaseMeta(m)
		for _, bad := range []*pb.Request{foreign, legacy} {
			_, err = primary.Commit(t.Context(), []*pb.Request{bad})
			require.ErrorIs(t, err, ErrTxnInvalidMeta)
		}
		for range 2 {
			_, err = primary.Commit(t.Context(), []*pb.Request{own})
			require.NoError(t, err)
		}
		for _, bad := range []*pb.Request{foreign, legacy} {
			_, err = primary.Commit(t.Context(), []*pb.Request{bad})
			require.ErrorIs(t, err, ErrTxnInvalidMeta)
		}
		key := txnCommitKey(m.PrimaryKey, own.Ts)
		if phase == pb.Phase_ABORT {
			key = txnRollbackKey(m.PrimaryKey, own.Ts)
		}
		_, owner, ok := txnrecord.Decision(primary.readOwnerRecord(t, key), phase == pb.Phase_COMMIT)
		require.True(t, ok)
		require.Equal(t, expected, owner)
	}
}

func TestTxnOwnerSecondaryTerminalIsolation(t *testing.T) {
	t.Parallel()
	for _, phase := range []pb.Phase{pb.Phase_COMMIT, pb.Phase_ABORT} {
		t.Run(phase.String(), func(t *testing.T) {
			c := newOwnerTestCluster(t, false)
			secondary := c.groups[1]
			secondary.after = loseOwnerReply(pb.Phase_PREPARE)
			_, err := c.coordinator().Dispatch(t.Context(), ownerTestRequest("first", 10, 30))
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			secondary.after = nil
			own := ownerTerminal(t, secondary, phase)
			meta, _, err := extractTxnMeta(own.Mutations)
			require.NoError(t, err)
			key := []byte("a")
			lockKey, intentKey := txnLockKey(key), txnIntentKey(key)
			lock := secondary.readOwnerRecord(t, lockKey)
			intent := secondary.readOwnerRecord(t, intentKey)
			foreign := meta.Owner
			foreign[0] ^= 1
			for _, owner := range []txnOwner{foreign, {}} {
				bad := proto.CloneOf(own)
				meta.Owner = owner
				bad.Mutations[0].Value = EncodeTxnMeta(meta)
				_, err = secondary.Commit(t.Context(), []*pb.Request{bad})
				require.ErrorIs(t, err, ErrTxnInvalidMeta)
				require.Equal(t, lock, secondary.readOwnerRecord(t, lockKey))
				require.Equal(t, intent, secondary.readOwnerRecord(t, intentKey))
			}
			primary := c.groups[2]
			_, err = primary.Commit(t.Context(), []*pb.Request{ownerTerminal(t, primary, phase)})
			require.NoError(t, err)
			_, err = secondary.Commit(t.Context(), []*pb.Request{own})
			require.NoError(t, err)
			for _, internalKey := range [][]byte{lockKey, intentKey} {
				_, err = secondary.fsm.store.GetAt(t.Context(), internalKey, ^uint64(0))
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
			value, err := secondary.fsm.store.GetAt(t.Context(), key, ^uint64(0))
			if phase == pb.Phase_COMMIT {
				require.NoError(t, err)
				require.Equal(t, []byte("first"), value)
			} else {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
		})
	}
}

func TestTxnOwnerExpiryIndependentOfReplicaClock(t *testing.T) {
	t.Parallel()
	const physicalMS = uint64(1_000_000)
	const commitTS = physicalMS<<hlcLogicalBits | 7
	requests := ownerPrepareRequests()
	for _, req := range requests {
		meta, _, err := extractTxnMeta(req.Mutations)
		require.NoError(t, err)
		meta.CommitTS = commitTS
		if meta.PrepareCommitTS != 0 {
			meta.PrepareCommitTS = commitTS
		}
		req.Mutations[0].Value = EncodeTxnMeta(meta)
	}
	_, err := bindTxnOwner(requests, 2)
	require.NoError(t, err)
	var first []byte
	for range 2 {
		replica := newOwnerTestCluster(t, true).groups[2]
		_, err = replica.Commit(t.Context(), []*pb.Request{requests[2]})
		require.NoError(t, err)
		data := replica.readOwnerRecord(t, txnLockKey([]byte("z")))
		lock, err := decodeTxnLock(data)
		require.NoError(t, err)
		require.Equal(t, (physicalMS+defaultTxnLockTTLms)<<hlcLogicalBits, lock.TTLExpireAt)
		if first != nil {
			require.Equal(t, first, data)
			break
		}
		first = data
		time.Sleep(2 * time.Millisecond)
	}
}

func TestTxnOwnerExpiryBounds(t *testing.T) {
	t.Parallel()
	const maxPhysicalMS = uint64(math.MaxUint64 >> hlcLogicalBits)
	for _, tc := range []struct {
		name       string
		physicalMS uint64
		ttlMS      uint64
		want       uint64
	}{
		{"bounded TTL", 1_000_000, math.MaxUint64, (1_000_000 + maxTxnLockTTLms) << hlcLogicalBits},
		{"last representable deadline", maxPhysicalMS - maxTxnLockTTLms, maxTxnLockTTLms, maxPhysicalMS << hlcLogicalBits},
		{"saturated deadline", maxPhysicalMS - maxTxnLockTTLms + 1, maxTxnLockTTLms, math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := TxnMeta{Owner: txnOwner{1}, CommitTS: tc.physicalMS<<hlcLogicalBits | 7, LockTTLms: tc.ttlMS}
			require.Equal(t, tc.want, prepareLockExpiry(meta))
		})
	}
}

func TestTxnOwnerReplayAfterPartialResolution(t *testing.T) {
	t.Parallel()
	c := newOwnerTestCluster(t, false)
	primary, secondary := c.groups[2], c.groups[1]
	secondary.after = loseOwnerReply(pb.Phase_PREPARE)
	request := ownerTestRequest("committed", 10, 30)
	request.Elems = append(request.Elems, &Elem[OP]{Op: Put, Key: []byte("b"), Value: []byte("also committed")})
	_, err := c.coordinator().Dispatch(t.Context(), request)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	secondary.after = nil
	_, err = primary.Commit(t.Context(), []*pb.Request{ownerTerminal(t, primary, pb.Phase_COMMIT)})
	require.NoError(t, err)
	// A reader resolves just "a" from the durable primary commit.
	lock, _ := c.preparedSecondary(t)
	groups := c.shards()
	s := NewShardStore(c.engine, groups)
	require.NoError(t, s.resolveTxnLockForKey(t.Context(), groups[1], []byte("a"), lock))
	before := secondary.readOwnerRecord(t, txnLockKey([]byte("b")))
	_, err = secondary.Commit(t.Context(), []*pb.Request{secondary.entries[0]})
	require.ErrorIs(t, err, ErrTxnInvalidMeta)
	require.Equal(t, before, secondary.readOwnerRecord(t, txnLockKey([]byte("b"))))
	_, err = secondary.fsm.store.GetAt(t.Context(), txnLockKey([]byte("a")), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	require.NoError(t, s.resolveTxnLockForKey(t.Context(), groups[1], []byte("b"), lock))
	require.Equal(t, []byte("also committed"), secondary.readOwnerRecord(t, []byte("b")))
}

func TestTxnOwnerNoRollbackForMissingPrimary(t *testing.T) {
	t.Parallel()
	reqs := ownerPrepareRequests()
	_, err := bindTxnOwner(reqs, 2)
	require.NoError(t, err)
	primary := newOwnerTestCluster(t, true).groups[2]
	_, err = abortOwnedPrimary(t.Context(), primary, []*pb.Request{reqs[2]})
	require.ErrorIs(t, err, ErrTxnInvalidMeta)
	_, err = primary.fsm.store.GetAt(t.Context(), txnRollbackKey([]byte("z"), 10), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

// Inject an inconsistent recovered read without creating a newer MVCC
// tombstone, which would independently reject the terminal write via OCC.
type missingOwnedIntentStore struct {
	store.MVCCStore
	intentKey []byte
}

func (s missingOwnedIntentStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if bytes.Equal(key, s.intentKey) {
		return nil, store.ErrKeyNotFound
	}
	return s.MVCCStore.GetAt(ctx, key, ts)
}

func TestTxnOwnerCommitRejectsMissingIntent(t *testing.T) {
	t.Parallel()
	for _, evidence := range []bool{false, true} {
		c := newOwnerTestCluster(t, evidence)
		secondary := c.groups[1]
		secondary.after = loseOwnerReply(pb.Phase_PREPARE)
		_, err := c.coordinator().Dispatch(t.Context(), ownerTestRequest("saved", 10, 30))
		require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
		secondary.after = nil
		primary := c.groups[2]
		_, err = primary.Commit(t.Context(), []*pb.Request{ownerTerminal(t, primary, pb.Phase_COMMIT)})
		require.NoError(t, err)

		key := []byte("a")
		lockKey, intentKey := txnLockKey(key), txnIntentKey(key)
		lock := secondary.readOwnerRecord(t, lockKey)
		intent := secondary.readOwnerRecord(t, intentKey)
		underlying := secondary.fsm.store
		secondary.fsm.store = missingOwnedIntentStore{MVCCStore: underlying, intentKey: intentKey}
		_, err = secondary.Commit(t.Context(), []*pb.Request{ownerTerminal(t, secondary, pb.Phase_COMMIT)})
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
		require.Equal(t, lock, secondary.readOwnerRecord(t, lockKey))
		_, err = underlying.GetAt(t.Context(), key, ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		retained, err := underlying.GetAt(t.Context(), intentKey, ^uint64(0))
		require.NoError(t, err)
		require.Equal(t, intent, retained)
	}
}
