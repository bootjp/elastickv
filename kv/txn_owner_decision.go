package kv

import (
	"bytes"
	"context"
	"math"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// The key is shared by competing owners. Every reader of the decision
// must also verify the identity in its value, including after lock removal.
type txnDecisionSlot struct {
	primary []byte
	start   uint64
	owner   txnOwner
}

func (m TxnMeta) decisionSlot(start uint64) txnDecisionSlot {
	return txnDecisionSlot{m.PrimaryKey, start, m.Owner}
}

func (s txnDecisionSlot) key(commit bool) []byte {
	if commit {
		return txnCommitKey(s.primary, s.start)
	}
	return txnRollbackKey(s.primary, s.start)
}

func (s txnDecisionSlot) commitMutation(commitTS uint64) *store.KVPairMutation {
	return &store.KVPairMutation{
		Op:    store.OpTypePut,
		Key:   s.key(true),
		Value: txnrecord.WithOwner(encodeTxnCommitRecord(commitTS), s.owner),
	}
}

func (s txnDecisionSlot) rollbackMutation() *store.KVPairMutation {
	return &store.KVPairMutation{
		Op:    store.OpTypePut,
		Key:   s.key(false),
		Value: txnrecord.WithOwner(encodeTxnRollbackRecord(), s.owner),
	}
}

func (s txnDecisionSlot) decode(data []byte, commit bool) (uint64, error) {
	ts, owner, ok := txnrecord.Decision(data, commit)
	if !ok || owner != s.owner || (commit && ts <= s.start) {
		return 0, errors.Wrap(ErrTxnInvalidMeta, "invalid or foreign primary decision")
	}
	return ts, nil
}

func (s txnDecisionSlot) matches(lock txnLock) bool {
	return lock.StartTS == s.start && bytes.Equal(lock.PrimaryKey, s.primary) && lock.Owner == s.owner
}

func (f *kvFSM) readDecision(ctx context.Context, slot txnDecisionSlot, reads [][]byte, commit bool) (uint64, bool, error) {
	data, found, err := f.readDecisionData(ctx, slot, reads, commit)
	if err != nil || !found {
		return 0, false, err
	}
	ts, err := slot.decode(data, commit)
	return ts, err == nil, err
}

func (f *kvFSM) readDecisionData(ctx context.Context, slot txnDecisionSlot, reads [][]byte, commit bool) ([]byte, bool, error) {
	key := slot.key(commit)
	keys := append([][]byte{key}, stagedVisibilityKeysForReadAlias(reads, slot.primary, key)...)
	for _, k := range keys {
		data, err := f.store.GetAt(ctx, k, math.MaxUint64)
		if errors.Is(err, store.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, false, errors.WithStack(err)
		}
		return data, true, nil
	}
	return nil, false, nil
}

// A resolver must not manufacture a rollback for a missing owned primary.
// Legacy ABORTs retain the pre-enrollment missing-lock behavior.
func (f *kvFSM) requireRollbackOwner(ctx context.Context, slot txnDecisionSlot, reads [][]byte) error {
	if slot.owner == (txnOwner{}) {
		return nil
	}
	lock, _, _, found, err := f.txnLockForMutationKey(ctx, slot.primary, reads)
	if err != nil {
		return err
	}
	if !found || !lock.IsPrimaryKey || !slot.matches(lock) {
		return errors.Wrap(ErrTxnInvalidMeta, "owned rollback requires a matching prepared primary")
	}
	return nil
}

func (l txnLock) decisionSlot() txnDecisionSlot {
	return txnDecisionSlot{l.PrimaryKey, l.StartTS, l.Owner}
}

func (l txnLock) cacheKey() lockTxnKey {
	return lockTxnKey{startTS: l.StartTS, primary: string(l.PrimaryKey), owner: l.Owner}
}

// Read through the same live or captured route as the caller. A foreign
// decision is never evidence that a lock can be cleaned up.
func (s txnDecisionSlot) recordedStatus(ctx context.Context, ts uint64, get func(context.Context, []byte, uint64) ([]byte, error)) (txnStatus, uint64, error) {
	for _, commit := range []bool{true, false} {
		data, err := get(ctx, s.key(commit), ts)
		if errors.Is(err, store.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return txnStatusPending, 0, err
		}
		decisionTS, err := s.decode(data, commit)
		if err != nil {
			return txnStatusPending, 0, err
		}
		if !commit {
			return txnStatusRolledBack, 0, nil
		}
		if decisionTS <= ts {
			return txnStatusCommitted, decisionTS, nil
		}
	}
	return txnStatusPending, 0, nil
}

func (l txnLock) matchesOwnerForKey(m TxnMeta, key []byte) bool {
	return l.Owner == m.Owner && (l.Owner == (txnOwner{}) || l.IsPrimaryKey == bytes.Equal(key, m.PrimaryKey))
}
