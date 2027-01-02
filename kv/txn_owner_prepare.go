package kv

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/bootjp/elastickv/internal/txnrecord"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// The expiry is a lease hint, never proof that a commit timestamp was
// reserved. Replaying at a different wall clock must reproduce the lock.
func prepareLockExpiry(meta TxnMeta) uint64 {
	if meta.Owner == (txnOwner{}) {
		return txnLockExpireAt(meta.LockTTLms)
	}
	wall := meta.CommitTS >> hlcLogicalBits
	ttl := min(meta.LockTTLms, maxTxnLockTTLms)
	if wall > (math.MaxUint64>>hlcLogicalBits)-ttl {
		return math.MaxUint64
	}
	return (wall + ttl) << hlcLogicalBits
}

func (f *kvFSM) replayOwnerPrepare(ctx context.Context, r *pb.Request, meta TxnMeta, uniq []*pb.Mutation) (bool, error) {
	if meta.Owner == (txnOwner{}) {
		return false, nil
	}
	if err := validateOwnerProjection(f.shardGroupID, r, meta); err != nil {
		return false, err
	}
	if ownerContainsPrimary(r, meta.PrimaryKey) {
		if err := f.checkPrepareSlot(ctx, meta, r.Ts, r.ReadKeys); err != nil {
			return false, err
		}
	}
	return f.checkPreparedSet(ctx, r, meta, uniq)
}

func (f *kvFSM) checkPreparedSet(ctx context.Context, r *pb.Request, meta TxnMeta, uniq []*pb.Mutation) (bool, error) {
	// Check the primary before another key can return a generic conflict.
	if primary := slices.IndexFunc(uniq, func(mut *pb.Mutation) bool { return bytes.Equal(mut.Key, meta.PrimaryKey) }); primary > 0 {
		uniq = slices.Clone(uniq)
		uniq[0], uniq[primary] = uniq[primary], uniq[0]
	}
	found := 0
	for _, mut := range uniq {
		lock, _, intentKey, exists, err := f.txnLockForMutationKey(ctx, mut.Key, r.ReadKeys)
		if err != nil {
			return false, err
		}
		if !exists {
			continue
		}
		if err := f.matchPreparedOwner(ctx, r.Ts, meta, mut, lock, intentKey); err != nil {
			return false, err
		}
		found++
	}
	if found > 0 && found != len(uniq) {
		return false, errors.Wrap(ErrTxnInvalidMeta, "partial prepare replay")
	}
	return found > 0, nil
}

func (f *kvFSM) checkPrepareSlot(ctx context.Context, meta TxnMeta, start uint64, reads [][]byte) error {
	slot := meta.decisionSlot(start)
	for _, commit := range []bool{true, false} {
		data, found, err := f.readDecisionData(ctx, slot, reads, commit)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		conflict := store.NewWriteConflictError(slot.primary)
		ts, owner, valid := txnrecord.Decision(data, commit)
		if valid && owner != (txnOwner{}) && owner != slot.owner && (!commit || ts > slot.start) {
			return errors.WithStack(&foreignPrimaryOwnerConflict{cause: conflict})
		}
		return errors.WithStack(conflict)
	}
	return nil
}

type foreignPrimaryOwnerConflict struct {
	cause error
}

func (e *foreignPrimaryOwnerConflict) Error() string { return e.cause.Error() }
func (e *foreignPrimaryOwnerConflict) Unwrap() error { return e.cause }

func (f *kvFSM) matchPreparedOwner(ctx context.Context, start uint64, meta TxnMeta, mut *pb.Mutation, lock txnLock, intentKey []byte) error {
	if lock.StartTS != start || !bytes.Equal(lock.PrimaryKey, meta.PrimaryKey) {
		return NewTxnLockedError(mut.Key)
	}
	if lock.Owner != meta.Owner {
		conflict := store.NewWriteConflictError(mut.Key)
		if bytes.Equal(mut.Key, meta.PrimaryKey) {
			return errors.WithStack(&foreignPrimaryOwnerConflict{cause: conflict})
		}
		return errors.WithStack(conflict)
	}
	if lock.CommitTS != meta.PrepareCommitTS || lock.TTLExpireAt != prepareLockExpiry(meta) || lock.IsPrimaryKey != bytes.Equal(mut.Key, meta.PrimaryKey) {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	return f.matchPreparedIntent(ctx, start, mut, intentKey)
}

func (f *kvFSM) matchPreparedIntent(ctx context.Context, start uint64, mut *pb.Mutation, intentKey []byte) error {
	want, err := txnIntentFromPBMutation(mut, start)
	if err != nil {
		return err
	}
	intent, ok, err := f.txnIntentForCommit(ctx, intentKey)
	if err != nil {
		return err
	}
	if !ok || intent.StartTS != start || intent.Op != want.Op || !bytes.Equal(intent.Value, want.Value) {
		return errors.Wrap(ErrTxnInvalidMeta, "prepared intent does not match the owner")
	}
	return nil
}
