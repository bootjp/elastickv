package adapter

import (
	"context"
	"crypto/rand"

	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

const (
	txnAttemptIDSize   = 16
	redisAttemptIDSize = txnAttemptIDSize
)

func newTxnAttemptID() ([]byte, error) {
	id := make([]byte, txnAttemptIDSize)
	if _, err := rand.Read(id); err != nil {
		return nil, errors.WithStack(err)
	}
	return id, nil
}

func (r *RedisServer) requireTxnAttemptCapability(ctx context.Context, primary []byte) error {
	if r.txnAttemptCapabilityGate == nil {
		return nil
	}
	if err := r.txnAttemptCapabilityGate(ctx, primary); err != nil {
		return errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	}
	return nil
}

// During rollout only a first dispatch may use the legacy format. Never
// reconstruct a prior outcome from user data when no receipt was requested.
func (r *RedisServer) dispatchInitialAttempt(ctx context.Context, group *kv.OperationGroup[kv.OP]) ([]byte, error) {
	err := r.requireTxnAttemptCapability(ctx, kv.PrimaryKeyForElems(group.Elems))
	if errors.Is(err, kv.ErrTxnAttemptInactive) {
		if group.ObservedRouteVersion == kv.ObservedRouteVersionZero {
			group.ObservedRouteVersion = 0
		}
		_, err = kv.DispatchWithReadTimestamp(ctx, r.coordinator, group)
		if shouldPreserveRedisTxnAttempt(err) && !errors.Is(err, kv.ErrTxnLocked) {
			return nil, errors.Join(kv.ErrTransactionOutcomeUnknown, err)
		}
		return nil, errors.WithStack(err)
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	id, err := newTxnAttemptID()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	group.TxnAttemptID = id
	_, err = kv.DispatchWithReadTimestamp(ctx, r.coordinator, group)
	return id, errors.WithStack(err)
}

func preserveInitialAttempt(id []byte, err error) bool {
	return len(id) > 0 && shouldPreserveRedisTxnAttempt(err)
}
