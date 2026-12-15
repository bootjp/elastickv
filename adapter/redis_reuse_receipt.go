package adapter

import (
	"context"

	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

// confirmRedisReuse accepts only the receipt written atomically with this
// retry chain's successful Raft apply. User values and tombstones can match a
// different transaction at the same timestamp, so they cannot certify EXEC's
// cached read result.
func (r *RedisServer) confirmRedisReuse(ctx context.Context, elems []*kv.Elem[kv.OP], id []byte, commitTS, observedRouteVersion uint64, conflict error) (bool, error) {
	if err := r.ensureRedisReuseRouteStable(observedRouteVersion); err != nil {
		return false, err
	}
	primary := kv.PrimaryKeyForElems(elems)
	landed, err := r.probeRedisAttempt(ctx, id, primary)
	if err != nil {
		return false, errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	}
	if err := r.ensureRedisReuseRouteStable(observedRouteVersion); err != nil {
		return false, err
	}
	if landed {
		return true, nil
	}
	if kv.IsCertifiedOnePhaseConflict(conflict) {
		return false, nil
	}
	foreign, err := r.anyRedisWriteVersionAt(ctx, elems, commitTS)
	if err != nil || foreign {
		return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	if err := r.ensureRedisReuseRouteStable(observedRouteVersion); err != nil {
		return false, err
	}
	return false, nil
}

func (r *RedisServer) probeRedisAttempt(ctx context.Context, id []byte, primary []byte) (bool, error) {
	if len(primary) == 0 || len(id) != redisAttemptIDSize {
		return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	if reader, ok := r.store.(kv.TxnAttemptLatestReader); ok {
		landed, err := reader.TxnAttemptCommittedLatest(ctx, id, primary)
		return landed, errors.WithStack(err)
	}
	landed, err := kv.TxnAttemptCommittedLatest(ctx, r.store, id, primary)
	return landed, errors.WithStack(err)
}

func (r *RedisServer) probeRedisAttemptAt(ctx context.Context, id []byte, commitTS uint64, primary []byte) (bool, error) {
	if len(primary) == 0 || len(id) != redisAttemptIDSize {
		return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	if reader, ok := r.store.(kv.TxnAttemptReader); ok {
		landed, err := reader.TxnAttemptCommitted(ctx, id, commitTS, primary)
		return landed, errors.WithStack(err)
	}
	landed, err := kv.TxnAttemptCommitted(ctx, r.store, id, commitTS, primary)
	return landed, errors.WithStack(err)
}

// A foreign write at the same timestamp cannot justify rebuilding the
// command from a fresh snapshot; its outcome remains unknown.
func (r *RedisServer) anyRedisWriteVersionAt(ctx context.Context, elems []*kv.Elem[kv.OP], commitTS uint64) (bool, error) {
	probe := r.store.CommittedVersionAt
	if authoritative, ok := r.store.(interface {
		CommittedVersionAtAuthoritative(context.Context, []byte, uint64) (bool, error)
	}); ok {
		probe = authoritative.CommittedVersionAtAuthoritative
	}
	seen := make(map[string]struct{}, len(elems))
	for _, elem := range elems {
		if _, ok := seen[string(elem.Key)]; ok {
			continue
		}
		seen[string(elem.Key)] = struct{}{}
		exists, probeErr := probe(ctx, elem.Key, commitTS)
		if probeErr != nil {
			return false, probeErr
		}
		if exists {
			return true, nil
		}
	}
	return false, nil
}

func (r *RedisServer) ensureRedisReuseRouteStable(observed uint64) error {
	version, tracked := kv.DecodeObservedRouteVersion(observed)
	if !tracked {
		return nil
	}
	if err := r.ensureRedisReadFenceRouteStable(redisReadFenceRouteVersion{tracked: true, version: version}); err != nil {
		return errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	return nil
}
