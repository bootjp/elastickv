package adapter

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// confirmRedisReuse distinguishes a missing candidate version from a version
// that cannot prove the retry's outcome. During a leader handoff a different
// transaction can use the same timestamp, even for the same list item key.
func (r *RedisServer) confirmRedisReuse(ctx context.Context, elems []*kv.Elem[kv.OP], commitTS uint64, conflict error) (bool, error) {
	if kv.IsCertifiedOnePhaseConflict(conflict) {
		return false, nil
	}
	probe := r.store.CommittedVersionAt
	if st, ok := r.store.(interface {
		CommittedVersionAtAuthoritative(context.Context, []byte, uint64) (bool, error)
	}); ok {
		probe = st.CommittedVersionAtAuthoritative
	}
	key := firstWriteKey(elems)
	if len(key) == 0 {
		return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	landed, err := probe(ctx, key, commitTS)
	if err != nil {
		return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	if !landed {
		return false, nil
	}

	// Raft applies only the final mutation per key. Check the entire effect
	// before returning cached replies, including keys after the probe key.
	seen := make(map[string]struct{}, len(elems))
	for i := len(elems) - 1; i >= 0; i-- {
		elem := elems[i]
		id := string(elem.Key)
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		if !r.redisReuseMutationMatches(ctx, probe, elem, commitTS) {
			return false, errors.WithStack(kv.ErrTransactionOutcomeUnknown)
		}
	}
	return true, nil
}

func (r *RedisServer) redisReuseMutationMatches(ctx context.Context, probe func(context.Context, []byte, uint64) (bool, error), elem *kv.Elem[kv.OP], commitTS uint64) bool {
	landed, err := probe(ctx, elem.Key, commitTS)
	if err != nil || !landed {
		return false
	}
	value, err := historicalGetAt(ctx, r.store, elem.Key, commitTS)
	switch elem.Op {
	case kv.Put:
		return err == nil && bytes.Equal(value, elem.Value)
	case kv.Del:
		return errors.Is(err, store.ErrKeyNotFound)
	case kv.DelPrefix:
		return false
	}
	return false
}
