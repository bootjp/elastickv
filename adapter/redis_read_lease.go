package adapter

import (
	"context"

	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

// A logical owner lease complements the physical committed floor. Keep
// the issued snapshot for reads of legacy and wide-column encodings.
func (r *RedisServer) leasedSnapshotReadTS(ctx context.Context, keys ...[]byte) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, redisDispatchTimeout)
	defer cancel()
	if err := r.leaseRedisKeys(ctx, keys); err != nil {
		return 0, err
	}
	return r.snapshotReadTS(ctx)
}

// Callers supply the deadline for this read or XREAD poll. Wrap literal
// user keys exactly once, including keys that resemble a physical prefix.
func (r *RedisServer) leaseRedisKeys(ctx context.Context, keys [][]byte) error {
	if len(keys) == 1 {
		return errors.WithStack(kv.LeaseReadFenceForKeys(ctx, r.coordinator, [][]byte{redisUserRouteKey(keys[0])}))
	}
	routes := make([][]byte, len(keys))
	for i, key := range keys {
		routes[i] = redisUserRouteKey(key)
	}
	return errors.WithStack(kv.LeaseReadFenceForKeys(ctx, r.coordinator, routes))
}

func (r *RedisServer) leaseRedisKeyspace(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, redisDispatchTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := kv.LeaseReadAllGroupsThrough(r.coordinator, ctx); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(ctx.Err())
}

// SCARD and ZCARD have already checked their owner's lease before
// probing metadata. Only the other read-only commands start here.
func (r *RedisServer) leaseLuaCompatRead(ctx context.Context, command string, args [][]byte) error {
	if command == cmdSCard || command == cmdZCard || !hasRedisCommandFlag(redisCommandTable[command].Flags, redisCmdFlagReadonly) {
		return nil
	}
	if len(args) == 0 {
		return kv.ErrInvalidRequest
	}
	return r.leaseRedisKeys(ctx, args[:1])
}
