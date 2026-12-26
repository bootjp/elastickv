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
	route, err := r.leaseRedisOwners(ctx, keys)
	if err != nil {
		return 0, err
	}
	return r.snapshotAfterRedisLease(ctx, route)
}

// Grouping and the subsequent lease calls can resolve the same key on
// different routes. A split invalidates a representative even when its
// lease succeeds. Check the version again after the snapshot fence.
func (r *RedisServer) leaseRedisOwners(ctx context.Context, keys [][]byte) (redisReadFenceRouteVersion, error) {
	route := r.redisReadFenceRouteVersion()
	if err := r.leaseRedisKeys(ctx, keys); err != nil {
		return route, err
	}
	return route, r.ensureRedisReadFenceRouteStable(route)
}

func (r *RedisServer) snapshotAfterRedisLease(ctx context.Context, route redisReadFenceRouteVersion) (uint64, error) {
	ts, err := r.snapshotReadTS(ctx)
	if err != nil {
		return 0, err
	}
	if err := r.ensureRedisReadFenceRouteStable(route); err != nil {
		return 0, err
	}
	return ts, nil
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

// A mutation has its own validation and must never be rejected as a stale
// read after committing. The zero route is deliberately untracked.
func (r *RedisServer) leaseLuaCompatRead(ctx context.Context, command string, args [][]byte) (redisReadFenceRouteVersion, error) {
	if !hasRedisCommandFlag(redisCommandTable[command].Flags, redisCmdFlagReadonly) {
		return redisReadFenceRouteVersion{}, nil
	}
	if len(args) == 0 {
		return redisReadFenceRouteVersion{}, kv.ErrInvalidRequest
	}
	return r.leaseRedisOwners(ctx, args[:1])
}
