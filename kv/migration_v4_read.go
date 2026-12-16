package kv

import (
	"context"

	"github.com/cockroachdb/errors"
)

// MigrationAppliedBarrier bypasses cached leases. ForwardLeaseRead obtains a
// fresh leader ReadIndex, but its response alone says nothing about local apply.
func (g *ShardGroup) MigrationAppliedBarrier(ctx context.Context) (uint64, error) {
	if g == nil || g.Engine == nil {
		return 0, errors.WithStack(ErrLeaderNotFound)
	}
	if !shouldForwardGroupLeaseRead(g, g.Engine) {
		index, err := g.Engine.LinearizableRead(ctx)
		return index, errors.WithStack(err)
	}
	result, err := g.leaderRead(ctx)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if !result.forwarded || result.appliedIndex == 0 {
		return 0, errors.WithStack(ErrLeaderNotFound)
	}
	if err := waitForLocalAppliedIndex(ctx, g, result.appliedIndex); err != nil {
		return 0, errors.WithStack(err)
	}
	return result.appliedIndex, nil
}
