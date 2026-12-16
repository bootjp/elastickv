package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

type v4Follower struct {
	raftengine.Engine
	applied uint64
}

func (*v4Follower) State() raftengine.State { return raftengine.StateFollower }
func (f *v4Follower) AppliedIndex() uint64  { return f.applied }
func TestMigrationV4FollowerRead(t *testing.T) {
	f := &v4Follower{applied: 6}
	reply := leaseReadResult{forwarded: true, appliedIndex: 7}
	g := &ShardGroup{Engine: f, leaderRead: func(context.Context) (leaseReadResult, error) { return reply, nil }}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := g.MigrationAppliedBarrier(ctx)
	require.ErrorIs(t, err, context.Canceled)
	f.applied = 7
	got, err := g.MigrationAppliedBarrier(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(7), got)
	reply.forwarded = false
	_, err = g.MigrationAppliedBarrier(t.Context())
	require.ErrorIs(t, err, ErrLeaderNotFound)
}
