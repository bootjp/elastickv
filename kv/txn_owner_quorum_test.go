package kv

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
)

func requireOwnerTestDir(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	require.NoError(t, raftbootstrap.NewStore(dir).RequireFeatures(nil, raftbootstrap.RequiredFeatures{TxnOwners: true}))
}

func TestTxnOwnerQuorumAndTransfer(t *testing.T) {
	const gid = 1
	nodes := newFenceTestCluster(t, gid, func(dir string) { requireOwnerTestDir(t, dir) })
	leader := waitRedisFenceGCLeader(t, nodes, "")
	g := leader.group
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.True(t, g.RequiresTxnOwners())
	require.False(t, g.RequiresDynamoItemReceipts())
	n, _, ok := g.attemptCut()
	require.True(t, ok)
	frames := ownerRecoveryFrames(t, n)
	legacy, err := marshalRaftCommand([]*pb.Request{ownerPrepareRequests()[1]})
	require.NoError(t, err)
	for _, data := range [][]byte{legacy, frames[2]} {
		_, err = g.Engine.Propose(ctx, data)
		require.ErrorIs(t, err, ErrTxnOwnerInactive)
	}
	ready := func(context.Context, string) error { return nil }
	missing := func(context.Context, string, uint64, uint64) error { return context.DeadlineExceeded }
	require.NoError(t, g.activateAttempts(ctx, ready))
	require.ErrorIs(t, ownerFormat.activate(ctx, g, missing), context.DeadlineExceeded)
	_, err = g.Engine.Propose(raftengine.WithProposalConfigurationFence(ctx, n.Index), frames[1])
	require.ErrorIs(t, err, ErrTxnOwnerInactive)
	seen := map[string]uint64{}
	require.NoError(t, g.activateGroupFormats(ctx, func(_ context.Context, address string, group, id uint64) error {
		require.Equal(t, uint64(1), group)
		seen[address] = id
		return nil
	}))
	for _, node := range nodes {
		require.Equal(t, raftengine.DeriveNodeID(node.peer.ID), seen[node.peer.Address])
	}
	result, err := g.Engine.Propose(ctx, frames[2])
	require.NoError(t, err)
	require.Nil(t, result.Response)
	lock, err := g.Store.GetAt(ctx, txnLockKey([]byte("z")), ^uint64(0))
	require.NoError(t, err)
	for _, node := range nodes {
		require.Eventually(t, func() bool {
			b, e := node.group.Store.GetAt(ctx, txnLockKey([]byte("z")), ^uint64(0))
			return e == nil && string(b) == string(lock)
		}, 5*time.Second, 10*time.Millisecond)
	}
	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	transfer, ok := g.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, ok)
	require.NoError(t, transfer.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	g = waitRedisFenceGCLeader(t, nodes, target.peer.ID).group
	require.NoError(t, g.activateGroupFormats(ctx, missing))
	checkOwnerLearnerChange(t, ctx, g, n, frames)
}

func checkOwnerLearnerChange(t *testing.T, ctx context.Context, g *ShardGroup, n raftengine.NativeConfiguration, frames [][]byte) {
	t.Helper()
	admin, ok := g.Engine.(interface {
		AddLearner(context.Context, string, string, uint64) (uint64, error)
	})
	require.True(t, ok)
	_, err := admin.AddLearner(ctx, "waiting", "127.0.0.1:1", n.Index)
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, frames[2])
	require.ErrorIs(t, err, ErrTxnOwnerInactive)
	result, err := g.Engine.Propose(ctx, frames[3])
	require.NoError(t, err)
	require.Nil(t, result.Response)
	value, err := g.Store.GetAt(ctx, []byte("z"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("original"), value)
	require.NoError(t, g.activateAttempts(ctx, func(context.Context, string) error { return nil }))
	require.ErrorIs(t, g.activateGroupFormats(ctx, func(_ context.Context, _ string, _, id uint64) error {
		if id == raftengine.DeriveNodeID("waiting") {
			return context.DeadlineExceeded
		}
		return nil
	}), context.DeadlineExceeded)
}
