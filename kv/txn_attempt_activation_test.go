package kv

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestTxnAttemptQuorumAndChange(t *testing.T) {
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := leader.group
	key := []byte("attempt-check")
	id := []byte("123456789abcdefg")
	req := onePhaseTxnRequestWithPrevCommit(10, 20, 0, key, []*Elem[OP]{{Op: Put, Key: key, Value: key}}, nil, 0, nil, id)
	data, err := marshalRaftCommand([]*pb.Request{req})
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, data)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	generationFrame, err := marshalGenerationOnePhase(req)
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, generationFrame)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	legacyFrame, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{req}})
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, legacyFrame)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	legacy := onePhaseTxnRequestWithPrevCommit(10, 20, 0, key, []*Elem[OP]{{Op: Put, Key: key, Value: key}}, nil, ObservedRouteVersionZero, nil)
	legacyData, err := marshalRaftCommand([]*pb.Request{legacy})
	require.NoError(t, err)
	_, err = g.Engine.Propose(ctx, legacyData)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	offline := func(context.Context, string) error { return context.DeadlineExceeded }
	require.ErrorIs(t, g.activateAttempts(ctx, offline), context.DeadlineExceeded)
	require.ErrorIs(t, g.CheckTxnAttempt(ctx), ErrTxnAttemptInactive)
	var peers []string
	require.NoError(t, g.activateAttempts(ctx, func(_ context.Context, a string) error { peers = append(peers, a); return nil }))
	require.Len(t, peers, 3)
	for _, node := range nodes {
		require.Eventually(t, func() bool { return node.group.CheckTxnAttempt(ctx) == nil }, 5*time.Second, 10*time.Millisecond)
	}
	_, err = g.Engine.Propose(ctx, generationFrame)
	require.ErrorIs(t, err, ErrRouteCutoverPending)
	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	transfer, supported := g.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, supported)
	require.NoError(t, transfer.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	g = waitRedisFenceGCLeader(t, nodes, target.peer.ID).group
	require.NoError(t, leader.group.Engine.Close())
	require.NoError(t, g.activateAttempts(ctx, offline))
	result, err := g.Engine.Propose(ctx, data)
	require.NoError(t, err)
	require.Nil(t, result.Response)
	ok, err := TxnAttemptCommitted(ctx, g.Store, id, 20, key)
	require.NoError(t, err)
	require.True(t, ok)
	admin, supported := g.Engine.(interface {
		AddLearner(context.Context, string, string, uint64) (uint64, error)
	})
	require.True(t, supported)
	_, err = admin.AddLearner(ctx, "waiting", "127.0.0.1:1", g.Engine.Status().ConfigurationIndex)
	require.NoError(t, err)
	require.ErrorIs(t, g.CheckTxnAttempt(ctx), ErrTxnAttemptInactive)
	_, err = g.Engine.Propose(ctx, data)
	require.ErrorIs(t, err, ErrTxnAttemptInactive)
	require.Equal(t, raftengine.StateLeader, g.Engine.State())
	retry := onePhaseTxnRequestWithPrevCommit(10, 30, 20, key, []*Elem[OP]{{Op: Put, Key: key, Value: key}}, nil, 0, nil, id)
	_, _, err = applyRequests(ctx, g.Engine, []*pb.Request{retry}, nil)
	require.Error(t, err)
	other := []byte("during-enrollment")
	initial := onePhaseTxnRequestWithPrevCommit(30, 40, 0, other, []*Elem[OP]{{Op: Put, Key: other, Value: key}}, nil, 0, nil, id)
	_, results, err := applyRequests(ctx, g.Engine, []*pb.Request{initial}, nil)
	require.NoError(t, err)
	require.NoError(t, results[0])
	value, err := g.Store.GetAt(ctx, other, 40)
	require.NoError(t, err)
	require.Equal(t, key, value)
	ok, err = TxnAttemptCommitted(ctx, g.Store, id, 40, other)
	require.NoError(t, err)
	require.False(t, ok)
}
