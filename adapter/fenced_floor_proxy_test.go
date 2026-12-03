package adapter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fencedFloorReadEngine struct {
	localCompactionReadEngine
	err   error
	reads atomic.Int32
}

func (e *fencedFloorReadEngine) LinearizableRead(context.Context) (uint64, error) {
	e.reads.Add(1)
	return 0, e.err
}

func fencedFloorShardStore(st store.MVCCStore, engine *fencedFloorReadEngine) *kv.ShardStore {
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, 1)
	return kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{1: {Store: st, Engine: engine}})
}

type fencedFloorTargetCoordinator struct {
	*verifyHookCoordinator
	mutations atomic.Int32
}

func (c *fencedFloorTargetCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	if !isDynamoSnapshotSealRequest(req) {
		c.mutations.Add(1)
	}
	return c.localAdapterCoordinator.Dispatch(ctx, req)
}

func dialFencedFloorProxy(t *testing.T, targetStore store.MVCCStore, coord kv.Coordinator) *redisWireClient {
	t.Helper()
	target := startRedisWireServer(t, targetStore, coord, newRedisWireTestGate(t), WithOnePhaseTxnDedup(true))
	st := newRedisWireStore(t)
	follower := newLocalAdapterCoordinator(st)
	follower.leaderSet, follower.leader, follower.raftLeader = true, false, "target"
	proxy := startRedisWireServer(t, st, follower, newRedisWireTestGate(t), func(s *RedisServer) {
		s.leaderRedis = map[string]string{"target": target.listen.Addr().String()}
	})
	return dialRedisWire(t, proxy)
}

func TestFencedFloorRedisProxyTransfer(t *testing.T) {
	base := newRedisWireStore(t)
	engine := &fencedFloorReadEngine{err: raftengine.ErrLeadershipTransferInProgress}
	shards := fencedFloorShardStore(base, engine)
	coord := &fencedFloorTargetCoordinator{verifyHookCoordinator: newVerifyHookCoordinator(base)}
	client := dialFencedFloorProxy(t, shards, coord)
	client.send(t, []string{cmdMulti}, []string{cmdRPush, "a", "1"}, []string{cmdRPush, "b", "2"},
		[]string{cmdRPush, "c", "3"}, []string{cmdExec}, []string{cmdPing})
	client.want(t, "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n")
	frame, err := client.r.ReadString('\n')
	require.NoError(t, err)
	coord.mu.Lock()
	leases := coord.leaseCalls
	coord.mu.Unlock()
	require.Positive(t, leases, "the target must pass the initial lease check")
	require.EqualValues(t, 1, engine.reads.Load(), "the target must reach the actual floor fence")
	require.Zero(t, coord.mutations.Load())
	require.Equal(t, "-"+redisNotLeaderReply+"\r\n", frame)
	client.want(t, "+PONG\r\n")
}

func TestFencedFloorRedisProxyMixedExec(t *testing.T) {
	st := newRedisWireStore(t)
	client := dialFencedFloorProxy(t, st, newLocalAdapterCoordinator(st))
	client.send(t, []string{cmdMulti}, []string{cmdSet, "a", "v"}, []string{cmdRPush, "a", "x"},
		[]string{cmdGet, "a"}, []string{cmdExec}, []string{cmdPing})
	client.want(t, "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n-"+wrongTypeMessage+"\r\n$1\r\nv\r\n+PONG\r\n")
}

func TestFencedFloorRawGroupWatermarkInternalDeadline(t *testing.T) {
	engine := &fencedFloorReadEngine{err: fmt.Errorf("synthetic-key: %w", context.DeadlineExceeded)}
	shards := fencedFloorShardStore(newRedisWireStore(t), engine)
	ctx := t.Context()
	reply, err := NewGRPCServer(shards, nil).RawLatestCommitTS(ctx, &pb.RawLatestCommitTSRequest{GroupId: 1})
	require.NoError(t, ctx.Err())
	require.EqualValues(t, 1, engine.reads.Load())
	require.Nil(t, reply)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NotContains(t, status.Convert(err).Message(), "synthetic-key")
}
