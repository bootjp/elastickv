package etcd

import (
	"context"
	"net"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func newDispatchRecoveryCluster(t *testing.T) (leader, slow, healthy *Engine) {
	t.Helper()
	leader, slow, healthy = identityElectionEngine(t, 1), identityElectionEngine(t, 2), identityElectionEngine(t, 3)
	for _, node := range []*Engine{leader, slow, healthy} {
		node.raftCutoverIndex = orInertCutover(nil)
	}
	leader.dispatchReportCh = make(chan dispatchReport, 8)
	require.NoError(t, leader.rawNode.Campaign())
	drainDispatchLink(t, leader, slow)
	drainDispatchLink(t, leader, healthy)
	drainDispatchLink(t, leader, slow)
	return leader, slow, healthy
}

func TestDispatchUnreportedAppendLossRecoversDuringHeartbeatOverload(t *testing.T) {
	leader, slow, healthy := newDispatchRecoveryCluster(t)
	index := commitWithDispatchGates(t, leader, healthy)
	q := leader.peerDispatchers[slow.nodeID]
	discardDispatchAppends(t, q.normal, index)
	require.Empty(t, leader.dispatchReportCh)
	require.Equal(t, tracker.StateReplicate, leader.rawNode.Status().Progress[slow.nodeID].State)

	q.heartbeat = make(chan dispatchRequest, 1)
	for range 2 {
		for range defaultHeartbeatTick {
			leader.rawNode.Tick()
		}
		require.NoError(t, leader.drainReady())
	}
	require.Positive(t, leader.DispatchDropCount())
	require.Empty(t, leader.dispatchReportCh)
	require.Len(t, q.heartbeat, 1)
	// The original Append has no failure report. A new write still commits
	// through the other voter while the slow heartbeat lane remains full.
	require.Equal(t, index+1, commitWithDispatchGates(t, leader, healthy))
	require.Less(t, slow.applied, index)
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index+1, slow.applied)
	progress := leader.rawNode.Status().Progress[slow.nodeID]
	require.Equal(t, tracker.StateReplicate, progress.State)
	require.Equal(t, slow.applied, progress.Match)
}

func TestDispatchUnreportedAppendLossRecoversWithoutNewProposal(t *testing.T) {
	leader, slow, healthy := newDispatchRecoveryCluster(t)
	index := commitWithDispatchGates(t, leader, healthy)
	q := leader.peerDispatchers[slow.nodeID]
	discardDispatchAppends(t, q.normal, index)
	require.Empty(t, leader.dispatchReportCh)
	require.Equal(t, tracker.StateReplicate, leader.rawNode.Status().Progress[slow.nodeID].State)
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index, slow.applied)
	progress := leader.rawNode.Status().Progress[slow.nodeID]
	require.Equal(t, tracker.StateReplicate, progress.State)
	require.Equal(t, index, progress.Match)
}

func TestDispatchDelayedRemoteHeartbeatOverloadKeepsRecoveredProgress(t *testing.T) {
	leader, slow, healthy := newDispatchRecoveryCluster(t)
	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(leader.nodeID), To: uint64Ptr(slow.nodeID)}
	held := remoteHeartbeatOverload(t, heartbeat)
	index := commitWithDispatchGates(t, leader, healthy)
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index, slow.applied)
	require.Equal(t, index+1, commitWithDispatchGates(t, leader, healthy))
	before := leader.rawNode.Status().Progress[slow.nodeID]
	require.Equal(t, tracker.StateReplicate, before.State)
	require.Equal(t, index, before.Match)
	require.Equal(t, 1, before.Inflights.Count())
	q := leader.peerDispatchers[slow.nodeID]
	queuedBefore := queuedDispatchMessages(q.normal)
	var indexes []uint64
	for _, message := range queuedBefore {
		for _, entry := range message.Entries {
			indexes = append(indexes, entry.GetIndex())
		}
	}
	require.Equal(t, []uint64{index + 1}, indexes)
	leader.dispatchFn = func(context.Context, dispatchRequest) error { return held }
	leader.handleDispatchRequest(t.Context(), dispatchRequest{msg: heartbeat})
	require.Equal(t, map[string]uint64{codes.ResourceExhausted.String(): 1}, leader.DispatchErrorCountsByCode())
	require.Empty(t, leader.dispatchReportCh)
	require.Equal(t, before, leader.rawNode.Status().Progress[slow.nodeID])
	require.Equal(t, queuedBefore, queuedDispatchMessages(q.normal))
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index+1, slow.applied)
}

func discardDispatchAppends(t *testing.T, queue chan dispatchRequest, index uint64) {
	t.Helper()
	entries := 0
	for len(queue) > 0 {
		request := <-queue
		require.Equal(t, raftpb.MsgApp, request.msg.GetType())
		for _, entry := range request.msg.Entries {
			require.Equal(t, index, entry.GetIndex())
			entries++
		}
		require.NoError(t, request.Close())
	}
	require.Equal(t, 1, entries)
}

// These fixtures have no dispatch workers. Preserve every request and its
// ownership while taking an independent copy of the FIFO's message contents.
func queuedDispatchMessages(queue chan dispatchRequest) []raftpb.Message {
	count := len(queue)
	messages := make([]raftpb.Message, 0, count)
	for range count {
		request := <-queue
		messages = append(messages, cloneDispatchMessage(request.msg))
		queue <- request
	}
	return messages
}

func remoteHeartbeatOverload(t *testing.T, message raftpb.Message) error {
	t.Helper()
	receiver := &GRPCTransport{}
	receiver.SetHandler(func(context.Context, raftpb.Message) error { return errStepQueueFull })
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	receiver.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///peer", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	raw, err := proto.Marshal(&message)
	require.NoError(t, err)
	ack, err := pb.NewEtcdRaftClient(conn).Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
	require.Nil(t, ack)
	require.Error(t, err)
	require.True(t, isHeartbeatIngressFull(err))
	return err
}
