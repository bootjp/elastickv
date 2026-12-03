package etcd

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Supply an already connected unary client at the transport cache boundary.
// A missing client has no provisioned node to dial in this fixture.
type probeUnaryClient struct {
	pb.EtcdRaftClient
	send func(context.Context, *pb.EtcdRaftMessage, ...grpc.CallOption) (*pb.EtcdRaftAck, error)
}

func (c probeUnaryClient) Send(ctx context.Context, message *pb.EtcdRaftMessage, opts ...grpc.CallOption) (*pb.EtcdRaftAck, error) {
	return c.send(ctx, message, opts...)
}

func bindProbeClient(e *Engine, id uint64, client probeUnaryClient) {
	peer := e.peers[id]
	e.transport.peerSession = &peerSessionTransport{}
	e.transport.peers[id] = peer
	e.transport.clients[peer.Address] = client
}

func TestReadProbeReadyDispatchGuards(t *testing.T) {
	for _, mode := range []string{"protected", "no native admission", "no reconciliation", "pipeline", "follower", "pending configuration", "snapshot transition", "MustSync"} {
		t.Run(mode, func(t *testing.T) {
			e, _ := newReadTurnEngine(t, mode != "follower")
			e.admissionChanged = func() {}
			q := e.peerDispatchers[2].heartbeat
			retireQueuedDispatchRequests(q)
			rd := readProbeReady()
			rd.Messages = []*raftpb.Message{rd.Messages[0], rd.Messages[3]}
			rd.Messages[1].Context[0] = 2
			for _, m := range rd.Messages {
				m.Term = proto.Uint64(e.rawNode.BasicStatus().GetTerm())
			}
			setReadProbeDispatchMode(e, &rd, mode)
			want := rd.Messages
			if mode == "protected" {
				want = want[1:]
			}
			require.NoError(t, e.sendReadyMessages(rd))
			require.Len(t, q, len(want))
			for _, expected := range want {
				sent := <-q
				require.True(t, proto.Equal(expected, &sent.msg))
				require.NoError(t, sent.Close())
			}
		})
	}
}

func setReadProbeDispatchMode(e *Engine, rd *etcdraft.Ready, mode string) {
	switch mode {
	case "no native admission":
		e.nativeAdmission = nil
	case "no reconciliation":
		e.admissionChanged = nil
	case "pipeline":
		e.storagePipeline = &engineStoragePipeline{outboundControl: newStorageWorkBudget(pipelineControlBytes, pipelineControlItems)}
	case "pending configuration":
		e.pendingConfChangeIndex.Store(e.applied + 1)
	case "snapshot transition":
		e.snapshotTransition.Store(true)
	case "MustSync":
		rd.MustSync = true
	}
}

func TestReadProbeFailedReconciliationPreventsDispatch(t *testing.T) {
	e, a := newReadTurnEngine(t, true)
	e.admissionChanged = func() {}
	e.admissionDirty = true
	for _, queues := range e.peerDispatchers {
		retireQueuedDispatchRequests(queues.heartbeat)
	}
	first, _ := newTurnRead(t, e, a, raftadmission.Data)
	last, _ := newTurnRead(t, e, a, raftadmission.Data)
	e.readCh <- last
	e.handleReadQueue(first)
	require.True(t, e.rawNode.HasReady())
	reconcileErr := errors.New("test reconciliation failed")
	e.recoveredAdmission = func(RecoveredState) error { return reconcileErr }
	require.ErrorIs(t, e.drainReady(), reconcileErr)
	for _, queues := range e.peerDispatchers {
		require.Empty(t, queues.heartbeat)
	}
	require.Empty(t, first.done)
	require.Empty(t, last.done)
}

// Drive the production send hook on the unmodified RawNode Ready. Derive the
// expected bytes from each destination's final message before dispatch.
func queuedReadProbePair(t *testing.T, e *Engine, a *readTurnAdmission) (readRequest, map[uint64]dispatchRequest) {
	t.Helper()
	e.admissionChanged = func() {}
	for _, queues := range e.peerDispatchers {
		retireQueuedDispatchRequests(queues.heartbeat)
	}
	live, _ := newTurnRead(t, e, a, raftadmission.Data)
	lastHandle, cancelLast := newTurnRead(t, e, a, raftadmission.Data)
	lastResult := make(chan error, 1)
	go func() { lastResult <- e.VerifyLeader(lastHandle.ctx) }()
	var last readRequest
	select {
	case last = <-e.readCh:
	case err := <-lastResult:
		t.Fatalf("last caller returned before issue: %v", err)
	}
	e.readCh <- last
	e.handleReadQueue(live)
	rd := e.rawNode.Ready()
	require.Len(t, rd.Messages, 4)
	original := slices.Clone(rd.Messages)
	values := make([]*raftpb.Message, len(original))
	expected := make(map[uint64]*raftpb.Message)
	for i, m := range original {
		values[i] = proto.CloneOf(m)
		expected[m.GetTo()] = values[i]
	}
	require.Len(t, expected, 2)
	require.NoError(t, e.sendReadyMessages(rd))
	for i, m := range rd.Messages {
		require.Same(t, original[i], m)
		require.True(t, proto.Equal(values[i], m))
	}
	got := make(map[uint64]dispatchRequest)
	for id, m := range expected {
		q := e.peerDispatchers[id].heartbeat
		require.Len(t, q, 1)
		out := <-q
		t.Cleanup(func() { require.NoError(t, out.Close()) })
		require.True(t, proto.Equal(m, &out.msg))
		got[id] = out
	}
	e.rawNode.Advance(rd)
	require.False(t, e.rawNode.HasReady())
	require.Len(t, e.pendingReads, 2)
	for _, req := range []readRequest{live, last} {
		got, ok := e.pendingRead(req.id)
		require.True(t, ok)
		require.Equal(t, req, got)
		require.Empty(t, req.done)
	}
	cancelLast.CancelAndJoin()
	require.ErrorIs(t, <-lastResult, context.Canceled)
	_, pending := e.pendingRead(last.id)
	require.False(t, pending)
	require.NoError(t, live.ctx.Err())
	return live, got
}

// Elect node 2 with voter 3; the fixture's authenticated transport connects
// node 2 to the remaining voter, node 1.
func probeSessionLeader(t *testing.T) (*Engine, *readTurnAdmission) {
	t.Helper()
	e := identityElectionEngine(t, 2)
	require.NoError(t, e.rawNode.Campaign())
	for _, kind := range []raftpb.MessageType{raftpb.MsgPreVoteResp, raftpb.MsgVoteResp} {
		require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: kind.Enum(), From: proto.Uint64(3), Term: proto.Uint64(2)}))
		require.NoError(t, e.drainReady())
	}
	index, err := e.storage.LastIndex()
	require.NoError(t, err)
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(3), Term: proto.Uint64(2), Index: &index}))
	require.NoError(t, e.drainReady())
	// Use an independent local arbiter for this leader's two callers.
	arbiter, err := raftadmission.New(raftadmission.Config{Cluster: raftbootstrap.UUID{1}, DefaultGroup: 1, Groups: []uint64{1},
		ValidatePayload: func(raftadmission.Kind, uint64, []byte) error { return nil }})
	require.NoError(t, err)
	t.Cleanup(arbiter.Close)
	a := &readTurnAdmission{Arbiter: arbiter}
	e.groupID, e.nativeConfigurationIndex, e.nativeAdmission = 1, e.currentConfigIndex(), a
	e.readCh = make(chan readRequest, 2)
	require.NoError(t, e.withNative(t.Context(), nil, func() error { return nil }))
	publishRecoveryReadProjection(t, &transportTestNode{engine: e}, &recoveryReadTestAdmission{Arbiter: arbiter}, 1, true)
	return e, a
}

// This exchange runs Raft locally. The generation check is the real arbiter;
// the receipt callback here models a live receipt, without a transport session.
func TestReadProbeCanceledLastAndStaleGeneration(t *testing.T) {
	e, a := probeSessionLeader(t)
	publishRecoveryReadProjection(t, &transportTestNode{engine: e}, &recoveryReadTestAdmission{Arbiter: a.Arbiter}, 2, true)
	live, queued := queuedReadProbePair(t, e, a)
	probe := queued[1]
	follower := mustRawNode(t, e.storage, 1)
	bindProbeClient(e, 1, probeUnaryClient{send: func(ctx context.Context, wire *pb.EtcdRaftMessage, _ ...grpc.CallOption) (*pb.EtcdRaftAck, error) {
		require.NoError(t, ctx.Err())
		var received raftpb.Message
		require.NoError(t, proto.Unmarshal(wire.Message, &received))
		require.True(t, proto.Equal(&probe.msg, &received))
		return &pb.EtcdRaftAck{}, follower.Step(&received)
	}})
	e.handleDispatchRequest(t.Context(), probe)
	rd := follower.Ready()
	var reply *raftpb.Message
	for _, m := range rd.Messages {
		if m.GetType() == raftpb.MsgHeartbeatResp {
			require.Nil(t, reply)
			reply = proto.CloneOf(m)
		}
	}
	require.NotNil(t, reply)
	require.Equal(t, probe.msg.GetContext(), reply.GetContext())
	follower.Advance(rd)

	for _, generation := range []uint64{1, 2} {
		entered := false
		ok := e.handleStepWithAdmission(*reply, &raftengine.NativeRequest{
			Operation: raftengine.NativePeerStep, SessionGeneration: generation,
		}, func(step func() error) error { entered = true; return step() })
		require.Equal(t, generation == 2, ok)
		require.Equal(t, ok, entered)
		if !ok {
			require.False(t, e.rawNode.HasReady())
			require.Empty(t, live.done)
		}
	}
	require.NoError(t, e.drainReady())
	require.Len(t, live.done, 1)
	require.Equal(t, readResult{index: e.applied}, <-live.done)
	require.NoError(t, e.validateNativeResult(live.ctx))
}

// The fixture session is bound to 2 -> 1. Its client passes OnFinish through
// to gRPC, so a locally denied payload can be distinguished from a server denial.
func TestReadProbePeerSession(t *testing.T) {
	receiver, owner, client := protectedQueueFixture(t)
	e, a := probeSessionLeader(t)
	live, probes := queuedReadProbePair(t, e, a)
	var finished atomic.Int32
	var sendErr error
	observed := probeUnaryClient{send: func(ctx context.Context, wire *pb.EtcdRaftMessage, opts ...grpc.CallOption) (*pb.EtcdRaftAck, error) {
		opts = append(opts, grpc.OnFinish(func(error) { finished.Add(1) }))
		ack, err := client.Send(ctx, wire, opts...)
		sendErr = err
		return ack, err
	}}
	bindProbeClient(e, 3, observed)
	bindProbeClient(e, 1, observed)
	e.handleDispatchRequest(t.Context(), probes[3])
	require.Equal(t, codes.PermissionDenied, status.Code(sendErr))
	require.Zero(t, finished.Load())
	require.Empty(t, receiver.protectedPriorityStepCh)
	e.handleDispatchRequest(t.Context(), probes[1])
	require.NoError(t, sendErr)
	require.Equal(t, int32(1), finished.Load())
	require.Len(t, receiver.protectedPriorityStepCh, 1)
	in := <-receiver.protectedPriorityStepCh
	expected := probes[1]
	require.True(t, proto.Equal(&expected.msg, &in.message))
	require.NoError(t, in.receipt.Check(t.Context()))
	group, found := owner.GroupProjection(1)
	require.True(t, found)
	require.Equal(t, group.Generation, in.receipt.LocalGeneration())
	group.Generation++
	retire, err := owner.UpdateGroupProjection(group)
	require.NoError(t, err)
	defer retire() // Exercise generation invalidation before physical connection cleanup.
	require.Error(t, in.receipt.Check(t.Context()))
	require.False(t, receiver.handleProtectedStep(in))
	require.Zero(t, receiver.lastLeaderContactFrom)
	require.Empty(t, live.done)
}
