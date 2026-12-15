package etcd

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const mvccForwardingTestToken = "forwarding-test"

func TestMVCCLeaderForwardingAfterListenerMove(t *testing.T) {
	t.Run("shared", func(t *testing.T) { checkMVCCLeaderForwardingAfterListenerMove(t, true) })
	t.Run("separate", func(t *testing.T) { checkMVCCLeaderForwardingAfterListenerMove(t, false) })
}

func checkMVCCLeaderForwardingAfterListenerMove(t *testing.T, shared bool) {
	t.Helper()
	old, _, retire := serveMVCCForwardingRoute(t, 35, true)
	moved, replies, _ := serveMVCCForwardingRoute(t, 45, shared)
	f := newMVCCRouteDurabilityFixture(t, t.TempDir(), false, "proofless-snapshot")
	f.cfg.SharedGRPCListener = shared
	f.cfg.Peers[2].Address, f.moved = old, old
	e, st := f.open(t, true, false)
	f.installSnapshot(t, e, 4, false)
	f.sendFrame(t, e, raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(4), Commit: proto.Uint64(snapshotCrashIndex)}, nil)
	require.Eventually(t, func() bool { return e.Leader().Address == old }, mvccLearnerTestWait, 10*time.Millisecond)
	group := &kv.ShardGroup{Engine: e, Store: st}
	group.SetLeaderReadToken(mvccForwardingTestToken)
	proxy := kv.NewLeaderProxyForShardGroup(group)
	coordinator := kv.NewShardedCoordinator(nil, map[uint64]*kv.ShardGroup{0: group}, 0, kv.NewHLC(), st)
	t.Cleanup(func() { require.NoError(t, coordinator.Close()) })
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	require.Equal(t, uint64(35), commitThroughMVCCForwardingRoute(t, proxy))

	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(5), Commit: proto.Uint64(snapshotCrashIndex)}
	frame := mvccPeerWireContext{SenderID: "n3", SenderAddress: moved,
		Participation: mvccPeerParticipation{From: f.sender.Participation, To: f.request.Participation}}
	wire, err := f.keys.auth[3].signFrame(msg, frame)
	require.NoError(t, err)
	// A tampered advertisement cannot change the forwarding target.
	bad := proto.CloneOf(&wire)
	bad.Term = proto.Uint64(msg.GetTerm() + 1)
	require.ErrorIs(t, e.handleTransportMessage(t.Context(), *bad), errMVCCPeerParticipation)
	require.Equal(t, old, e.Leader().Address)

	require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	select {
	case <-replies:
	case <-time.After(mvccLearnerTestWait):
		t.Fatal("replacement Raft listener received no heartbeat response")
	}
	require.Eventually(t, func() bool { return e.Status().Term == msg.GetTerm() }, mvccLearnerTestWait, 10*time.Millisecond)
	want := uint64(35)
	if shared {
		retire()
		want = 45
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	index, leaseErr := coordinator.LeaseRead(ctx)
	if assert.NoError(t, leaseErr) {
		assert.Equal(t, want, index)
	}
	require.Equal(t, want, commitThroughMVCCForwardingRoute(t, proxy))
}

func commitThroughMVCCForwardingRoute(t *testing.T, proxy *kv.LeaderProxy) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	resp, err := proxy.Commit(ctx, []*pb.Request{{Ts: 10, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
	}}})
	require.NoError(t, err)
	return resp.CommitIndex
}

type mvccForwardingRouteServer struct {
	pb.UnimplementedInternalServer
	index uint64
}

func (s mvccForwardingRouteServer) Forward(context.Context, *pb.ForwardRequest) (*pb.ForwardResponse, error) {
	return &pb.ForwardResponse{Success: true, CommitIndex: s.index}, nil
}

func (s mvccForwardingRouteServer) ForwardLeaseRead(ctx context.Context, _ *pb.ForwardLeaseReadRequest) (*pb.ForwardLeaseReadResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(tokens) != 1 || tokens[0] != "Bearer "+mvccForwardingTestToken {
		return nil, status.Error(codes.Unauthenticated, "missing lease-read token")
	}
	return &pb.ForwardLeaseReadResponse{AppliedIndex: s.index}, nil
}

func serveMVCCForwardingRoute(t *testing.T, index uint64, serveKV bool) (string, <-chan struct{}, func()) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	transport := NewGRPCTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	replies := make(chan struct{}, 1)
	transport.SetHandler(func(_ context.Context, msg raftpb.Message) error {
		if msg.GetType() == raftpb.MsgHeartbeatResp {
			select {
			case replies <- struct{}{}:
			default:
			}
		}
		return nil
	})
	server := grpc.NewServer()
	transport.Register(server)
	if serveKV {
		pb.RegisterInternalServer(server, mvccForwardingRouteServer{index: index})
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String(), replies, server.Stop
}
