package etcd

import (
	"context"
	"net"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestGRPCHeartbeatIngressFeedback(t *testing.T) {
	receiver := &GRPCTransport{}
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	receiver.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///peer", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewEtcdRaftClient(conn)

	// Reuse the old error text for unrelated failures to rule out string matching.
	reason := func(code codes.Code, domain, reason string) error {
		st, err := status.New(code, errStepQueueFull.Error()).WithDetails(&errdetails.ErrorInfo{Domain: domain, Reason: reason})
		require.NoError(t, err)
		return st.Err()
	}
	wrongDetail, err := status.New(codes.ResourceExhausted, errStepQueueFull.Error()).WithDetails(&errdetails.RetryInfo{})
	require.NoError(t, err)
	typed := reason(codes.ResourceExhausted, raftTransportErrorDomain, heartbeatIngressFullReason)
	for _, tc := range []struct {
		name       string
		kind       raftpb.MessageType
		injected   error // nil exercises a real full ingress channel
		code       codes.Code
		wantReport bool
	}{
		{"heartbeat ingress full", raftpb.MsgHeartbeat, nil, codes.ResourceExhausted, false},
		{"response ingress full", raftpb.MsgHeartbeatResp, nil, codes.Unknown, true},
		{"bare exhausted", raftpb.MsgHeartbeat, status.Error(codes.ResourceExhausted, errStepQueueFull.Error()), codes.ResourceExhausted, true},
		{"unrelated local error with same text", raftpb.MsgHeartbeat, errors.New(errStepQueueFull.Error()), codes.Unknown, true},
		{"old peer", raftpb.MsgHeartbeat, status.Error(codes.Unknown, errStepQueueFull.Error()), codes.Unknown, true},
		{"network", raftpb.MsgHeartbeat, status.Error(codes.Unavailable, "connection lost"), codes.Unavailable, true},
		{"wrong code", raftpb.MsgHeartbeat, reason(codes.Unavailable, raftTransportErrorDomain, heartbeatIngressFullReason), codes.Unavailable, true},
		{"wrong detail", raftpb.MsgHeartbeat, wrongDetail.Err(), codes.ResourceExhausted, true},
		{"wrong domain", raftpb.MsgHeartbeat, reason(codes.ResourceExhausted, "other", heartbeatIngressFullReason), codes.ResourceExhausted, true},
		{"wrong reason", raftpb.MsgHeartbeat, reason(codes.ResourceExhausted, raftTransportErrorDomain, "OTHER"), codes.ResourceExhausted, true},
		{"append", raftpb.MsgApp, typed, codes.ResourceExhausted, true},
		{"read response", raftpb.MsgHeartbeatResp, typed, codes.ResourceExhausted, true},
		{"snapshot", raftpb.MsgSnap, typed, codes.ResourceExhausted, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ingress := &Engine{priorityStepCh: make(chan raftpb.Message, 1)}
			ingress.priorityStepCh <- raftpb.Message{}
			receiver.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
				if tc.injected != nil {
					return tc.injected
				}
				return ingress.enqueueStep(ctx, msg)
			})
			msg := raftpb.Message{Type: tc.kind.Enum(), To: uint64Ptr(2), Term: uint64Ptr(1), Context: []byte("read")}
			raw, err := proto.Marshal(&msg)
			require.NoError(t, err)
			wire := &pb.EtcdRaftMessage{Message: raw}
			if tc.injected == nil {
				ack, err := receiver.Send(t.Context(), wire)
				require.Nil(t, ack)
				require.ErrorIs(t, err, errStepQueueFull)
			}
			sender := &Engine{dispatchReportCh: make(chan dispatchReport, 1)}
			sender.dispatchFn = func(ctx context.Context, _ dispatchRequest) error {
				return receiver.dispatchRegularUnary(ctx, client, wire)
			}
			sender.handleDispatchRequest(t.Context(), dispatchRequest{msg: msg})
			require.Equal(t, map[string]uint64{tc.code.String(): 1}, sender.DispatchErrorCountsByCode())
			if tc.injected == nil {
				require.Equal(t, uint64(2), ingress.StepQueueFullCount())
			}
			if tc.wantReport {
				require.Len(t, sender.dispatchReportCh, 1)
				want := dispatchReport{to: 2, msgType: tc.kind}
				if tc.kind == raftpb.MsgSnap {
					want.snapshotTerm = msg.GetTerm()
					want.snapshotRetry = true
				}
				require.Equal(t, want, <-sender.dispatchReportCh)
			} else {
				require.Empty(t, sender.dispatchReportCh)
			}
		})
	}
}
