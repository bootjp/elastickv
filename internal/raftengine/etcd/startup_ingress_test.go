package etcd

import (
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type startupSyncFSM struct {
	testStateMachine
	entered chan struct{}
	release chan struct{}
	err     error
}

func (f *startupSyncFSM) SyncRaftStartup() error {
	close(f.entered)
	<-f.release
	return f.err
}

func TestTransportRejectsRaftTrafficUntilStartupSync(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "sync error"
		}
		t.Run(name, func(t *testing.T) {
			transport := NewGRPCTransport(nil)
			t.Cleanup(func() { require.NoError(t, transport.Close()) })
			fsm := &startupSyncFSM{entered: make(chan struct{}), release: make(chan struct{})}
			if fail {
				fsm.err = assertStartupSyncError{}
			}
			t.Cleanup(func() {
				select {
				case <-fsm.release:
				default:
					close(fsm.release)
				}
			})
			done := make(chan error, 1)
			cfg := OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001", DataDir: t.TempDir(),
				Bootstrap: true, Transport: transport, StateMachine: fsm}
			go func() {
				e, err := Open(t.Context(), cfg)
				if err == nil {
					t.Cleanup(func() { require.NoError(t, e.Close()) })
				}
				done <- err
			}()
			select {
			case <-fsm.entered:
			case err := <-done:
				t.Fatalf("Open returned before the FSM sync: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("Open did not reach the FSM sync")
			}
			assertStartupIngressClosed(t, transport)
			close(fsm.release)
			assertStartupIngressAfterSync(t, transport, done, fsm.err, fail)
		})
	}
}

func assertStartupIngressAfterSync(t *testing.T, transport *GRPCTransport, done <-chan error, syncErr error, fail bool) {
	t.Helper()
	select {
	case err := <-done:
		if fail {
			require.ErrorIs(t, err, syncErr)
			assertStartupIngressClosed(t, transport)
			return
		}
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Open did not return after the FSM sync")
	}
	_, err := transport.Send(t.Context(), nil)
	require.NoError(t, err)
}

type assertStartupSyncError struct{}

func (assertStartupSyncError) Error() string { return "injected startup sync failure" }

func assertStartupIngressClosed(t *testing.T, transport *GRPCTransport) {
	t.Helper()
	_, err := transport.Send(t.Context(), nil)
	require.Equal(t, codes.Unavailable, status.Code(err))
	stream := &testSendStreamServer{messages: []*pb.EtcdRaftMessage{{}}}
	require.Equal(t, codes.Unavailable, status.Code(transport.SendStream(stream)))
	require.Zero(t, stream.index)
	snapshot := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{{}}}
	require.Equal(t, codes.Unavailable, status.Code(transport.SendSnapshot(snapshot)))
	require.Zero(t, snapshot.index)
}
