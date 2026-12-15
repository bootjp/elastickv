package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestProtectedLearnerSnapshotUsesOwnedGrantAtNativeStep(t *testing.T) {
	t.Parallel()
	e, _, client, authorize := openProtectedQueueFixture(t, true)
	send := func(index, term uint64) error {
		ctx := t.Context()
		msg := &raftpb.Message{From: proto.Uint64(2), To: proto.Uint64(1), Type: raftpb.MsgSnap.Enum(),
			Term: proto.Uint64(term), Snapshot: &raftpb.Snapshot{Metadata: testSnapshotMetadata(index, 1, []uint64{1, 2, 3})}}
		header, err := proto.Marshal(msg)
		require.NoError(t, err)
		stream, err := client.SendSnapshot(ctx)
		require.NoError(t, err)
		if err := stream.Send(&pb.EtcdRaftSnapshotChunk{Metadata: header}); err != nil {
			_, _ = stream.CloseAndRecv()
			return err
		}
		if err := stream.Send(&pb.EtcdRaftSnapshotChunk{Chunk: []byte{0, 0, 0, 0}, Final: true}); err != nil {
			_, _ = stream.CloseAndRecv()
			return err
		}
		_, err = stream.CloseAndRecv()
		return err
	}
	require.Error(t, send(10, 1))
	require.Empty(t, protectedTestQueue(e, raftpb.MsgSnap))
	require.NoError(t, authorize())
	require.NoError(t, send(10, 1))
	require.Len(t, protectedTestQueue(e, raftpb.MsgSnap), 1)
	consumeProtectedTestStep(t, e, raftpb.MsgSnap)
	require.EqualValues(t, 10, e.AppliedIndex())
	require.Equal(t, uint64(2), e.lastLeaderContactFrom)
	require.Error(t, send(9, 1))
	require.Empty(t, protectedTestQueue(e, raftpb.MsgSnap))
}

type queueLearnerGrant struct{}

func (queueLearnerGrant) AuthenticateGrant(context.Context, peersession.Binding) error { return nil }
func (queueLearnerGrant) RequestGrant(context.Context, peersession.GrantAttempt) ([]byte, error) {
	return []byte("candidate request"), nil
}
func (queueLearnerGrant) IssueGrant(context.Context, peersession.GrantAttempt, peersession.Nonce, []byte) ([]byte, peersession.GrantClaims, error) {
	return []byte("granted"), queueGrantClaims(), nil
}
func (queueLearnerGrant) AcceptGrant(context.Context, peersession.GrantAttempt, peersession.Nonce, []byte, []byte) (peersession.GrantClaims, error) {
	return queueGrantClaims(), nil
}
func (queueLearnerGrant) RecheckGrant(context.Context, peersession.OwnedGrant) error { return nil }

func queueGrantClaims() peersession.GrantClaims {
	return peersession.GrantClaims{LeaderTerm: 1, Barrier: 10, AddedIndex: 10, AppliedAdd: raftbootstrap.Digest{1}}
}
