package adapter

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestForwardAdminMVCCLearnerCompletionVerifiesSignatureBeforePropose(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	proof := raftengine.LearnerSnapshotCompletion{Request: raftengine.LearnerSnapshotRequest{
		Group: 7, Peer: 2, AddedIndex: 12, Minimum: 12, Participation: [32]byte{9},
	}, Index: 13, Term: 4, FSMGeneration: [16]byte{1}}
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, 7),
		kv.WithMVCCLearnerCompletionAuthorizer(func(_ context.Context, proof raftengine.LearnerSnapshotCompletion) error {
			message, err := kv.MVCCLearnerCompletionSigningBytes(proof)
			if err != nil || !ed25519.Verify(public, message, proof.Signature) {
				return kv.ErrMVCCLearnerCompletion
			}
			return nil
		}))
	proposals := 0
	engine := &raftenginetest.StubEngine{StaticLeaderView: raftenginetest.StaticLeaderView{StateValue: raftengine.StateLeader},
		ProposeFunc: func(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
			proposals++
			got, matched, err := kv.DecodeMVCCLearnerCompletion(data)
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, proof.Request, got.Request)
			return &raftengine.ProposalResult{CommitIndex: 14, Response: got.Request}, nil
		}}
	internal := NewInternalWithEngine(nil, engine, nil, nil, WithInternalAdminProposer(engine), WithInternalMVCCLearnerCompletion(fsm))
	payload, err := kv.MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	_, err = internal.ForwardAdminProposal(t.Context(), &pb.ForwardAdminProposalRequest{Payload: payload})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Zero(t, proposals)
	statement, err := kv.MVCCLearnerCompletionSigningBytes(proof)
	require.NoError(t, err)
	proof.Signature = ed25519.Sign(private, statement)
	payload, err = kv.MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	response, err := internal.ForwardAdminProposal(t.Context(), &pb.ForwardAdminProposalRequest{Payload: payload})
	require.NoError(t, err)
	require.Equal(t, 1, proposals)
	require.Equal(t, uint64(14), response.GetCommitIndex())
}
