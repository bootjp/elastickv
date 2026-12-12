package adapter

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/internal/testutil"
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
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, 7),
		kv.WithMVCCActivationAuthorizer(func(context.Context, kv.MVCCActivationCommand) error { return nil }),
		kv.WithMVCCLearnerCompletionAuthorizer(func(_ context.Context, proof raftengine.LearnerSnapshotCompletion) error {
			message, err := kv.MVCCLearnerCompletionSigningBytes(proof)
			if err != nil || !ed25519.Verify(public, message, proof.Signature) {
				return kv.ErrMVCCLearnerCompletion
			}
			return nil
		}))
	activation := store.MVCCActivation{Group: 7, Index: 10, Term: 2, ConfigurationIndex: 1,
		Lineage: [16]byte{3}, EntryDigest: [32]byte{4}}
	marker := testutil.RequireType[store.MVCCActivationStore](t, st)
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 10, func(ctx context.Context) error {
		return marker.StageMVCCActivation(ctx, activation)
	}))
	aware := testutil.RequireType[raftengine.LearnerSnapshotConfigurationAware](t, fsm)
	require.NoError(t, aware.RecordAppliedConfigurationWithLearners(12, []uint64{1, 2}, []uint64{2}))
	pending, err := aware.PendingLearnerSnapshots(t.Context())
	require.NoError(t, err)
	require.Len(t, pending, 1)
	indexWriter := testutil.RequireType[raftengine.AppliedIndexWriter](t, st)
	require.NoError(t, indexWriter.SetDurableAppliedIndex(13))
	proof := raftengine.LearnerSnapshotCompletion{Request: pending[0], Index: 13, Term: 4, FSMGeneration: [16]byte{1}}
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
	apply := testutil.RequireType[interface {
		SetApplyIndex(uint64)
		Apply([]byte) any
	}](t, fsm)
	apply.SetApplyIndex(14)
	require.Equal(t, proof.Request, apply.Apply(payload))
	require.NoError(t, indexWriter.SetDurableAppliedIndex(18))
	response, err = internal.ForwardAdminProposal(t.Context(), &pb.ForwardAdminProposalRequest{Payload: payload})
	require.NoError(t, err)
	require.Equal(t, uint64(14), response.GetCommitIndex(), "retry returns the original completion entry")
	require.Equal(t, 1, proposals)

	proof.FSMGeneration[0]++
	statement, err = kv.MVCCLearnerCompletionSigningBytes(proof)
	require.NoError(t, err)
	proof.Signature = ed25519.Sign(private, statement)
	payload, err = kv.MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	_, err = internal.ForwardAdminProposal(t.Context(), &pb.ForwardAdminProposalRequest{Payload: payload})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Equal(t, 1, proposals, "conflicting verified install must not consume another Raft entry")
}
