package kv

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"pgregory.net/rapid"
)

func TestMVCCLearnerSnapshotRequestSurvivesSnapshotAndReaddition(t *testing.T) {
	ctx := t.Context()
	activation := store.MVCCActivation{Group: 7, Index: 8, Term: 2, ConfigurationIndex: 1,
		Lineage: [16]byte{3}, EntryDigest: [32]byte{4}}
	key, signingKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	makeFSM := func() (*kvFSM, store.MVCCStore) {
		t.Helper()
		st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, activation.Group),
			WithMVCCActivationAuthorizer(func(context.Context, MVCCActivationCommand) error { return nil }),
			WithMVCCLearnerCompletionAuthorizer(func(_ context.Context, proof raftengine.LearnerSnapshotCompletion) error {
				body, err := MVCCLearnerCompletionSigningBytes(proof)
				if err != nil || !ed25519.Verify(key, body, proof.Signature) {
					return ErrMVCCLearnerCompletion
				}
				return nil
			})).(*kvFSM)
		require.True(t, ok)
		return fsm, st
	}
	source, st := makeFSM()
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	marker, ok := st.(store.MVCCActivationStore)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(ctx, activation.Index, func(ctx context.Context) error {
		return marker.StageMVCCActivation(ctx, activation)
	}))
	addIdentity := raftengine.NewAppliedEntryIdentity(10, 3, int32(raftpb.EntryConfChange), []byte("add learner"))
	source.SetApplyEntryIdentity(addIdentity)
	require.NoError(t, source.RecordAppliedConfigurationWithLearners(10, []uint64{1, 2}, []uint64{2}))
	source.ClearApplyEntryIdentity()
	storedAdd, found, err := source.MVCCLearnerAddIdentity(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, addIdentity, storedAdd)
	requests, err := source.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, requests, 1)
	require.Equal(t, uint64(10), requests[0].AddedIndex)
	require.Equal(t, uint64(10), requests[0].Minimum)
	require.NotZero(t, requests[0].Participation)
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())

	unprovisioned, _ := makeFSM()
	committed := false
	err = unprovisioned.RestoreWithRaftSnapshotCommitAtAndNamespace(bytes.NewReader(body.Bytes()), 10, []uint64{1, 2}, func() error {
		committed = true
		return nil
	})
	require.ErrorIs(t, err, errMVCCSnapshotWithoutProvision)
	require.NotErrorIs(t, err, raftengine.ErrSnapshotDeferred)
	require.False(t, committed)

	successor, _ := makeFSM()
	require.NoError(t, successor.Restore(bytes.NewReader(body.Bytes())))
	recovered, err := successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Equal(t, requests, recovered)
	storedAdd, found, err = successor.MVCCLearnerAddIdentity(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, addIdentity, storedAdd)
	proof := learnerCompletionFixture(recovered[0])
	statement, err := MVCCLearnerCompletionSigningBytes(proof)
	require.NoError(t, err)
	proof.Signature = ed25519.Sign(signingKey, statement)
	completed, err := MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	successor.SetApplyIndex(11)
	require.Equal(t, requests[0], successor.Apply(completed))
	successor.SetApplyIndex(12)
	require.Equal(t, requests[0], successor.Apply(completed), "a repeated receipt uses the prior outcome")
	promotionIdentity := raftengine.NewAppliedEntryIdentity(13, 4, int32(raftpb.EntryConfChange), []byte("promote learner"))
	transition := raftengine.MVCCLearnerPromotionTransition{Peer: 2, PredecessorIndex: 10, PredecessorVoters: []uint64{1},
		PredecessorDigest: raftengine.MVCCPromotionConfigurationDigest(raftengine.NativeConfiguration{Voters: []uint64{1}, Learners: []uint64{2}}),
		SuccessorDigest:   raftengine.MVCCPromotionConfigurationDigest(raftengine.NativeConfiguration{Voters: []uint64{1, 2}})}
	successor.SetApplyEntryIdentity(promotionIdentity)
	require.NoError(t, successor.RecordAppliedMVCCConfiguration(13, []uint64{1, 2}, nil, &transition))
	successor.ClearApplyEntryIdentity()
	storedPromotion, found, err := successor.MVCCLearnerPromotionIdentity(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, promotionIdentity, storedPromotion)
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Empty(t, recovered, "an unrelated configuration change does not reopen completed requests")
	snapshot, err = successor.Snapshot()
	require.NoError(t, err)
	body.Reset()
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	successor, _ = makeFSM()
	require.NoError(t, successor.Restore(bytes.NewReader(body.Bytes())))
	receipt, found, err := successor.MVCCLearnerPromotionReceipt(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, raftengine.MVCCLearnerPromotionReceipt{MVCCLearnerPromotionTransition: transition,
		Add: addIdentity, Promotion: promotionIdentity, Participation: requests[0].Participation,
		Voters: map[uint64][32]byte{1: {}}}, receipt)
	require.NoError(t, successor.RecordAppliedConfigurationWithLearners(14, []uint64{1}, nil))
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Empty(t, recovered)
	readdedIdentity := raftengine.NewAppliedEntryIdentity(15, 4, int32(raftpb.EntryConfChange), []byte("readd learner"))
	successor.SetApplyEntryIdentity(readdedIdentity)
	require.NoError(t, successor.RecordAppliedConfigurationWithLearners(15, []uint64{1, 2}, []uint64{2}))
	successor.ClearApplyEntryIdentity()
	storedAdd, found, err = successor.MVCCLearnerAddIdentity(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, readdedIdentity, storedAdd)
	_, found, err = successor.MVCCLearnerPromotionIdentity(ctx, 2)
	require.NoError(t, err)
	require.False(t, found, "re-enrollment must revoke the old promotion")
	_, found, err = successor.MVCCLearnerPromotionReceipt(ctx, 2)
	require.NoError(t, err)
	require.False(t, found, "a replacement participation must not inherit the old receipt")
	successor.SetApplyIndex(16)
	require.ErrorIs(t, testutil.RequireType[error](t, successor.Apply(completed)), ErrMVCCLearnerCompletion)
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, uint64(15), recovered[0].AddedIndex)
	require.NotEqual(t, requests[0].Participation, recovered[0].Participation)
}

func learnerCompletionFixture(request raftengine.LearnerSnapshotRequest) raftengine.LearnerSnapshotCompletion {
	return raftengine.LearnerSnapshotCompletion{Request: request, Index: request.Minimum, Term: 2, FSMGeneration: [16]byte{5}}
}

func TestMVCCPromotionReceiptRetainsLegacyEnrollmentWithoutAddIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := testutil.RequireType[*kvFSM](t, NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 7),
		WithMVCCActivationAuthorizer(func(context.Context, MVCCActivationCommand) error { return nil })))
	activation := store.MVCCActivation{Group: 7, Index: 8, Term: 2, ConfigurationIndex: 1,
		Lineage: [16]byte{3}, EntryDigest: [32]byte{4}}
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	marker := testutil.RequireType[store.MVCCActivationStore](t, st)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 8, func(ctx context.Context) error {
		return marker.StageMVCCActivation(ctx, activation)
	}))
	// A pre-upgrade FSM applied the add without retaining its physical entry.
	require.NoError(t, fsm.RecordAppliedConfigurationWithLearners(10, []uint64{1, 2}, []uint64{2}))
	_, found, err := fsm.MVCCLearnerAddIdentity(ctx, 2)
	require.NoError(t, err)
	require.False(t, found)
	promotion := raftengine.NewAppliedEntryIdentity(11, 4, int32(raftpb.EntryConfChange), []byte("promote"))
	transition := raftengine.MVCCLearnerPromotionTransition{Peer: 2, PredecessorIndex: 10, PredecessorVoters: []uint64{1},
		PredecessorDigest: raftengine.MVCCPromotionConfigurationDigest(raftengine.NativeConfiguration{Voters: []uint64{1}, Learners: []uint64{2}}),
		SuccessorDigest:   raftengine.MVCCPromotionConfigurationDigest(raftengine.NativeConfiguration{Voters: []uint64{1, 2}})}
	fsm.SetApplyEntryIdentity(promotion)
	require.NoError(t, fsm.RecordAppliedMVCCConfiguration(11, []uint64{1, 2}, nil, &transition))
	fsm.ClearApplyEntryIdentity()
	receipt, found, err := fsm.MVCCLearnerPromotionReceipt(ctx, 2)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, raftengine.AppliedEntryIdentity{Index: 10}, receipt.Add)
	require.Equal(t, promotion, receipt.Promotion)
}

func TestMVCCLearnerCompletionCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		added := rapid.Uint64Range(1, 1<<63).Draw(t, "added index")
		proof := learnerCompletionFixture(raftengine.LearnerSnapshotRequest{
			Group: rapid.Uint64().Draw(t, "group"), Peer: rapid.Uint64Range(1, 100).Draw(t, "peer"),
			AddedIndex: added, Minimum: added, Lineage: [16]byte{3}, Participation: [32]byte{4},
		})
		proof.Index += rapid.Uint64Range(0, 100).Draw(t, "installed index offset")
		proof.Term = rapid.Uint64Range(1, 100).Draw(t, "term")
		proof.Signature = rapid.SliceOfN(rapid.Byte(), ed25519.SignatureSize, ed25519.SignatureSize).Draw(t, "signature bytes")

		raw, err := MarshalMVCCLearnerCompletion(proof)
		require.NoError(t, err)
		got, matched, err := DecodeMVCCLearnerCompletion(raw)
		require.NoError(t, err)
		require.True(t, matched)
		require.Equal(t, proof, got)

		_, matched, err = DecodeMVCCLearnerCompletion(raw[:len(raw)-1])
		require.True(t, matched)
		require.ErrorIs(t, err, ErrMVCCLearnerCompletion)
		_, matched, err = DecodeMVCCLearnerCompletion(append(bytes.Clone(raw), ' '))
		require.True(t, matched)
		require.ErrorIs(t, err, ErrMVCCLearnerCompletion)
		_, matched, err = DecodeMVCCLearnerCompletion(raw[1:])
		require.NoError(t, err)
		require.False(t, matched)
	})
}
