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
	require.NoError(t, source.RecordAppliedConfigurationWithLearners(10, []uint64{1, 2}, []uint64{2}))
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

	successor, _ := makeFSM()
	require.NoError(t, successor.Restore(bytes.NewReader(body.Bytes())))
	recovered, err := successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Equal(t, requests, recovered)
	proof := raftengine.LearnerSnapshotCompletion{Request: recovered[0], Index: 10, Term: 2, FSMGeneration: [16]byte{5}}
	statement, err := MVCCLearnerCompletionSigningBytes(proof)
	require.NoError(t, err)
	proof.Signature = ed25519.Sign(signingKey, statement)
	completed, err := MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	successor.SetApplyIndex(11)
	require.Equal(t, requests[0], successor.Apply(completed))
	successor.SetApplyIndex(12)
	require.Equal(t, requests[0], successor.Apply(completed), "a repeated receipt uses the prior outcome")
	require.NoError(t, successor.RecordAppliedConfigurationWithLearners(13, []uint64{1, 2}, []uint64{2}))
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Empty(t, recovered, "an unrelated configuration change does not reopen completed requests")
	require.NoError(t, successor.RecordAppliedConfigurationWithLearners(14, []uint64{1}, nil))
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Empty(t, recovered)
	require.NoError(t, successor.RecordAppliedConfigurationWithLearners(15, []uint64{1, 2}, []uint64{2}))
	successor.SetApplyIndex(16)
	require.ErrorIs(t, testutil.RequireType[error](t, successor.Apply(completed)), ErrMVCCLearnerCompletion)
	recovered, err = successor.PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, uint64(15), recovered[0].AddedIndex)
	require.NotEqual(t, requests[0].Participation, recovered[0].Participation)
}
