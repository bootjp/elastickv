package server

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

type learnerInstallSource struct {
	proof raftengine.LearnerSnapshotCompletion
	ready bool
}

func (s *learnerInstallSource) PendingMVCCLearnerInstall(context.Context) (raftengine.LearnerSnapshotCompletion, bool, error) {
	return s.proof, s.ready, nil
}

func TestMVCCLearnerCompletionRetriesSameSignedInstallOnLeaderChange(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	source := &learnerInstallSource{proof: raftengine.LearnerSnapshotCompletion{
		Request: raftengine.LearnerSnapshotRequest{
			Group: 7, Peer: 3, AddedIndex: 9, Minimum: 9, Lineage: [16]byte{1}, Participation: [32]byte{2},
		},
		Index: 12, Term: 3, FSMGeneration: [16]byte{4},
	}}
	trust := mvccActivationTrust{Group: 7, Lineage: [16]byte{1}, Members: map[uint64][]byte{3: pub}}
	var messages [][]byte
	proposer := &raftenginetest.StubEngine{ProposeFunc: func(ctx context.Context, payload []byte) (*raftengine.ProposalResult, error) {
		proof, matched, err := kv.DecodeMVCCLearnerCompletion(payload)
		require.NoError(t, err)
		require.True(t, matched)
		require.NoError(t, trust.authorizeLearnerCompletion(ctx, proof))
		messages = append(messages, payload)
		if len(messages) == 1 {
			return nil, raftengine.ErrLeadershipLost
		}
		return &raftengine.ProposalResult{CommitIndex: 13, Response: proof.Request}, nil
	}}
	require.NoError(t, submitMVCCLearnerCompletion(t.Context(), source, proposer, key))
	require.Empty(t, messages)
	source.ready = true
	require.ErrorIs(t, submitMVCCLearnerCompletion(t.Context(), source, proposer, key), raftengine.ErrLeadershipLost)
	require.NoError(t, submitMVCCLearnerCompletion(t.Context(), source, proposer, key))
	require.Len(t, messages, 2)
	require.Equal(t, messages[0], messages[1])
}
