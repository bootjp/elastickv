package etcd

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveProposalDoesNotAcknowledgeDifferentPayloadWithSameID(t *testing.T) {
	e := newTestEngine(nil, nil, nil)
	e.pendingProposals = make(map[uint64]proposalRequest)
	expected := []byte("write key=69 value=4")
	req, err := e.ownedNativeProposal(context.Background(), expected)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(expected), req.payloadDigest)
	e.storePendingProposal(req)

	e.resolveProposal(584, encodeProposalEnvelope(req.id, []byte("write key=69 value=3")), nil)
	require.Empty(t, req.done, "a committed foreign entry must not acknowledge this write")
	require.Contains(t, e.pendingProposals, req.id, "the matching proposal must remain pending")

	e.resolveProposal(585, encodeProposalEnvelope(req.id, expected), nil)
	requireNormalPhaseProposal(t, req.done, 585, nil)
	require.NotContains(t, e.pendingProposals, req.id)
}
