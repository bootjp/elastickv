package raftbootstrap

import (
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestSlotProofJointQuorum(t *testing.T) {
	cert, m, keys := readinessFixture(t)
	config, err := ConfigurationDigest(m.Configuration)
	require.NoError(t, err)
	cmd := ActivationCommand{Manifest: m, Readiness: cert, Witness: Witness{Cluster: m.Identity.Cluster, Group: m.Identity.Group, ConfigurationIndex: m.Configuration.Index, ConfigurationDigest: config}}
	raw, err := EncodeActivationCommand(cmd)
	require.NoError(t, err)
	index, term := m.CommitIndex+1, m.CommitTerm+1
	p, err := InitialActivationPolicy(m.BaselineContext, index)
	require.NoError(t, err)
	digest, err := PolicyDigest(p)
	require.NoError(t, err)
	r := ActivationReceipt{Entry: EntryIdentity{Cluster: m.Identity.Cluster, Group: m.Identity.Group, Index: index, Term: term, Digest: raftengine.NewAppliedEntryIdentity(index, term, 0, raw).Digest}, Witness: cmd.Witness, ManifestDigest: cert.ManifestDigest, OperationID: m.OperationID, PolicyDigest: digest, Verdict: ActivationReceiptApplied}
	var votes []SlotVote
	for i, key := range keys {
		v, err := SignSlotVote(r, uint64(i+1), key)
		require.NoError(t, err)
		votes = append(votes, v)
	}
	for name, subset := range map[string][]SlotVote{"missing outgoing": votes[:2], "missing incoming": {votes[0], votes[2]}, "duplicate": {votes[0], votes[0], votes[1]}, "learner": votes} {
		t.Run(name, func(t *testing.T) { proof := SlotProof{Receipt: r, Votes: subset}; require.Error(t, proof.Verify(cmd)) })
	}
	cmd.Proof = &SlotProof{Receipt: r, Votes: slices.Clone(votes[:3])}
	raw, err = EncodeActivationCommand(cmd)
	require.NoError(t, err)
	got, matched, err := ParseActivationCommand(raw)
	require.True(t, matched)
	require.NoError(t, err)
	require.Equal(t, cmd.Proof, got.Proof)
	got.Proof.Receipt.Entry.Term++
	require.Error(t, got.Proof.Verify(got))
	cmd.Proof.Votes[0].Signature = cmd.Proof.Votes[1].Signature
	require.Error(t, cmd.Proof.Verify(cmd))
}
