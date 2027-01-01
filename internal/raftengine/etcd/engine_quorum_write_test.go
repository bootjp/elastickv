package etcd

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQuorumWriteReceiptMatchesExactEntry(t *testing.T) {
	binding := mvccWALRecoveryBinding{Group: 1, Replica: 2, Lineage: [16]byte{1}, Generation: [16]byte{2}}
	candidate := quorumWriteCandidate{term: 4, configuration: 7, digest: sha256.Sum256([]byte("expected entry"))}
	valid := quorumWriteReceipt{
		Peer: 2, Leader: 1, Index: 12, Term: candidate.term, Configuration: candidate.configuration,
		Binding: binding, Digest: candidate.digest,
	}
	e := &Engine{nodeID: 1, storagePipeline: &engineStoragePipeline{
		quorumWrites: quorumWriteState{link: &quorumWriteLink{
			voters: map[uint64]mvccWALRecoveryBinding{binding.Replica: binding},
		}},
	}}
	e.configIndex.Store(candidate.configuration)
	require.True(t, e.matchesQuorumWriteReceipt(valid, candidate, valid.Term))

	wrongDigest := valid
	wrongDigest.Digest[0] ^= 1
	wrongGeneration := valid
	wrongGeneration.Binding.Generation[0] ^= 1
	wrongConfiguration := valid
	wrongConfiguration.Configuration++
	for _, tc := range []struct {
		name    string
		receipt quorumWriteReceipt
	}{
		{"entry digest", wrongDigest},
		{"WAL generation", wrongGeneration},
		{"configuration", wrongConfiguration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, e.matchesQuorumWriteReceipt(tc.receipt, candidate, valid.Term))
		})
	}
}

func TestQuorumWriteDivergenceBlocksAppliedPublication(t *testing.T) {
	const index = 12
	data := encodeProposalEnvelope(1, []byte("acknowledged payload"))
	matching := normalApplyReceipt{index: index, data: data, shareQuorumSuccess: true}
	wrongResult := matching
	wrongResult.response = errors.New("local apply rejected the write")
	wrongEntry := matching
	wrongEntry.data = encodeProposalEnvelope(1, []byte("different payload"))
	noSuccess := matching
	noSuccess.shareQuorumSuccess = false
	for _, tc := range []struct {
		name    string
		receipt normalApplyReceipt
		wantErr bool
	}{
		{"matching result advances", matching, false},
		{"different result", wrongResult, true},
		{"different entry", wrongEntry, true},
		{"uncertified success", noSuccess, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Engine{storagePipeline: &engineStoragePipeline{
				quorumWrites: quorumWriteState{published: map[uint64][sha256.Size]byte{index: sha256.Sum256(data)}},
			}}
			e.setApplied(index - 1)
			err := e.publishPipelineReceipts([]normalApplyReceipt{tc.receipt})
			if tc.wantErr {
				require.ErrorContains(t, err, "local MVCC result differs from quorum write receipt")
				require.EqualValues(t, index-1, e.AppliedIndex())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, index, e.AppliedIndex())
		})
	}
}
