package store

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCProtectedMigrationProofCodec(t *testing.T) {
	dir := t.TempDir()
	scope, signer, baseCut := protectedMVCCMigrationFixture(t)
	s := &pebbleStore{protectedMVCC: &protectedMVCCMigration{scope: scope}}
	rapid.Check(t, func(t *rapid.T) {
		cut := baseCut
		cut.Commit = rapid.Uint64Range(cut.Activation.Index, ^uint64(0)).Draw(t, "commit")
		cut.WALDigest[1] = rapid.Byte().Draw(t, "WAL digest byte")
		evidence := mvccProtectedMigrationEvidence{
			Scope: scope, Activation: cut.Activation, Configuration: cut.Activation.ConfigurationIndex,
			Commit: cut.Commit, HoldFloor: rapid.Uint64().Draw(t, "hold floor"), WALDigest: cut.WALDigest,
			SourceFormat: "legacy-pebble", TargetFormat: mvccV2Comparer.Name,
			SourceDigest: hex.EncodeToString(scope.BaselineData[:]), CandidateDigest: hex.EncodeToString(cut.WALDigest[:]),
			LogicalDigest: [32]byte{1, rapid.Byte().Draw(t, "logical digest byte")},
			Generation:    [16]byte{1, rapid.Byte().Draw(t, "generation byte")},
		}
		body, err := json.Marshal(evidence)
		require.NoError(t, err)
		pub, sig, err := raftbootstrap.SignMVCCMigrationEvidence(signer, body, scope.SignerPin)
		require.NoError(t, err)
		proof := mvccProtectedMigrationProof{Evidence: evidence, PublicKey: pub, Signature: sig}
		raw, err := json.Marshal(proof)
		require.NoError(t, err)
		writeProtectedMigrationProofFixture(t, dir, raw)
		got, encoded, err := s.readProtectedMVCCProof(dir, cut)
		require.NoError(t, err)
		require.Equal(t, proof, got)
		require.Equal(t, raw, encoded)

		wrongCut := cut
		wrongCut.Activation.EntryDigest[0] ^= 1
		_, _, err = s.readProtectedMVCCProof(dir, wrongCut)
		require.ErrorContains(t, err, "proof does not match its baseline, activation or replica")

		proof.Evidence.HoldFloor ^= 1
		tampered, err := json.Marshal(proof)
		require.NoError(t, err)
		writeProtectedMigrationProofFixture(t, dir, tampered)
		_, _, err = s.readProtectedMVCCProof(dir, cut)
		require.ErrorIs(t, err, raftbootstrap.ErrInvalid)

		writeProtectedMigrationProofFixture(t, dir, raw[:len(raw)-1])
		_, _, err = s.readProtectedMVCCProof(dir, cut)
		var syntaxErr *json.SyntaxError
		require.ErrorAs(t, err, &syntaxErr)
	})
}

func writeProtectedMigrationProofFixture(t *rapid.T, dir string, raw []byte) {
	t.Helper()
	// Match the format marker even for invalid bytes so readback reaches the decoder and signature check.
	require.NoError(t, writeMigrationFormat(dir, MemComparableMigrationResult{
		Format: mvccV2Comparer.Name, ProtectedEvidence: protectedMVCCProofDigest(raw),
	}))
	require.NoError(t, os.WriteFile(filepath.Join(dir, mvccProtectedMigrationProofFile), raw, mvccMigrationRecordMode))
}
