package etcd

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestLegacyEncryptedSnapshotGenerationRetainsAuthenticatedBytes(t *testing.T) {
	// This is the generation layout before PreparedSnapshotEncryption gained
	// an optional snapshot checkpoint. Its MAC must still verify after decode.
	type legacyPrepared struct {
		Base    *encryption.SnapshotCheckpoint
		Sidecar []byte
	}
	type legacyGeneration struct {
		Previous       mvccWALRecoveryReceipt
		Next           mvccWALRecoveryReceipt
		Tag            [sha256.Size]byte
		SnapshotPeers  []Peer                                `json:",omitempty"`
		Configuration  *receivedSnapshotConfiguration        `json:",omitempty"`
		LearnerInstall *raftengine.LearnerSnapshotCompletion `json:",omitempty"`
		Encryption     *legacyPrepared                       `json:",omitempty"`
	}
	old := legacyGeneration{Encryption: &legacyPrepared{Sidecar: []byte("legacy-sidecar")}}
	body, err := json.Marshal(old)
	require.NoError(t, err)
	mac := hmac.New(sha256.New, testMVCCReceiptKey[:])
	_, err = mac.Write([]byte("elastickv/mvcc/received-snapshot-generation/v1\x00"))
	require.NoError(t, err)
	_, err = mac.Write(body)
	require.NoError(t, err)
	copy(old.Tag[:], mac.Sum(nil))
	raw, err := json.Marshal(old)
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, atomicdir.SnapshotGenerationFile), raw, 0o600))
	var decoded mvccSnapshotGeneration
	require.NoError(t, readMVCCWALJournalRecord(dir, atomicdir.SnapshotGenerationFile, &decoded))
	computed, err := decoded.tag(testMVCCReceiptKey)
	require.NoError(t, err)
	require.Equal(t, old.Tag, computed)
}

func TestMVCCSnapshotGenerationCodecProperty(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, atomicdir.SnapshotGenerationFile)
	rapid.Check(t, func(t *rapid.T) {
		const term = 1
		index := rapid.Uint64Range(1, 1<<63).Draw(t, "previous commit")
		physical := rapid.Uint8Range(1, 255).Draw(t, "physical digest byte")
		previous := mvccWALRecoveryReceipt{
			KeyID:      "test-key",
			Binding:    mvccWALRecoveryBinding{Replica: 1, Lineage: [16]byte{1}, Generation: [16]byte{1}},
			Activation: raftengine.NewAppliedEntryIdentity(index, term, 0, []byte("activation")),
			Boundary:   mvccWALRecoveryBoundary{Commit: index, Last: index, Term: term, Physical: [32]byte{physical}},
		}
		var err error
		previous.Tag, err = previous.tag(testMVCCReceiptKey)
		require.NoError(t, err)
		next := previous
		next.Binding.Generation = [16]byte{2}
		next.Boundary = mvccWALRecoveryBoundary{
			SnapshotIndex: index + 1, SnapshotTerm: term, Commit: index + 1, Last: index + 1,
			Term: term, Physical: [32]byte{physical, 1},
		}
		next.Tag, err = next.tag(testMVCCReceiptKey)
		require.NoError(t, err)

		journal := mvccWALJournal{certificate: mvccStartupCertificate{
			keyID: previous.KeyID, key: testMVCCReceiptKey, binding: previous.Binding, receipt: previous,
		}}
		generation := mvccSnapshotGeneration{
			Previous: previous, Next: next,
			SnapshotPeers: []Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}},
		}
		encoded, err := journal.encodeSnapshotGeneration(generation)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, encoded, 0o600))
		var decoded mvccSnapshotGeneration
		require.NoError(t, readMVCCWALJournalRecord(dir, atomicdir.SnapshotGenerationFile, &decoded))
		require.NoError(t, decoded.authenticate(journal.certificate))
		require.NotZero(t, decoded.Tag)
		generation.Tag = decoded.Tag
		require.Equal(t, generation, decoded)

		// Change a peer address while preserving the receipts and the original tag.
		port := rapid.IntRange(7002, 7999).Draw(t, "mutated port")
		address := "127.0.0.1:" + strconv.Itoa(port)
		tampered := bytes.Replace(encoded, []byte(generation.SnapshotPeers[0].Address), []byte(address), 1)
		require.NoError(t, os.WriteFile(path, tampered, 0o600))
		var mutated mvccSnapshotGeneration
		require.NoError(t, readMVCCWALJournalRecord(dir, atomicdir.SnapshotGenerationFile, &mutated))
		require.Equal(t, address, mutated.SnapshotPeers[0].Address)
		require.ErrorContains(t, mutated.authenticate(journal.certificate), "invalid authenticated snapshot generation exchange")
	})
}
