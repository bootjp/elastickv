package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestSnapshotTailReloadUsesCandidateStorageKey(t *testing.T) {
	const oldKey, newKey = 1, 2
	oldKeys := encryption.NewKeystore()
	require.NoError(t, oldKeys.Set(oldKey, bytes.Repeat([]byte{1}, encryption.KeySize)))
	oldCipher, err := encryption.NewCipher(oldKeys)
	require.NoError(t, err)
	newKeys := encryption.NewKeystore()
	require.NoError(t, newKeys.Set(oldKey, bytes.Repeat([]byte{1}, encryption.KeySize)))
	require.NoError(t, newKeys.Set(newKey, bytes.Repeat([]byte{2}, encryption.KeySize)))
	newCipher, err := encryption.NewCipher(newKeys)
	require.NoError(t, err)
	newStore := func() *pebbleStore {
		opened, err := NewPebbleStore(t.TempDir(), WithEncryption(oldCipher,
			encryption.NewDeterministicNonceFactory(3, 1), func() (uint32, bool) { return oldKey, true }))
		require.NoError(t, err)
		return testutil.RequireType[*pebbleStore](t, opened)
	}
	source := newStore()
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	require.NoError(t, source.SetDurableAppliedIndex(1))
	snap, err := source.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = snap.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	target := newStore()
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	hold := MVCCHistoryHold{Source: MigrationCaptureIdentity{JobID: 1, SourceGroupID: 1, Generation: 1,
		Index: 1, Lineage: [32]byte{1}}, ConfigurationIndex: 1, PrepareIndex: 2, Floor: 3,
		Start: []byte("a"), End: []byte("z")}
	state := mvccReclamationState{MVCCHistoryReclamation: MVCCHistoryReclamation{
		Hold: hold, Key: []byte("b"), AnchorTS: 3, AnchorDigest: [32]byte{1}, DeleteIndex: 4}, ReleaseIndex: 5}
	err = target.RestoreRaftSnapshotCandidateTail(bytes.NewReader(body.Bytes()), 1, 6, []byte("candidate-key-test"),
		func(st MVCCStore) error {
			candidate := testutil.RequireType[*pebbleStore](t, st)
			candidate.cipher = newCipher
			candidate.activeStorageKeyID = func() (uint32, bool) { return newKey, true }
			candidate.snapshotTailDurableKey = newKey
			batch := candidate.db.NewBatch()
			defer batch.Close()
			if err := candidate.stageOnlineMetadataBatch(batch, mvccHistoryReclamationKey, []mvccReclamationState{state}); err != nil {
				return err
			}
			return batch.Commit(pebble.Sync)
		}, func() error {
			require.Same(t, oldCipher, target.cipher, "the live cipher must not change during generation exchange")
			return oldKeys.Set(newKey, bytes.Repeat([]byte{2}, encryption.KeySize))
		})
	require.NoError(t, err)
	require.Len(t, target.mvccReclamations, 1)
	require.Equal(t, uint64(5), target.mvccReclamations[0].ReleaseIndex)
}

func TestSnapshotCandidateStorageNonceUsesDedicatedRestoreWriter(t *testing.T) {
	const originalKey, rotatedKey, reservedWriter = 1, 2, 7
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{2}, encryption.KeySize)
	require.NoError(t, keys.Set(originalKey, bytes.Repeat([]byte{1}, encryption.KeySize)))
	require.NoError(t, keys.Set(rotatedKey, dek))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)

	activation := MVCCActivation{Group: 5, Index: 2, Term: 1, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1}}
	target := encryption.MVCCResealTarget{Group: activation.Group, Replica: 3, Lineage: activation.Lineage, Purpose: encryption.MVCCResealRestore}
	grant := encryption.MVCCResealGrant{Fingerprint: sha256.Sum256(dek), Ledger: [16]byte{1}, Writer: reservedWriter, Target: target}
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	message, err := grant.SigningBytes()
	require.NoError(t, err)
	grant.Signature = ed25519.Sign(private, message)
	ledger, ledgerKey := t.TempDir(), [32]byte{1}
	require.NoError(t, encryption.ProvisionMVCCResealLedger(ledger, ledgerKey, public, keys, rotatedKey, grant, target))

	activeKey := uint32(originalKey)
	normal := encryption.NewDeterministicNonceFactory(3, 1)
	st, err := NewPebbleStore(t.TempDir(),
		WithEncryption(cipher, normal, func() (uint32, bool) { return activeKey, true }),
		WithMVCCResealEpochProvider(func(_ context.Context, a MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
			require.Equal(t, activation, a)
			require.Equal(t, target.Purpose, purpose)
			return encryption.ReserveMVCCResealEpoch(ledger, ledgerKey, public, keys, rotatedKey, grant, target)
		}))
	require.NoError(t, err)
	defer st.Close()
	s := testutil.RequireType[*pebbleStore](t, st)
	require.NoError(t, s.ApplyRaftEntry(t.Context(), activation.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, activation)
	}))
	s.snapshotTailCandidate = true
	s.snapshotTailDurableKey = originalKey
	activeKey = rotatedKey
	for epoch := uint16(1); epoch <= 2; epoch++ {
		s.snapshotTailReseal = nil // A fresh candidate after the previous generation was discarded.
		key := s.keys.point([]byte("key"), 3)
		payload, state, err := s.encryptForKey(key, []byte("data"), 0, false)
		require.NoError(t, err)
		require.Equal(t, encStateEncrypted, state)
		env, err := encryption.DecodeEnvelope(payload)
		require.NoError(t, err)
		require.Equal(t, uint32(rotatedKey), env.KeyID)
		require.Equal(t, uint16(reservedWriter), binary.BigEndian.Uint16(env.Nonce[:2]))
		require.Equal(t, epoch, binary.BigEndian.Uint16(env.Nonce[2:4]))
		require.Equal(t, uint64(1), binary.BigEndian.Uint64(env.Nonce[4:]))
	}
	nextNormal, err := normal.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(2), binary.BigEndian.Uint64(nextNormal[4:]), "only the initial activation used the normal counter")
}
