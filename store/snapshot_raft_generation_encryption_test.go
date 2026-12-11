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
	"github.com/stretchr/testify/require"
)

func TestSnapshotCandidateStorageNonceUsesDedicatedRestoreWriter(t *testing.T) {
	const originalKey, rotatedKey, reservedWriter = 1, 2, 7
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{1}, encryption.KeySize)
	require.NoError(t, keys.Set(originalKey, dek))
	require.NoError(t, keys.Set(rotatedKey, bytes.Repeat([]byte{2}, encryption.KeySize)))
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
	require.NoError(t, encryption.ProvisionMVCCResealLedger(ledger, ledgerKey, public, keys, originalKey, grant, target))

	activeKey := uint32(originalKey)
	normal := encryption.NewDeterministicNonceFactory(3, 1)
	st, err := NewPebbleStore(t.TempDir(),
		WithEncryption(cipher, normal, func() (uint32, bool) { return activeKey, true }),
		WithMVCCResealEpochProvider(func(_ context.Context, a MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
			require.Equal(t, activation, a)
			require.Equal(t, target.Purpose, purpose)
			return encryption.ReserveMVCCResealEpoch(ledger, ledgerKey, public, keys, originalKey, grant, target)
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
		require.Equal(t, uint32(originalKey), env.KeyID)
		require.Equal(t, uint16(reservedWriter), binary.BigEndian.Uint16(env.Nonce[:2]))
		require.Equal(t, epoch, binary.BigEndian.Uint16(env.Nonce[2:4]))
		require.Equal(t, uint64(1), binary.BigEndian.Uint64(env.Nonce[4:]))
	}
	nextNormal, err := normal.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(2), binary.BigEndian.Uint64(nextNormal[4:]), "only the initial activation used the normal counter")
}
