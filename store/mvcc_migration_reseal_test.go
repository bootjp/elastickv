package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestEncryptedMVCCStartupResealsValueUnderNewPhysicalKey(t *testing.T) {
	ctx := t.Context()
	ks := encryption.NewKeystore()
	oldKey, activeKey := [32]byte{1}, [32]byte{2}
	require.NoError(t, ks.Set(1, oldKey[:]))
	require.NoError(t, ks.Set(2, activeKey[:]))
	cipher, err := encryption.NewCipher(ks)
	require.NoError(t, err)
	activation := MVCCActivation{Group: 7, Term: 3, ConfigurationIndex: 1, Index: 20, Lineage: [16]byte{7}, EntryDigest: [32]byte{8}}
	target := encryption.MVCCResealTarget{Group: activation.Group, Replica: 1, Lineage: activation.Lineage, Purpose: encryption.MVCCResealMigration}
	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	grant := encryption.MVCCResealGrant{Target: target, Fingerprint: sha256.Sum256(activeKey[:]), Ledger: [16]byte{1}, Writer: 100}
	body, err := grant.SigningBytes()
	require.NoError(t, err)
	grant.Signature = ed25519.Sign(priv, body)
	restore := grant
	restore.Target.Purpose = encryption.MVCCResealRestore
	body, err = restore.SigningBytes()
	require.NoError(t, err)
	restore.Signature = ed25519.Sign(priv, body)
	ledger, ledgerKey := t.TempDir(), [32]byte{9}
	require.NoError(t, encryption.ProvisionMVCCResealLedger(ledger, ledgerKey, pub, ks, 2, grant, target))
	var active uint32 = 1
	raw, err := NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"),
		WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 1), func() (uint32, bool) { return active, true }),
		WithMVCCResealEpochProvider(func(_ context.Context, _ MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
			approved := grant
			if purpose == encryption.MVCCResealRestore {
				approved = restore
			}
			return encryption.ReserveMVCCResealEpoch(ledger, ledgerKey, pub, ks, 2, approved, approved.Target)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	s, ok := raw.(*pebbleStore)
	require.True(t, ok)
	key := []byte("a\x00\xff")
	require.NoError(t, s.PutAt(ctx, key, []byte("historical secret"), 5, 100))
	for _, tombstone := range []bool{false, true} {
		logical := []byte("adopted value")
		plain := []byte("adopted secret")
		if tombstone {
			logical, plain = []byte("adopted tombstone"), nil
		}
		physical := s.keys.point(logical, 6)
		body, state, err := s.encryptVersionForKey(physical, plain, 0, false, tombstone, 3)
		require.NoError(t, err)
		require.Equal(t, byte(encStateEncrypted), state)
		require.NoError(t, s.db.Set(physical, encodeAdoptedValue(body, tombstone, 0, state, 3), pebble.Sync))
	}
	require.NoError(t, s.ApplyRaftEntry(ctx, activation.Index, func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, activation)
	}))
	handle, err := s.Snapshot()
	require.NoError(t, err)
	var oldSnapshot bytes.Buffer
	_, err = handle.WriteTo(&oldSnapshot)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	active = 2
	require.NoError(t, s.CompleteMVCCStartupMigration(ctx, MVCCStartupCut{Activation: activation, Commit: activation.Index, WALDigest: [32]byte{4}}))
	require.Equal(t, pebbleMemComparableKeys, s.keys)
	requireResealedAdoptionRows(t, s)
	got, err := s.GetAt(ctx, key, 99)
	require.NoError(t, err)
	require.Equal(t, "historical secret", string(got))
	_, err = s.GetAt(ctx, key, 100)
	require.ErrorIs(t, err, ErrKeyNotFound)
	value, closer, err := s.db.Get(s.keys.point(key, 5))
	require.NoError(t, err)
	row, err := decodeValue(value)
	require.NoError(t, err)
	env, err := encryption.DecodeEnvelope(row.Value)
	require.NoError(t, err)
	require.Equal(t, uint32(2), env.KeyID)
	_, err = s.decryptForKey(encodeKey(key, 5), row, row.Value)
	require.ErrorIs(t, err, ErrEncryptedReadIntegrity)
	require.NoError(t, closer.Close())

	require.NoError(t, s.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(oldSnapshot.Bytes()), activation.Index, nil))
	requireResealedAdoptionRows(t, s)
	got, err = s.GetAt(ctx, key, 99)
	require.NoError(t, err)
	require.Equal(t, "historical secret", string(got))
	value, closer, err = s.db.Get(s.keys.point(key, 5))
	require.NoError(t, err)
	defer closer.Close()
	row, err = decodeValue(value)
	require.NoError(t, err)
	restored, err := encryption.DecodeEnvelope(row.Value)
	require.NoError(t, err)
	require.Equal(t, uint32(2), restored.KeyID)
	require.NotEqual(t, env.Nonce, restored.Nonce)
}

func requireResealedAdoptionRows(t *testing.T, s *pebbleStore) {
	t.Helper()
	for key, tombstone := range map[string]bool{"adopted value": false, "adopted tombstone": true} {
		physical := s.keys.point([]byte(key), 6)
		value, closer, err := s.db.Get(physical)
		require.NoError(t, err)
		row, err := decodeValue(value)
		require.NoError(t, closer.Close())
		require.NoError(t, err)
		require.Equal(t, uint64(3), row.AdoptionEpoch)
		require.Equal(t, tombstone, row.Tombstone)
		plain, _, err := s.decryptAuthenticatedForKey(physical, row, row.Value)
		require.NoError(t, err)
		if tombstone {
			require.Empty(t, plain)
		} else {
			require.Equal(t, []byte("adopted secret"), plain)
		}
		other := row
		other.AdoptionEpoch++
		require.False(t, sameMVCCValueHeader(row, other))
		_, _, err = s.decryptAuthenticatedForKey(physical, other, other.Value)
		require.Error(t, err)
	}
}
