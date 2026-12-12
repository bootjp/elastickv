package encryption

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCResealReservationsShareDEKScopeAcrossAliasesAndPurposes(t *testing.T) {
	dir := t.TempDir()
	material, ledgerKey := [32]byte{7}, [32]byte{9}
	ks := NewKeystore()
	require.NoError(t, ks.Set(10, material[:]))
	require.NoError(t, ks.Set(11, material[:]))
	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	first := MVCCResealTarget{Group: 7, Replica: 1, Lineage: [16]byte{1}, Purpose: MVCCResealMigration}
	second := MVCCResealTarget{Group: 8, Replica: 2, Lineage: [16]byte{2}, Purpose: MVCCResealRestore}
	grant := func(target MVCCResealTarget) MVCCResealGrant {
		g := MVCCResealGrant{Target: target, Fingerprint: sha256.Sum256(material[:]), Writer: 500, Ledger: [16]byte{7}}
		body, err := g.SigningBytes()
		require.NoError(t, err)
		g.Signature = ed25519.Sign(priv, body)
		return g
	}
	require.NoError(t, ProvisionMVCCResealLedger(dir, ledgerKey, pub, ks, 10, grant(first), first))
	_, err = ReserveMVCCResealEpoch(dir, ledgerKey, pub, ks, 11, grant(first), second)
	require.Error(t, err)
	discarded, err := ReserveMVCCResealEpoch(dir, ledgerKey, pub, ks, 10, grant(first), first)
	require.NoError(t, err)
	retried, err := ReserveMVCCResealEpoch(dir, ledgerKey, pub, ks, 11, grant(second), second)
	require.NoError(t, err)
	a, err := discarded.Next()
	require.NoError(t, err)
	b, err := retried.Next()
	require.NoError(t, err)
	require.Equal(t, uint16(1), binary.BigEndian.Uint16(a[2:4]))
	require.Equal(t, uint16(2), binary.BigEndian.Uint16(b[2:4]))
	require.Equal(t, a[:2], b[:2])
	require.NoError(t, os.Remove(mvccResealEpochPath(dir, grant(first))))
	_, err = ReserveMVCCResealEpoch(dir, ledgerKey, pub, ks, 10, grant(first), first)
	require.ErrorIs(t, err, os.ErrNotExist)
}
