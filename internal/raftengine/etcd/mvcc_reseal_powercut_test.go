package etcd

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
)

func TestMVCCResealEpochPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT")
	if mode == "" {
		t.Skip("requires the external guest power controller")
	}
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	require.NotEmpty(t, dir)
	ks := encryption.NewKeystore()
	dek, ledgerKey := [32]byte{9}, [32]byte{8}
	require.NoError(t, ks.Set(1, dek[:]))
	var seed [ed25519.SeedSize]byte
	seed[0] = 5
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)
	target := encryption.MVCCResealTarget{Group: 1, Replica: 1, Lineage: [16]byte{1}, Purpose: encryption.MVCCResealMigration}
	grant := encryption.MVCCResealGrant{Target: target, Fingerprint: sha256.Sum256(dek[:]), Writer: 8, Ledger: [16]byte{2}}
	material, err := grant.SigningBytes()
	require.NoError(t, err)
	grant.Signature = ed25519.Sign(priv, material)
	if mode == "cut" {
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, encryption.ProvisionMVCCResealLedger(dir, ledgerKey, pub, ks, 1, grant, target))
		require.NoError(t, syncDir(filepath.Dir(dir)))
	}
	reservation, err := encryption.ReserveMVCCResealEpoch(dir, ledgerKey, pub, ks, 1, grant, target)
	require.NoError(t, err)
	nonce, err := reservation.Next()
	require.NoError(t, err)
	if mode == "cut" {
		require.Equal(t, uint16(1), binary.BigEndian.Uint16(nonce[2:4]))
		stopSnapshotCrashProcess()
	}
	require.Equal(t, "verify", mode)
	require.Equal(t, uint16(2), binary.BigEndian.Uint16(nonce[2:4]))
}
