package server

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMVCCResealRuntimeProviderAndReservedWriter(t *testing.T) {
	ledgerDir := t.TempDir()
	raftDir := t.TempDir()
	node := raftengine.DeriveNodeID("n1")
	writer := encryption.NodeID16(node) + 1
	activation := store.MVCCActivation{Group: 7, Lineage: [16]byte{1}}
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{7}, encryption.KeySize)
	require.NoError(t, keys.Set(1, dek))
	require.NoError(t, keys.Set(2, dek))
	config := mvccResealConfig{LedgerDir: ledgerDir, LedgerKey: [32]byte{1}, GrantSigner: public, ReservedWriters: []uint16{writer}}
	for _, purpose := range []encryption.MVCCResealPurpose{encryption.MVCCResealMigration, encryption.MVCCResealRestore} {
		grant := encryption.MVCCResealGrant{Fingerprint: sha256.Sum256(dek), Ledger: [16]byte{1}, Writer: writer,
			Target: encryption.MVCCResealTarget{Group: activation.Group, Replica: node, Lineage: activation.Lineage, Purpose: purpose}}
		message, err := grant.SigningBytes()
		require.NoError(t, err)
		grant.Signature = ed25519.Sign(private, message)
		config.Grants = append(config.Grants, mvccResealGrant{KeyID: uint32(purpose), Grant: grant})
	}
	first := config.Grants[0]
	require.NoError(t, encryption.ProvisionMVCCResealLedger(ledgerDir, config.LedgerKey, public, keys, first.KeyID, first.Grant, first.Grant.Target))
	body, err := json.Marshal(config)
	require.NoError(t, err)
	path := filepath.Join(ledgerDir, "reseal.json")
	require.NoError(t, os.WriteFile(path, body, 0o600))
	loaded, err := loadMVCCResealConfig(path, raftDir, "n1")
	require.NoError(t, err)
	reserve := loaded.provider(keys, node, activation.Group)
	firstEpoch, err := reserve(t.Context(), activation, encryption.MVCCResealMigration)
	require.NoError(t, err)
	secondEpoch, err := reserve(t.Context(), activation, encryption.MVCCResealRestore)
	require.NoError(t, err)
	nonce, err := firstEpoch.Next()
	require.NoError(t, err)
	require.Equal(t, uint16(1), binary.BigEndian.Uint16(nonce[2:4]))
	nonce, err = secondEpoch.Next()
	require.NoError(t, err)
	require.Equal(t, uint16(2), binary.BigEndian.Uint16(nonce[2:4]))
	st, err := store.NewPebbleStore(filepath.Join(raftDir, "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	registry, err := store.WriterRegistryFor(st)
	require.NoError(t, err)
	applier, err := encryption.NewApplier(registry, encryption.WithReservedMVCCWriters(loaded.ReservedWriters))
	require.NoError(t, err)
	for _, alias := range []uint32{1, 2} {
		err := applier.ApplyRegistration(fsmwire.RegistrationPayload{DEKID: alias, FullNodeID: uint64(writer), LocalEpoch: 1})
		require.ErrorContains(t, err, "reserved for MVCC resealing")
	}
}
