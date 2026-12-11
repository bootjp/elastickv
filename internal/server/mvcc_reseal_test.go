package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMVCCResealReceivedSnapshotStorageRotation(t *testing.T) {
	const originalKey, raftKey, rotatedKey, raftID = 1, 2, 3, "n1"
	node := raftengine.DeriveNodeID(raftID)
	writer := encryption.NodeID16(node) + 1
	activation := store.MVCCActivation{Group: 7, Index: 2, Term: 1, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1}}
	rotatedDEK := bytes.Repeat([]byte{rotatedKey}, encryption.KeySize)
	config := provisionSnapshotTailResealGrant(t, activation, rotatedKey, node, writer, rotatedDEK)

	dir := t.TempDir()
	kekPath, sidecar := filepath.Join(dir, "kek"), filepath.Join(dir, "keys.json")
	require.NoError(t, os.WriteFile(kekPath, bytes.Repeat([]byte{7}, encryption.KeySize), 0o600))
	wrapper, err := kek.NewFileWrapper(kekPath)
	require.NoError(t, err)
	keys := encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	cache := encryption.NewStateCache()
	normal := encryption.NewDeterministicNonceFactory(encryption.NodeID16(node), 1)
	builder := shardGroupBuilder{
		raftID: raftID, kekWrapper: wrapper, keystore: keys, sidecarPath: sidecar, mvccReseal: &config,
		encWiring: encryptionwiring.WriteWiring{Cache: cache, Cipher: cipher, NonceFactory: normal},
	}
	require.NoError(t, config.validate(dir, node))
	st, err := builder.openDataGroupFSMStore(filepath.Join(dir, "raft"), activation.Group, dataGroupMVCCStartup{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	activationStore := testutil.RequireType[interface {
		store.RaftEntryApplier
		store.MVCCActivationStore
	}](t, st)
	require.NoError(t, activationStore.ApplyRaftEntry(t.Context(), activation.Index, func(ctx context.Context) error {
		return activationStore.StageMVCCActivation(ctx, activation)
	}))
	applier, err := builder.dataGroupEncryptionApplier(st, activation.Group)
	require.NoError(t, err)
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithEncryption(applier))
	snapshot, err := fsm.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())

	wrap := func(dek []byte) []byte {
		wrapped, err := wrapper.Wrap(dek)
		require.NoError(t, err)
		return wrapped
	}
	bootstrap := fsmwire.EncodeBootstrap(fsmwire.BootstrapPayload{
		StorageDEKID: originalKey, WrappedStorage: wrap(bytes.Repeat([]byte{originalKey}, encryption.KeySize)),
		RaftDEKID: raftKey, WrappedRaft: wrap(bytes.Repeat([]byte{raftKey}, encryption.KeySize)),
	})
	enable := fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableStorageEnvelope, Purpose: fsmwire.PurposeStorage, DEKID: originalKey,
		ProposerRegistration: fsmwire.RegistrationPayload{DEKID: originalKey, FullNodeID: node},
	})
	rotate := fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubRotateDEK, Purpose: fsmwire.PurposeStorage, DEKID: rotatedKey, Wrapped: wrap(rotatedDEK),
		ProposerRegistration: fsmwire.RegistrationPayload{DEKID: rotatedKey, FullNodeID: node},
	})
	put, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 3,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("candidate")}},
	}}})
	require.NoError(t, err)
	assertLiveUntouched := func() {
		require.Zero(t, keys.Len())
		require.NoFileExists(t, sidecar)
		require.False(t, cache.StorageEnvelopeActive())
	}
	entries := [][]byte{append([]byte{fsmwire.OpBootstrap}, bootstrap...), append([]byte{fsmwire.OpRotation}, enable...),
		append([]byte{fsmwire.OpRotation}, rotate...), put}
	commit := activation.Index + uint64(len(entries))
	restorer := testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, fsm)
	require.NoError(t, restorer.RestoreRaftSnapshotGenerationTail(&payload, activation.Index, commit, []byte("test-generation"),
		func(candidate raftengine.StateMachine) error {
			indexed := testutil.RequireType[raftengine.ApplyIndexAware](t, candidate)
			for i, entry := range entries {
				indexed.SetApplyIndex(activation.Index + uint64(i) + 1)
				result := candidate.Apply(entry)
				assertLiveUntouched()
				switch result := result.(type) {
				case interface{ HaltApply() error }:
					return result.HaltApply()
				case error:
					return result
				}
			}
			return nil
		}, func() error {
			assertLiveUntouched()
			return nil
		}))
	require.True(t, keys.Has(rotatedKey))
	value, err := st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, "candidate", string(value))
	next, err := config.provider(keys, node, activation.Group)(t.Context(), activation, encryption.MVCCResealRestore)
	require.NoError(t, err)
	nonce, err := next.Next()
	require.NoError(t, err)
	require.Equal(t, uint16(2), binary.BigEndian.Uint16(nonce[2:4]), "candidate consumed the first durable restore epoch")
	nonce, err = normal.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(1), binary.BigEndian.Uint64(nonce[4:]), "candidate did not use the live writer's counter")
}

func provisionSnapshotTailResealGrant(t *testing.T, activation store.MVCCActivation, keyID uint32, node uint64, writer uint16, dek []byte) mvccResealConfig {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	target := encryption.MVCCResealTarget{Group: activation.Group, Replica: node, Lineage: activation.Lineage, Purpose: encryption.MVCCResealRestore}
	grant := encryption.MVCCResealGrant{Fingerprint: sha256.Sum256(dek), Ledger: [16]byte{1}, Writer: writer, Target: target}
	message, err := grant.SigningBytes()
	require.NoError(t, err)
	grant.Signature = ed25519.Sign(private, message)
	config := mvccResealConfig{LedgerDir: t.TempDir(), LedgerKey: [32]byte{1}, GrantSigner: public,
		ReservedWriters: []uint16{writer}, Grants: []mvccResealGrant{{KeyID: keyID, Grant: grant}}}
	provisioningKeys := encryption.NewKeystore()
	require.NoError(t, provisioningKeys.Set(keyID, dek))
	require.NoError(t, encryption.ProvisionMVCCResealLedger(config.LedgerDir, config.LedgerKey, public, provisioningKeys, keyID, grant, target))
	return config
}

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
