package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMVCCEncryptedActivationProvisionsAndMigrates(t *testing.T) {
	dir, provisionDir, ledgerDir := t.TempDir(), t.TempDir(), t.TempDir()
	fsmDir := filepath.Join(dir, "fsm.db")
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{7}, encryption.KeySize)
	require.NoError(t, keys.Set(1, dek))
	require.NoError(t, keys.Set(2, bytes.Repeat([]byte{8}, encryption.KeySize)))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	option := func(epoch uint16) store.PebbleStoreOption {
		return store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, epoch), func() (uint32, bool) { return 1, true })
	}
	st, err := store.NewPebbleStore(fsmDir, option(1))
	require.NoError(t, err)
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer())
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	cfg.Bootstrap, cfg.RaftCipher, cfg.RaftCutoverIndex = true, cipher, func() uint64 { return 1 }
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	configuration, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	command, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{Lineage: [16]byte{1}, Configuration: configuration,
		Authorization: []byte("test-all-members-and-drained-jobs")})
	require.NoError(t, err)
	wrapped, err := encryption.WrapRaftPayload(cipher, 2, make([]byte, encryption.NonceSize), command)
	require.NoError(t, err)
	result, err := node.Propose(t.Context(), wrapped)
	require.NoError(t, err)
	activation, ok := result.Response.(store.MVCCActivation)
	require.True(t, ok, "response: %v", result.Response)
	require.NoError(t, st.PutAt(t.Context(), []byte("sealed"), []byte("before migration"), 10, 0))
	require.NoError(t, node.Close())
	require.NoError(t, st.Close())
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	probe, err := store.ProbeOfflineMVCCActivation(fsmDir, cipher)
	require.NoError(t, err)
	require.Equal(t, activation, probe)
	entry := raftengine.AppliedEntryIdentity{Index: probe.Index, Term: probe.Term, Digest: probe.EntryDigest}
	crypto := MVCCRecoveryEncryption{Cipher: cipher, RaftCutoverIndex: 1}
	require.Error(t, ProvisionMVCCRecovery(t.Context(), dir, provisionDir, owner, activation.Group, 1, activation.Lineage, entry, MVCCRecoveryEncryption{}))
	require.NoError(t, ProvisionMVCCRecovery(t.Context(), dir, provisionDir, owner, activation.Group, 1, activation.Lineage, entry, crypto))
	recovery, err := OpenMVCCRecovery(dir, provisionDir, activation.Group, 1, owner)
	require.NoError(t, err)
	provider := testEncryptedMVCCResealProvider(t, ledgerDir, keys, dek, activation)
	st, err = store.OpenRecoveredRaftPebbleStore(fsmDir, option(2), store.WithMVCCResealEpochProvider(provider))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithAuthenticatedMVCCActivationReplay(recovery.AuthorizeReplay),
		kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
			return recovery.VerifyStartup(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
		}))
	cfg.Bootstrap, cfg.directoryOwnership, cfg.mvccWALJournal = false, owner, recovery.journal
	node, err = Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close()) }()
	require.FileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
	value, err := st.GetAt(t.Context(), []byte("sealed"), 10)
	require.NoError(t, err)
	require.Equal(t, "before migration", string(value))
}

func testEncryptedMVCCResealProvider(t *testing.T, ledgerDir string, keys *encryption.Keystore, dek []byte,
	activation store.MVCCActivation,
) store.MVCCResealEpochProvider {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	ledgerKey := [32]byte{2}
	target := encryption.MVCCResealTarget{Group: activation.Group, Replica: 1, Lineage: activation.Lineage, Purpose: encryption.MVCCResealMigration}
	grant := encryption.MVCCResealGrant{Target: target, Writer: 42, Ledger: [16]byte{3}, Fingerprint: sha256.Sum256(dek)}
	body, err := grant.SigningBytes()
	require.NoError(t, err)
	grant.Signature = ed25519.Sign(private, body)
	require.NoError(t, encryption.ProvisionMVCCResealLedger(ledgerDir, ledgerKey, public, keys, 1, grant, target))
	return func(_ context.Context, a store.MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
		return encryption.ReserveMVCCResealEpoch(ledgerDir, ledgerKey, public, keys, 1, grant,
			encryption.MVCCResealTarget{Group: a.Group, Replica: 1, Lineage: a.Lineage, Purpose: purpose})
	}
}
