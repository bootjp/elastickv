package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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

func TestMVCCStartupSignsFinalEncryptedReplayCut(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	ctx := t.Context()
	dir, provision := t.TempDir(), t.TempDir()
	fsmDir := filepath.Join(dir, "fsm.db")
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{7}, encryption.KeySize)
	require.NoError(t, keys.Set(1, dek))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	storeOption := func(epoch uint16) store.PebbleStoreOption {
		return store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, epoch), func() (uint32, bool) { return 1, true })
	}
	st, err := store.NewPebbleStore(fsmDir, storeOption(1))
	require.NoError(t, err)
	const group = 7
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, group), testMVCCActivationAuthorizer())
	cfg := testMVCCStartupConfig(dir, fsm, nil)
	cfg.GroupID, cfg.Bootstrap, cfg.RaftCipher, cfg.RaftCutoverIndex = group, true, cipher, func() uint64 { return 1 }
	node, err := Open(ctx, cfg)
	require.NoError(t, err)
	raftNonces := encryption.NewDeterministicNonceFactory(2, 1)
	propose := func(payload []byte) *raftengine.ProposalResult {
		nonce, err := raftNonces.Next()
		require.NoError(t, err)
		wrapped, err := encryption.WrapRaftPayload(cipher, 1, nonce[:], payload)
		require.NoError(t, err)
		result, err := node.Propose(ctx, wrapped)
		require.NoError(t, err)
		return result
	}
	put := func(ts uint64, value string) uint64 {
		payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: ts,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("sealed"), Value: []byte(value)}},
		}}})
		require.NoError(t, err)
		return propose(payload).CommitIndex
	}

	f := put(1, "before A")

	conf, _, ok := node.NativeConfigurationSnapshot()
	require.True(t, ok)
	command, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{
		Group: group, Lineage: [16]byte{7}, Configuration: conf, Authorization: []byte("test-all-members-and-drained-jobs"),
	})
	require.NoError(t, err)
	activation := testutil.RequireType[store.MVCCActivation](t, propose(command).Response)
	c := put(2, "after A")
	require.Less(t, f, activation.Index)
	require.Less(t, activation.Index, c)
	require.NoError(t, node.Close())
	require.NoError(t, st.Close())

	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	entry := raftengine.AppliedEntryIdentity{Index: activation.Index, Term: activation.Term, Digest: activation.EntryDigest}
	crypto := MVCCRecoveryEncryption{Cipher: cipher, RaftCutoverIndex: 1}
	require.NoError(t, ProvisionMVCCRecovery(ctx, dir, provision, owner, group, 1, activation.Lineage, entry, crypto))
	recovery, err := OpenMVCCRecovery(dir, provision, group, 1, owner)
	require.NoError(t, err)

	provider := testEncryptedMVCCResealProvider(t, t.TempDir(), keys, dek, activation)
	public, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(public)
	require.NoError(t, err)
	scope := store.ProtectedMVCCMigrationScope{
		Identity: raftbootstrap.Identity{Group: group, Cluster: activation.Lineage}, Replica: 1, SignerPin: sha256.Sum256(der),
		BaselineManifest: [32]byte{1}, BaselineData: [32]byte{2}, BaselineCommit: 1,
	}
	require.NoError(t, store.SignProtectedV2Cut(ctx, fsmDir, cipher, store.WithProtectedMVCCMigration(scope, signer), func(a store.MVCCActivation, index uint64) ([32]byte, error) {
		return recovery.VerifyProvisionedCut(ctx, crypto, a.Group, raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}, index, a.Lineage)
	}))
	st, err = store.OpenRecoveredRaftPebbleStore(fsmDir, storeOption(3), store.WithMVCCResealEpochProvider(provider), store.WithProtectedMVCCMigration(scope, signer))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	var digest [32]byte
	cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, group), kv.WithAuthenticatedMVCCActivationReplay(recovery.AuthorizeReplay),
		kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
			verified, err := recovery.VerifyStartup(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
			digest = verified
			return verified, err
		}))
	cfg.Bootstrap, cfg.directoryOwnership, cfg.mvccWALJournal = false, owner, recovery.journal
	node, err = Open(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close()) }()
	for i, want := range []string{"before A", "after A"} {
		value, err := st.GetAt(ctx, []byte("sealed"), uint64(i+1))
		require.NoError(t, err)
		require.Equal(t, want, string(value))
	}
	body, err := os.ReadFile(filepath.Join(fsmDir, "ELASTICKV-MVCC-PROTECTED-MIGRATION"))
	require.NoError(t, err)
	var proof struct {
		Evidence             json.RawMessage
		PublicKey, Signature []byte
	}
	require.NoError(t, json.Unmarshal(body, &proof))
	require.NoError(t, raftbootstrap.VerifyMVCCMigrationEvidence(proof.PublicKey, proof.Signature, proof.Evidence, scope.SignerPin))
	var binding struct {
		Commit     uint64
		Activation store.MVCCActivation
		WALDigest  [32]byte
	}
	require.NoError(t, json.Unmarshal(proof.Evidence, &binding))
	require.Equal(t, c, binding.Commit)
	require.Equal(t, activation, binding.Activation)
	require.Equal(t, digest, binding.WALDigest)
}
