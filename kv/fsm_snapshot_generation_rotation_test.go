package kv

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

const rotationCrashDir = "ELASTICKV_TEST_ROTATED_POLICY_DIR"

func TestSnapshotTailRotatedPolicy(t *testing.T) {
	if dir := os.Getenv(rotationCrashDir); dir != "" {
		restoreRotatedPolicy(t, dir, "crash")
		t.Fatal("missed crash point")
	}
	for _, mode := range []string{"success", "wal-error", "publish-error", "malformed-journal", "crash"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			if mode == "crash" {
				child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSnapshotTailRotatedPolicy$")
				child.Env = append(os.Environ(), rotationCrashDir+"="+dir)
				out, err := child.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "%s", out)
				require.Equal(t, 42, exit.ExitCode(), "%s", out)
			} else {
				restoreRotatedPolicy(t, dir, mode)
			}
			if mode != "malformed-journal" {
				reopenRotatedPolicy(t, dir, mode != "success")
			}
		})
	}
}

func restoreRotatedPolicy(t *testing.T, dir, mode string) {
	t.Helper()
	kekPath := filepath.Join(dir, "kek")
	require.NoError(t, os.WriteFile(kekPath, bytes.Repeat([]byte{7}, encryption.KeySize), 0600))
	wrapper, err := kek.NewFileWrapper(kekPath)
	require.NoError(t, err)
	wrapped := func(id byte) []byte {
		b, err := wrapper.Wrap(bytes.Repeat([]byte{id}, encryption.KeySize))
		require.NoError(t, err)
		return b
	}
	keys := encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	cache := encryption.NewStateCache()
	a := store.MVCCActivation{Index: 2, Term: 1, Group: 7, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1}}
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"),
		store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 1), cache.ActiveStorageKeyID),
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive), rotatedPolicyNonceGrant(t, a))
	require.NoError(t, err)
	defer st.Close()
	entries, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	activation, ok := st.(store.MVCCActivationStore)
	require.True(t, ok)
	require.NoError(t, entries.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
		return activation.StageMVCCActivation(ctx, a)
	}))
	reg, err := store.WriterRegistryFor(st)
	require.NoError(t, err)
	sidecar := filepath.Join(dir, "keys.json")
	applier, err := encryption.NewApplier(reg, encryption.WithKEK(wrapper), encryption.WithKeystore(keys), encryption.WithStateCache(cache), encryption.WithSidecarPath(sidecar))
	require.NoError(t, err)
	policy := guardedNewPolicy()
	f, ok := NewKvFSMWithHLC(st, NewHLC(), WithEncryption(applier), WithRaftBootstrapIdentity(policy.Identity.Cluster, policy.Identity.Group)).(*kvFSM)
	require.True(t, ok)
	apply := func(f *kvFSM, index uint64, op byte, payload []byte) {
		f.SetApplyIndex(index)
		result := f.Apply(append([]byte{op}, payload...))
		require.Nil(t, result)
	}
	apply(f, 3, fsmwire.OpBootstrap, fsmwire.EncodeBootstrap(fsmwire.BootstrapPayload{StorageDEKID: 1, WrappedStorage: wrapped(1), RaftDEKID: 2, WrappedRaft: wrapped(2)}))
	rotation := func(sub byte, id uint32, key []byte) []byte {
		return fsmwire.EncodeRotation(fsmwire.RotationPayload{SubTag: sub, Purpose: fsmwire.PurposeStorage, DEKID: id, Wrapped: key, ProposerRegistration: fsmwire.RegistrationPayload{DEKID: id, FullNodeID: 1}})
	}
	apply(f, 4, fsmwire.OpRotation, rotation(fsmwire.RotateSubEnableStorageEnvelope, 1, nil))
	seedGuardedNewPolicy(t, st, policy, 8)
	snap, err := f.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	walErr := errors.New("injected WAL completion failure")
	publicationChecked := false
	err = f.RestoreRaftSnapshotGenerationTail(&image, 8, 10, []byte("initial"), func(sm raftengine.StateMachine) error {
		c, ok := sm.(*encryptedSnapshotCandidate)
		require.True(t, ok)
		c.BindSnapshotCandidateEncryption(func(p *encryption.PreparedSnapshotEncryption) ([]byte, error) { return json.Marshal(p) })
		apply(c.kvFSM, 9, fsmwire.OpRotation, rotation(fsmwire.RotateSubRotateDEK, 3, wrapped(3)))
		if mode == "malformed-journal" {
			writeSnapshotRuntimeControl(t, c.kvFSM, replicatedPinStateKey, []byte("{"), 10)
			return nil
		}
		c.SetApplyIndex(10)
		require.Nil(t, c.Apply(EncodeMigrationVersionIdentityActivation()))
		return nil
	}, func() error {
		require.False(t, keys.Has(3))
		require.NotEqual(t, "malformed-journal", mode, "an invalid encrypted journal must reject before WAL publication")
		switch mode {
		case "success":
			cache.SetBeforeEncryptionChange(func() func() {
				// The live keystore has the DEK but its write gates still
				// describe the predecessor until this refresh completes.
				_, readErr := st.GetAt(t.Context(), []byte("probe"), 20)
				require.ErrorContains(t, readErr, "installing selected snapshot encryption")
				writeErr := st.PutAt(t.Context(), []byte("probe"), []byte("value"), 20, 0)
				require.ErrorContains(t, writeErr, "installing selected snapshot encryption")
				publicationChecked = true
				return func() {}
			})
		case "crash":
			os.Exit(42)
		case "wal-error":
			return walErr
		case "publish-error":
			// A concurrent epoch bump invalidates the publisher's baseline.
			_, err := encryption.BumpLocalEpoch(sidecar, 1)
			require.NoError(t, err)
		}
		return nil
	})
	if mode == "malformed-journal" {
		checkRejectedRotatedJournal(t, err, st, dir, sidecar, keys)
		return
	}
	if mode == "success" {
		require.NoError(t, err)
		require.True(t, publicationChecked)
		verifyRotatedPolicy(t, st)
		return
	}
	if mode == "wal-error" {
		require.ErrorIs(t, err, walErr)
	} else {
		require.ErrorContains(t, err, "sidecar changed")
	}
	require.False(t, keys.Has(3))
	require.Error(t, st.PutAt(t.Context(), []byte("unselected"), []byte("write"), 20, 0))
	_, err = st.GetAt(t.Context(), []byte("unselected"), 20)
	require.Error(t, err)
}

func checkRejectedRotatedJournal(t *testing.T, err error, st store.MVCCStore, dir, sidecar string, keys *encryption.Keystore) {
	t.Helper()
	require.ErrorContains(t, err, "validate received snapshot suffix: restore replicated backup pins: decode replicated backup pins")
	require.False(t, keys.Has(3))
	require.NoFileExists(t, filepath.Join(dir, "fsm.db", atomicdir.SnapshotGenerationFile))
	sc, err := encryption.ReadSidecar(sidecar)
	require.NoError(t, err)
	require.EqualValues(t, 1, sc.Active.Storage)
	_, err = st.GetAt(t.Context(), replicatedPinStateKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func rotatedPolicyNonceGrant(t *testing.T, a store.MVCCActivation) store.PebbleStoreOption {
	t.Helper()
	keys := encryption.NewKeystore()
	dek := bytes.Repeat([]byte{3}, encryption.KeySize)
	require.NoError(t, keys.Set(3, dek))
	target := encryption.MVCCResealTarget{Group: a.Group, Replica: 1, Lineage: a.Lineage, Purpose: encryption.MVCCResealRestore}
	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	g := encryption.MVCCResealGrant{Fingerprint: sha256.Sum256(dek), Ledger: [16]byte{1}, Writer: 7, Target: target}
	msg, err := g.SigningBytes()
	require.NoError(t, err)
	g.Signature = ed25519.Sign(priv, msg)
	dir, ledgerKey := t.TempDir(), [32]byte{1}
	require.NoError(t, encryption.ProvisionMVCCResealLedger(dir, ledgerKey, pub, keys, 3, g, target))
	return store.WithMVCCSnapshotTailResealEpochProvider(func(_ context.Context, _ store.MVCCActivation, _ *encryption.Cipher, id uint32) (*encryption.MVCCResealReservation, error) {
		return encryption.ReserveMVCCResealEpoch(dir, ledgerKey, pub, keys, id, g, target)
	})
}

func reopenRotatedPolicy(t *testing.T, dir string, pending bool) {
	t.Helper()
	dbDir := filepath.Join(dir, "fsm.db")
	wrapper, err := kek.NewFileWrapper(filepath.Join(dir, "kek"))
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(dbDir, atomicdir.SnapshotGenerationFile))
	require.NoError(t, err)
	var prepared encryption.PreparedSnapshotEncryption
	require.NoError(t, json.Unmarshal(raw, &prepared))
	sidecar := filepath.Join(dir, "keys.json")
	var predecessorEpoch uint16
	if pending {
		before, err := os.ReadFile(sidecar)
		require.NoError(t, err)
		predecessor, err := encryption.ReadSidecar(sidecar)
		require.NoError(t, err)
		require.EqualValues(t, 1, predecessor.Active.Storage)
		predecessorEpoch = predecessor.Keys["1"].LocalEpoch
		oldKeys := encryption.NewKeystore()
		require.NoError(t, encryption.HydrateKeystoreFromSidecar(oldKeys, wrapper, predecessor))
		oldCipher, err := encryption.NewCipher(oldKeys)
		require.NoError(t, err)
		st, err := store.NewPebbleStore(dbDir, store.WithRecoveryDecryption(oldCipher))
		require.ErrorIs(t, err, encryption.ErrUnknownKeyID)
		require.Nil(t, st)
		denied := errors.New("WAL selection unverified")
		require.ErrorIs(t, prepared.Recover(sidecar, wrapper, 8, 10, func() error { return denied }), denied)
		after, err := os.ReadFile(sidecar)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
	// The engine tests authenticate the stamp and select the WAL. Here
	// exercise the selected stamp's recovery and the actual Pebble reopen.
	require.NoError(t, prepared.Recover(sidecar, wrapper, 8, 10, func() error { return nil }))
	sc, err := encryption.ReadSidecar(sidecar)
	require.NoError(t, err)
	require.EqualValues(t, 3, sc.Active.Storage)
	require.GreaterOrEqual(t, sc.Keys["1"].LocalEpoch, predecessorEpoch)
	keys := encryption.NewKeystore()
	require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, wrapper, sc))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	st, err := store.NewPebbleStore(dbDir, store.WithRecoveryDecryption(cipher))
	require.NoError(t, err)
	defer st.Close()
	verifyRotatedPolicy(t, st)
}

func verifyRotatedPolicy(t *testing.T, st store.MVCCStore) {
	t.Helper()
	policy := guardedNewPolicy()
	key, err := BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	body, err := metadata.ReadRaftControlMetadata(t.Context(), key)
	require.NoError(t, err)
	policy.Version = raftbootstrap.PolicyAdoptionVersion
	want, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.Equal(t, want, body)
}
