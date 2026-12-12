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
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

const rotationCrashDir = "ELASTICKV_TEST_ROTATED_POLICY_DIR"

func TestSnapshotTailRaftWrapperPublication(t *testing.T) {
	for _, tc := range []struct {
		name    string
		changed bool
		rotate  bool
	}{
		{name: "unchanged"},
		{name: "unchanged with concurrent rotation", rotate: true},
		{name: "rotated candidate", changed: true},
		{name: "rotated candidate with concurrent rotation", changed: true, rotate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSnapshotRaftWrapperPublication(t, tc.changed, tc.rotate)
		})
	}
}

func checkSnapshotRaftWrapperPublication(t *testing.T, changed, rotate bool) {
	t.Helper()
	f := newSnapshotRuntimeTestFSM(t)
	registry, err := store.WriterRegistryFor(f.store)
	require.NoError(t, err)
	otherRegistry, err := store.WriterRegistryFor(newSnapshotRuntimeTestFSM(t).store)
	require.NoError(t, err)
	kekWrapper, err := kek.NewFileWrapper(encryptiontest.WriteKEKFile(t))
	require.NoError(t, err)
	wrapped := func(id byte) []byte {
		key, err := kekWrapper.Wrap(bytes.Repeat([]byte{id}, encryption.KeySize))
		require.NoError(t, err)
		return key
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	keys, cache := encryption.NewKeystore(), encryption.NewStateCache()
	var installed, prepared uint32
	var receipt, published bool
	var rotationDone chan error
	var candidate *encryptedSnapshotCandidate
	shared := []encryption.ApplierOption{
		encryption.WithKEK(kekWrapper), encryption.WithKeystore(keys), encryption.WithStateCache(cache),
		encryption.WithSidecarPath(path), encryption.WithRaftCutoverWrapInstaller(func(_ uint64, id uint32) error {
			installed = id
			return nil
		}),
	}
	other, err := encryption.NewApplier(otherRegistry, shared...)
	require.NoError(t, err)
	live, err := encryption.NewApplier(registry, append(shared, encryption.WithSnapshotRaftWrapPreparer(1, 0,
		func(_ uint64, id uint32, registered bool) (func(), error) {
			require.True(t, registered)
			index, present, err := candidate.LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, present)
			require.EqualValues(t, 3, index, "prepare the wrapper at the completed tail")
			prepared = id
			return func() {
				require.True(t, receipt)
				installed, published = id, true
			}, nil
		}))...)
	require.NoError(t, err)
	f.encryption = live
	f.cutoverSource = &staticCutoverSource{v: 2}
	require.NoError(t, live.ApplyBootstrap(1, fsmwire.BootstrapPayload{
		StorageDEKID: 1, WrappedStorage: wrapped(1), RaftDEKID: 2, WrappedRaft: wrapped(2),
	}))
	require.NoError(t, live.ApplyRotation(2, fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: 2,
		ProposerRegistration: fsmwire.RegistrationPayload{DEKID: 2, FullNodeID: 1},
	}))
	require.NoError(t, f.captureEncryptionCheckpoint(2))
	image := jointRecoverySnapshot(t, f)
	oldJournal := f.replicatedPins
	rotation := func(id uint32, key []byte) fsmwire.RotationPayload {
		return fsmwire.RotationPayload{SubTag: fsmwire.RotateSubRotateDEK, Purpose: fsmwire.PurposeRaft, DEKID: id,
			Wrapped: key, ProposerRegistration: fsmwire.RegistrationPayload{DEKID: id, FullNodeID: 1}}
	}
	otherRotation := rotation(4, wrapped(4))
	err = f.RestoreRaftSnapshotGenerationTail(bytes.NewReader(image), 2, 3, []byte("selected"), func(sm raftengine.StateMachine) error {
		var ok bool
		candidate, ok = sm.(*encryptedSnapshotCandidate)
		require.True(t, ok)
		if changed {
			candidate.SetApplyIndex(3)
			payload := fsmwire.EncodeRotation(rotation(3, wrapped(3)))
			require.Nil(t, candidate.Apply(append([]byte{fsmwire.OpRotation}, payload...)))
		}
		return nil
	}, func() error {
		require.NotZero(t, prepared)
		require.False(t, published)
		if rotate {
			// A second shard cannot mutate the live baseline until the
			// selected generation has been published and the reservation ends.
			rotationDone = make(chan error, 1)
			go func() { rotationDone <- other.ApplyRotation(4, otherRotation) }()
		}
		receipt = true
		return nil
	})
	if rotate {
		require.NoError(t, <-rotationDone)
		require.NoError(t, err)
		require.True(t, published)
		require.EqualValues(t, 4, installed)
		require.NotSame(t, oldJournal, f.replicatedPins)
	} else {
		require.NoError(t, err)
		require.True(t, published)
		require.Equal(t, prepared, installed)
		require.NotSame(t, oldJournal, f.replicatedPins)
	}
	sc, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.Equal(t, installed, sc.Active.Raft)
	id, active := cache.ActiveRaftKeyID()
	require.True(t, active)
	require.Equal(t, installed, id)
	require.True(t, keys.Has(installed))
	require.Equal(t, changed, keys.Has(3))
}

// Replay the cutover on a second shard. Its installer runs after the sidecar
// write, while ApplyRotation still owns the process-wide mutation lock.
func TestSnapshotTailWaitsForRotationBeforeStoreLocks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		rotationIndex uint64
	}{
		{"same checkpoint", 2},
		{"advanced checkpoint", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "fsm.db")
			st, err := store.NewPebbleStore(dir)
			require.NoError(t, err)
			defer st.Close()
			f := newKVFSMWithHLC(st, NewHLC())
			registry, err := store.WriterRegistryFor(st)
			require.NoError(t, err)
			wrapper, err := kek.NewFileWrapper(encryptiontest.WriteKEKFile(t))
			require.NoError(t, err)
			opts := []encryption.ApplierOption{encryption.WithSidecarPath(filepath.Join(t.TempDir(), "keys.json")),
				encryption.WithKEK(wrapper), encryption.WithStateCache(encryption.NewStateCache()), encryption.WithKeystore(encryption.NewKeystore())}
			live, err := encryption.NewApplier(registry, opts...)
			require.NoError(t, err)
			f.encryption = live
			f.cutoverSource = &staticCutoverSource{v: 2}
			storageKey, err := wrapper.Wrap(bytes.Repeat([]byte{1}, encryption.KeySize))
			require.NoError(t, err)
			raftKey, err := wrapper.Wrap(bytes.Repeat([]byte{2}, encryption.KeySize))
			require.NoError(t, err)
			require.NoError(t, live.ApplyBootstrap(1, fsmwire.BootstrapPayload{
				StorageDEKID: 1, WrappedStorage: storageKey, RaftDEKID: 2, WrappedRaft: raftKey,
			}))
			cutover := fsmwire.RotationPayload{SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: 2,
				ProposerRegistration: fsmwire.RegistrationPayload{DEKID: 2, FullNodeID: 1}}
			require.NoError(t, live.ApplyRotation(2, cutover))
			require.NoError(t, f.captureEncryptionCheckpoint(2))
			image := jointRecoverySnapshot(t, f)
			before, err := os.Stat(dir)
			require.NoError(t, err)

			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			otherRegistry, err := store.WriterRegistryFor(newSnapshotRuntimeTestFSM(t).store)
			require.NoError(t, err)
			other, err := encryption.NewApplier(otherRegistry, append(opts, encryption.WithRaftCutoverWrapInstaller(func(uint64, uint32) error {
				close(entered)
				<-resume
				return nil
			}))...)
			require.NoError(t, err)
			rotated := make(chan error, 1)
			go func() { rotated <- other.ApplyRotation(tc.rotationIndex, cutover) }()
			select {
			case <-entered:
			case err := <-rotated:
				t.Fatalf("rotation exited before installer: %v", err)
			}

			restored := make(chan error, 1)
			receipts := 0
			go func() {
				restored <- f.RestoreRaftSnapshotGenerationTail(bytes.NewReader(image), 2, 2, []byte("selected"),
					func(raftengine.StateMachine) error { return nil }, func() error { receipts++; return nil })
			}()
			waitForSnapshotGenerationGuard(t)
			// A rotation needing the target registry can still read Pebble.
			_, _, err = registry.GetRegistryRow(encryption.RegistryKey(2, 1))
			require.NoError(t, err)
			release()
			require.NoError(t, <-rotated)
			err = <-restored
			if tc.rotationIndex == 2 {
				require.NoError(t, err)
				require.Equal(t, 1, receipts)
			} else {
				require.ErrorContains(t, err, "checkpoint is outside the accepted snapshot range")
				require.Zero(t, receipts)
			}
			after, err := os.Stat(dir)
			require.NoError(t, err)
			require.Equal(t, receipts == 0, os.SameFile(before, after))
		})
	}
}

func waitForSnapshotGenerationGuard(t *testing.T) {
	t.Helper()
	// Observe the actual mutex wait. A goroutine-start signal alone could
	// release the rotation before restore ever attempts to acquire its guard.
	require.Eventually(t, func() bool {
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			return false
		}
		for stack := range strings.SplitSeq(stacks.String(), "\n\n") {
			if strings.Contains(stack, "(*Applier).LockSnapshotGeneration(") &&
				strings.Contains(stack, "(*kvFSM).RestoreRaftSnapshotGenerationTail(") && strings.Contains(stack, "[sync.Mutex.Lock") {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)
}

func TestSnapshotTailRotatedPolicy(t *testing.T) {
	if dir := os.Getenv(rotationCrashDir); dir != "" {
		restoreRotatedPolicy(t, dir, "crash")
		t.Fatal("missed crash point")
	}
	for _, mode := range []string{"success", "wal-error", "publish-error", "sidecar-io", "malformed-journal", "malformed-writer", "wrapper-error", "crash"} {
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
			if rejectSnapshotWriter(mode) {
				reopenPredecessorPolicy(t, dir)
			} else if mode != "malformed-journal" {
				reopenRotatedPolicy(t, dir, mode != "success" && mode != "sidecar-dir-sync")
			}
		})
	}
}

func rejectSnapshotWriter(mode string) bool {
	return mode == "malformed-writer" || mode == "wrapper-error"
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
	applier, err := encryption.NewApplier(reg, encryption.WithKEK(wrapper), encryption.WithKeystore(keys), encryption.WithStateCache(cache), encryption.WithSidecarPath(sidecar),
		encryption.WithSnapshotRaftWrapPreparer(1, 0, func(uint64, uint32, bool) (func(), error) {
			require.Equal(t, "wrapper-error", mode)
			return nil, errors.New("injected wrapper construction failure")
		}))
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
	beforeSidecar, err := os.ReadFile(sidecar)
	require.NoError(t, err)
	cache.MarkRegistered(1)
	predecessorGeneration := cache.RegistrationGeneration()
	beforeIndex := cache.SidecarRaftAppliedIndex()
	beforeJournal := f.replicatedPins
	predecessor, err := os.Stat(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	walReceipts := 0
	err = f.RestoreRaftSnapshotGenerationTail(&image, 8, 10, []byte("initial"), func(sm raftengine.StateMachine) error {
		c, ok := sm.(*encryptedSnapshotCandidate)
		require.True(t, ok)
		c.BindSnapshotCandidateEncryption(func(p *encryption.PreparedSnapshotEncryption) ([]byte, error) { return json.Marshal(p) })
		apply(c.kvFSM, 9, fsmwire.OpRotation, rotation(fsmwire.RotateSubRotateDEK, 3, wrapped(3)))
		finishRotatedPolicyCandidate(t, c, mode)
		return nil
	}, func() error {
		walReceipts++
		require.False(t, cache.Registered())
		require.Greater(t, cache.RegistrationGeneration(), predecessorGeneration)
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
		case "sidecar-io":
			// The writer removes a stale temp file before opening its own.
			require.NoError(t, os.MkdirAll(filepath.Join(sidecar+".tmp", "blocker"), 0700))
		}
		return nil
	})
	if rejectSnapshotWriter(mode) {
		checkRejectedSnapshotWriter(t, mode, err, sidecar, beforeSidecar, keys, cache, beforeIndex)
		require.Zero(t, walReceipts)
		require.True(t, cache.Registered())
		require.Equal(t, predecessorGeneration, cache.RegistrationGeneration())
		canonical, err := os.Stat(filepath.Join(dir, "fsm.db"))
		require.NoError(t, err)
		require.True(t, os.SameFile(predecessor, canonical), "canonical FSM directory was exchanged")
		require.NoDirExists(t, filepath.Join(dir, atomicdir.SnapshotGenerationSwapDir))
		require.Same(t, beforeJournal, f.replicatedPins)
		return
	}
	if mode == "malformed-journal" {
		checkRejectedRotatedJournal(t, err, st, dir, sidecar, keys)
		return
	}
	if mode == "success" {
		require.NoError(t, err)
		require.True(t, publicationChecked)
		verifySnapshotPolicy(t, st, raftbootstrap.PolicyAdoptionVersion)
		return
	}
	checkRotatedPublicationFailure(t, err, walErr, mode, sidecar, keys, st)
	require.False(t, cache.MarkRegisteredAtGeneration(1, predecessorGeneration))
	require.False(t, cache.Registered())
	require.Same(t, beforeJournal, f.replicatedPins)
	require.Equal(t, beforeIndex, cache.SidecarRaftAppliedIndex())
}

func checkRotatedPublicationFailure(t *testing.T, err, walErr error, mode, sidecar string, keys *encryption.Keystore, st store.MVCCStore) {
	t.Helper()
	switch mode {
	case "wal-error":
		require.ErrorIs(t, err, walErr)
	case "sidecar-io":
		require.ErrorContains(t, err, "write received snapshot sidecar")
		require.NoError(t, os.Remove(filepath.Join(sidecar+".tmp", "blocker")))
	default:
		require.ErrorContains(t, err, "sidecar changed")
	}
	require.False(t, keys.Has(3))
	require.ErrorContains(t, st.PutAt(t.Context(), []byte("unselected"), []byte("write"), 20, 0), "requires recovery")
	_, err = st.GetAt(t.Context(), []byte("unselected"), 20)
	require.ErrorContains(t, err, "requires recovery")
}

func finishRotatedPolicyCandidate(t *testing.T, c *encryptedSnapshotCandidate, mode string) {
	t.Helper()
	if rejectSnapshotWriter(mode) {
		c.SetApplyIndex(10)
		payload := fsmwire.EncodeRotation(fsmwire.RotationPayload{
			SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: 2,
			ProposerRegistration: fsmwire.RegistrationPayload{DEKID: 2, FullNodeID: 1},
		})
		require.Nil(t, c.Apply(append([]byte{fsmwire.OpRotation}, payload...)))
		if mode == "malformed-writer" {
			selected, err := store.WriterRegistryFor(c.store)
			require.NoError(t, err)
			require.NoError(t, selected.SetRegistryRow(encryption.RegistryKey(2, 1), []byte("bad")))
		}
		return
	}
	if mode == "malformed-journal" {
		writeSnapshotRuntimeControl(t, c.kvFSM, replicatedPinStateKey, []byte("{"), 10)
		return
	}
	c.SetApplyIndex(10)
	require.Nil(t, c.Apply(EncodeMigrationVersionIdentityActivation()))
}

func checkRejectedSnapshotWriter(t *testing.T, mode string, err error, sidecar string, before []byte,
	keys *encryption.Keystore, cache *encryption.StateCache, beforeIndex uint64,
) {
	t.Helper()
	if mode == "malformed-writer" {
		require.ErrorIs(t, err, encryption.ErrRegistryValueMalformed)
	} else {
		require.ErrorContains(t, err, "injected wrapper construction failure")
	}
	after, err := os.ReadFile(sidecar)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, []uint32{1, 2}, keys.IDs())
	require.Equal(t, beforeIndex, cache.SidecarRaftAppliedIndex())
	id, active := cache.ActiveStorageKeyID()
	require.True(t, active)
	require.EqualValues(t, 1, id)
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

func reopenPredecessorPolicy(t *testing.T, dir string) {
	t.Helper()
	dbDir := filepath.Join(dir, "fsm.db")
	require.NoFileExists(t, filepath.Join(dbDir, atomicdir.SnapshotGenerationFile))
	wrapper, err := kek.NewFileWrapper(filepath.Join(dir, "kek"))
	require.NoError(t, err)
	sc, err := encryption.ReadSidecar(filepath.Join(dir, "keys.json"))
	require.NoError(t, err)
	keys := encryption.NewKeystore()
	require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, wrapper, sc))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	st, err := store.NewPebbleStore(dbDir, store.WithRecoveryDecryption(cipher))
	require.NoError(t, err)
	defer st.Close()
	index, present, err := readFSMAppliedIndex(st)
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 8, index)
	verifySnapshotPolicy(t, st, guardedNewPolicy().Version)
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
	verifySnapshotPolicy(t, st, raftbootstrap.PolicyAdoptionVersion)
}

func verifySnapshotPolicy(t *testing.T, st store.MVCCStore, version uint32) {
	t.Helper()
	policy := guardedNewPolicy()
	key, err := BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	body, err := metadata.ReadRaftControlMetadata(t.Context(), key)
	require.NoError(t, err)
	policy.Version = version
	want, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.Equal(t, want, body)
}
