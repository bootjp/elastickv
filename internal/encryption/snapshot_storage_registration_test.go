package encryption_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestSnapshotExchangeFencesSecondaryStorage(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		selected, failSync, abort bool
	}{
		{"sidecar directory sync failure", false, true, false},
		{"sidecar directory sync failure with selected writer", true, true, false},
		{"publish without writer", false, false, false},
		{"publish with writer", true, false, false},
		{"abort with writer", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSnapshotStorageRegistration(t, tc.selected, tc.failSync, tc.abort)
		})
	}
}

func checkSnapshotStorageRegistration(t *testing.T, selected, failSync, abort bool) {
	t.Helper()
	const key, node, epoch = 1, 7, 2
	cache, keys := encryption.NewStateCache(), encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	target, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	defer target.Close()
	secondary, err := store.NewPebbleStore(t.TempDir(),
		store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(node, epoch), cache.ActiveStorageKeyID),
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive), store.WithStorageRegistrationGate(cache.Registered), store.WithSnapshotWriteFence(cache))
	require.NoError(t, err)
	defer secondary.Close()
	put := func(ts uint64) error {
		return secondary.PutAt(t.Context(), []byte("secondary"), []byte("value"), ts, 0)
	}
	registry, err := store.WriterRegistryFor(target)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "keys.json")
	opts := []encryption.ApplierOption{encryption.WithStateCache(cache), encryption.WithKeystore(keys),
		encryption.WithKEK(&fakeKEK{}), encryption.WithSidecarPath(path), encryption.WithLocalEpoch(epoch),
		encryption.WithSnapshotRaftWrapPreparer(node, epoch, nil)}
	if failSync {
		opts = append(opts, encryption.WithSnapshotDirectorySync(func(dir string) error {
			return &os.PathError{Op: "fsync", Path: dir, Err: syscall.EIO}
		}))
	}
	live, err := encryption.NewApplier(registry, opts...)
	require.NoError(t, err)
	fsm := kv.NewKvFSMWithHLC(target, kv.NewHLC(), kv.WithEncryption(live))
	apply := func(sm raftengine.StateMachine, index uint64, op byte, payload []byte) {
		testutil.RequireType[raftengine.ApplyIndexAware](t, sm).SetApplyIndex(index)
		require.Nil(t, sm.Apply(append([]byte{op}, payload...)))
	}
	apply(fsm, 1, fsmwire.OpBootstrap, fsmwire.EncodeBootstrap(fsmwire.BootstrapPayload{
		StorageDEKID: key, WrappedStorage: []byte("storage"), RaftDEKID: 2, WrappedRaft: []byte("raft")}))
	writer := fsmwire.RegistrationPayload{DEKID: key, FullNodeID: node, LocalEpoch: epoch}
	proposer := writer
	if !selected {
		proposer.FullNodeID++
	}
	apply(fsm, 2, fsmwire.OpRotation, fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableStorageEnvelope, Purpose: fsmwire.PurposeStorage, DEKID: key, ProposerRegistration: proposer}))
	snap, err := fsm.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	// This registration exists in the predecessor, independently of whether
	// the received snapshot contains it. Delay completion until after restore.
	if !selected {
		require.NoError(t, live.ApplyRegistration(writer))
	}
	old := cache.RegistrationGeneration()
	registered, err := encryption.WriterRegisteredAtEpoch(registry, key, node, epoch)
	require.NoError(t, err)
	require.True(t, registered)
	cache.MarkRegistered(key)
	require.NoError(t, put(1))
	restorer := testutil.RequireType[raftengine.PendingSnapshotTailRestorer](t, fsm)
	owner, err := restorer.RestorePendingRaftSnapshotGenerationTail(&image, 2, 3, []byte("selected"), func(candidate raftengine.StateMachine) error {
		apply(candidate, 3, fsmwire.OpRotation, fsmwire.EncodeRotation(fsmwire.RotationPayload{
			SubTag: fsmwire.RotateSubRotateDEK, Purpose: fsmwire.PurposeRaft, DEKID: 3, Wrapped: []byte("new raft"),
			ProposerRegistration: fsmwire.RegistrationPayload{DEKID: 3, FullNodeID: node, LocalEpoch: epoch}}))
		require.True(t, cache.Registered())
		require.Equal(t, old, cache.RegistrationGeneration())
		return nil
	}, func() error {
		require.Greater(t, cache.RegistrationGeneration(), old)
		require.False(t, cache.Registered())
		require.ErrorIs(t, put(2), store.ErrWriterNotRegistered)
		return nil
	})
	if failSync {
		require.ErrorIs(t, err, syscall.EIO)
		require.EqualValues(t, 2, cache.SidecarRaftAppliedIndex())
		require.False(t, cache.MarkRegisteredAtGeneration(key, cache.RegistrationGeneration()))
		require.ErrorContains(t, target.PutAt(t.Context(), []byte("default"), []byte("value"), 3, 0), "requires recovery")
	} else {
		require.NoError(t, err)
		defer owner.Abort()
		require.EqualValues(t, 3, cache.SidecarRaftAppliedIndex())
		require.ErrorIs(t, put(2), store.ErrWriterNotRegistered, "pending owner with no publication callback")
		if abort {
			require.NoError(t, owner.Abort())
		}
		owner.Publish()
	}
	visible, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.EqualValues(t, 3, visible.Active.Raft, "the changed sidecar was renamed")
	require.Equal(t, !failSync, keys.Has(3))
	require.False(t, cache.MarkRegisteredAtGeneration(key, old))
	authorized := selected && !failSync && !abort
	require.Equal(t, authorized, cache.Registered())
	if authorized {
		require.NoError(t, put(3))
	} else {
		require.ErrorIs(t, put(3), store.ErrWriterNotRegistered)
	}
}

type snapshotNonceCounter struct {
	store.NonceFactory
	calls int
}

func (n *snapshotNonceCounter) Next() ([encryption.NonceSize]byte, error) {
	n.calls++
	return n.NonceFactory.Next()
}

func TestSnapshotExchangeFirstStorageCutoverWithActiveRaftWrap(t *testing.T) {
	for _, tc := range []struct {
		name                                         string
		walFailure, syncFailure, storageRow, raftRow bool
	}{
		{name: "WAL receipt fails", walFailure: true},
		{name: "sidecar rename succeeds and directory sync fails", syncFailure: true, storageRow: true, raftRow: true},
		{name: "only selected storage writer", storageRow: true},
		{name: "only selected Raft writer", raftRow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFirstStorageCutover(t, tc.walFailure, tc.syncFailure, tc.storageRow, tc.raftRow)
		})
	}
}

func checkFirstStorageCutover(t *testing.T, walFailure, syncFailure, storageRow, raftRow bool) {
	t.Helper()
	const storageKey, raftKey = 1, 2
	keys := encryption.NewKeystore()
	path := filepath.Join(t.TempDir(), "keys.json")
	kek := &fakeKEK{}
	w, err := encryptionwiring.BuildWriteWiring(true, "n1", path, kek, keys, nil, nil)
	require.NoError(t, err)
	storageNonce := &snapshotNonceCounter{NonceFactory: w.NonceFactory}
	raftNonce := &snapshotNonceCounter{NonceFactory: w.RaftNonceFactory}
	w.NonceFactory, w.RaftEnvelope.NonceFactory = storageNonce, raftNonce
	open := func(path string) store.MVCCStore {
		st, err := store.NewPebbleStore(path, w.PebbleOptions()...)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		return st
	}
	target := open(filepath.Join(t.TempDir(), "fsm.db"))
	secondaryDir := t.TempDir()
	secondary, err := store.NewPebbleStore(secondaryDir, w.PebbleOptions()...)
	require.NoError(t, err)
	defer func() { require.NoError(t, secondary.Close()) }()
	put := func(ts uint64) error {
		return secondary.PutAt(t.Context(), []byte("secondary"), []byte("value"), ts, 0)
	}
	require.NoError(t, put(1), "cleartext before bootstrap")
	registry, err := store.WriterRegistryFor(target)
	require.NoError(t, err)
	opts := encryptionwiring.ApplierOptionsFor(kek, keys, path, w)
	if syncFailure {
		opts = append(opts, encryption.WithSnapshotDirectorySync(func(string) error { return syscall.EIO }))
	}
	live, err := encryption.NewApplier(registry, opts...)
	require.NoError(t, err)
	group := &kv.ShardGroup{Store: target}
	w.AttachRaftEnvelopeGroup(1, group)
	fsm := kv.NewKvFSMWithHLC(target, kv.NewHLC(), kv.WithEncryption(live), kv.WithCutoverSource(w.RaftEnvelope))
	apply := func(sm raftengine.StateMachine, index uint64, op byte, data []byte) {
		testutil.RequireType[raftengine.ApplyIndexAware](t, sm).SetApplyIndex(index)
		require.Nil(t, sm.Apply(append([]byte{op}, data...)))
	}
	apply(fsm, 1, fsmwire.OpBootstrap, fsmwire.EncodeBootstrap(fsmwire.BootstrapPayload{
		StorageDEKID: storageKey, WrappedStorage: []byte("storage"), RaftDEKID: raftKey, WrappedRaft: []byte("raft")}))
	node := w.RaftEnvelope.FullNodeID
	writer := func(key uint32, local bool) fsmwire.RegistrationPayload {
		id := node
		if !local {
			id++
		}
		return fsmwire.RegistrationPayload{DEKID: key, FullNodeID: id}
	}
	apply(fsm, 2, fsmwire.OpRotation, fsmwire.EncodeRotation(fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: raftKey, ProposerRegistration: writer(raftKey, raftRow)}))
	snap, err := fsm.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, live.ApplyRegistration(writer(raftKey, true)))
	gate := w.RaftRegistration
	gate.MarkRegistered(raftKey, w.RaftEpoch)
	old := gate.Generation()
	oldWrap := group.RaftPayloadWrap()
	_, err = oldWrap([]byte("before exchange"))
	require.NoError(t, err)
	require.NoError(t, put(2), "cleartext before storage cutover")
	require.Zero(t, storageNonce.calls)

	// Both ordinary proposals and the self-registration exception must reject
	// before Next, even if the delayed predecessor ACK arrives at this point.
	checkFenced := func() {
		require.True(t, w.Cache.SnapshotWritesFenced())
		require.False(t, gate.MarkRegisteredAtGeneration(raftKey, w.RaftEpoch, old))
		require.False(t, gate.MarkRegisteredAtGeneration(raftKey, w.RaftEpoch, gate.Generation()))
		gate.MarkRegistered(raftKey, w.RaftEpoch)
		require.False(t, gate.Registered(raftKey, w.RaftEpoch))
		for _, payload := range [][]byte{[]byte("proposal"), encryptionwiring.RegistrationEntry(raftKey, node, w.RaftEpoch)} {
			_, err := oldWrap(payload)
			require.ErrorIs(t, err, store.ErrWriterNotRegistered)
		}
		require.ErrorIs(t, put(3), store.ErrWriterNotRegistered)
		key := []byte("secondary")
		require.ErrorIs(t, secondary.DeleteAt(t.Context(), key, 3), store.ErrWriterNotRegistered)
		require.ErrorIs(t, secondary.DeletePrefixAt(t.Context(), key, nil, 3), store.ErrWriterNotRegistered)
		require.ErrorIs(t, secondary.ExpireAt(t.Context(), key, 10, 3), store.ErrWriterNotRegistered)
		_, err := secondary.ImportVersions(t.Context(), store.ImportVersionsOptions{})
		require.ErrorIs(t, err, store.ErrWriterNotRegistered)
		require.Equal(t, 1, raftNonce.calls)
		require.Zero(t, storageNonce.calls)
	}
	walErr := errors.New("failed WAL receipt")
	applied := make(chan error, 1)
	indexed := stageIndexedApplyBeforeRestore(t, target)
	restorer := testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, fsm)
	err = restorer.RestoreRaftSnapshotGenerationTail(&image, 2, 3, []byte("selected"), func(sm raftengine.StateMachine) error {
		apply(sm, 3, fsmwire.OpRotation, fsmwire.EncodeRotation(fsmwire.RotationPayload{
			SubTag: fsmwire.RotateSubEnableStorageEnvelope, Purpose: fsmwire.PurposeStorage, DEKID: storageKey, ProposerRegistration: writer(storageKey, storageRow)}))
		require.Equal(t, old, gate.Generation())
		require.False(t, w.Cache.StorageEnvelopeActive())
		return nil
	}, func() error {
		require.Greater(t, gate.Generation(), old)
		checkFenced()
		muts := []*store.KVPairMutation{{Key: []byte("replicated"), Value: []byte("applied")}}
		require.ErrorIs(t, secondary.ApplyMutations(t.Context(), muts, nil, 2, 3), store.ErrWriterNotRegistered)
		go func() { applied <- applyCutoverMutation(t, secondary, "replicated", 3) }()
		if walFailure {
			return walErr
		}
		return nil
	})
	require.NoError(t, <-indexed, "staged predecessor batch must commit before the storage-key exchange")
	visible, readErr := encryption.ReadSidecar(path)
	require.NoError(t, readErr)
	require.Equal(t, !walFailure, visible.StorageEnvelopeActive)
	if walFailure || syncFailure {
		require.ErrorContains(t, <-applied, "storage encryption requires recovery")
		if walFailure {
			require.ErrorIs(t, err, walErr)
		} else {
			require.ErrorIs(t, err, syscall.EIO)
		}
		checkFenced()
		require.False(t, w.Cache.StorageEnvelopeActive())
		secondary = checkFailedStorageApply(t, secondary, secondaryDir, path, kek, syncFailure)
		require.Zero(t, storageNonce.calls)
		return
	}
	require.NoError(t, err)
	require.NoError(t, <-applied)
	require.Equal(t, 1, storageNonce.calls, "replicated apply resumed with the selected envelope")
	require.True(t, w.Cache.StorageEnvelopeActive())
	require.False(t, w.Cache.SnapshotWritesFenced())
	require.False(t, gate.MarkRegisteredAtGeneration(raftKey, w.RaftEpoch, old))
	gate.MarkRegistered(raftKey, w.RaftEpoch) // an unversioned completion cannot supersede the selected rows
	require.Equal(t, raftRow, gate.Registered(raftKey, w.RaftEpoch))
	_, err = group.RaftPayloadWrap()([]byte("after publication"))
	if raftRow {
		require.NoError(t, err)
		require.Equal(t, 2, raftNonce.calls)
	} else {
		require.ErrorIs(t, err, store.ErrWriterNotRegistered)
		require.Equal(t, 1, raftNonce.calls)
	}
	if storageRow {
		require.NoError(t, put(4))
		require.Equal(t, 2, storageNonce.calls)
	} else {
		require.ErrorIs(t, put(4), store.ErrWriterNotRegistered)
		require.Equal(t, 1, storageNonce.calls)
	}
}

// Keep the predecessor key pinned until the restoring goroutine is actually
// waiting for this indexed batch. A goroutine-start signal would also allow
// the entire commit to finish before restore acquires any locks.
func stageIndexedApplyBeforeRestore(t *testing.T, target store.MVCCStore) <-chan error {
	t.Helper()
	entry := testutil.RequireType[store.RaftEntryApplier](t, target)
	staged := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- entry.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
			muts := []*store.KVPairMutation{{Key: []byte("predecessor"), Value: []byte("value")}}
			if err := target.ApplyMutationsRaftAt(ctx, muts, nil, 1, 2, 2); err != nil {
				return err
			}
			close(staged)
			return waitForRestoreToDrainApply()
		})
	}()
	select {
	case <-staged:
	case err := <-done:
		t.Fatalf("indexed apply exited before staging: %v", err)
	}
	return done
}

func waitForRestoreToDrainApply() error {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			return err
		}
		for stack := range strings.SplitSeq(stacks.String(), "\n\n") {
			if strings.Contains(stack, "(*pebbleStore).restoreSnapshotWithCommit(") && strings.Contains(stack, "[sync.Mutex.Lock") {
				return nil
			}
		}
		time.Sleep(time.Millisecond)
	}
	return errors.New("restore did not wait for the staged apply before taking DB ownership")
}

func applyCutoverMutation(t *testing.T, st store.MVCCStore, key string, ts uint64) error {
	t.Helper()
	return testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), ts, func(ctx context.Context) error {
		return st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{{Key: []byte(key), Value: []byte("applied")}}, nil, ts-1, ts, ts)
	})
}

func checkFailedStorageApply(t *testing.T, secondary store.MVCCStore, dir, sidecar string, kek *fakeKEK, renamed bool) store.MVCCStore {
	t.Helper()
	require.ErrorIs(t, applyCutoverMutation(t, secondary, "after-failure", 4), encryption.ErrEncryptionApply)
	muts := []*store.KVPairMutation{{Key: []byte("unscoped"), Value: []byte("value")}}
	require.ErrorIs(t, secondary.ApplyMutationsRaft(t.Context(), muts, nil, 4, 5), encryption.ErrEncryptionApply)
	for _, key := range []string{"replicated", "after-failure", "unscoped"} {
		_, err := secondary.GetAt(t.Context(), []byte(key), 5)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
	_, present, err := testutil.RequireType[raftengine.AppliedIndexReader](t, secondary).LastAppliedIndex()
	require.NoError(t, err)
	require.False(t, present)
	if !renamed {
		return secondary
	}
	require.NoError(t, secondary.Close())
	recovered, err := encryptionwiring.BuildWriteWiring(true, "n1", sidecar, kek, encryption.NewKeystore(), []noderuntime.GroupSpec{{}}, nil)
	require.NoError(t, err)
	counter := &snapshotNonceCounter{NonceFactory: recovered.NonceFactory}
	recovered.NonceFactory = counter
	st, err := store.NewPebbleStore(dir, recovered.PebbleOptions()...)
	require.NoError(t, err)
	require.NoError(t, applyCutoverMutation(t, st, "after-failure", 4))
	require.Equal(t, 1, counter.calls)
	value, err := st.GetAt(t.Context(), []byte("after-failure"), 4)
	require.NoError(t, err)
	require.Equal(t, []byte("applied"), value)
	return st
}
