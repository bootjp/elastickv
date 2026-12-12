package encryption_test

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestSnapshotExchangeFencesSecondaryStorage(t *testing.T) {
	for _, tc := range []struct {
		name               string
		selected, failSync bool
	}{
		{"sidecar directory sync failure", false, true},
		{"sidecar directory sync failure with selected writer", true, true},
		{"publish without writer", false, false},
		{"publish with writer", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSnapshotStorageRegistration(t, tc.selected, tc.failSync)
		})
	}
}

func checkSnapshotStorageRegistration(t *testing.T, selected, failSync bool) {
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
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive), store.WithStorageRegistrationGate(cache.Registered))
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
	restorer := testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, fsm)
	err = restorer.RestoreRaftSnapshotGenerationTail(&image, 2, 3, []byte("selected"), func(candidate raftengine.StateMachine) error {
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
		require.EqualValues(t, 3, cache.SidecarRaftAppliedIndex())
	}
	visible, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.EqualValues(t, 3, visible.Active.Raft, "the changed sidecar was renamed")
	require.Equal(t, !failSync, keys.Has(3))
	require.False(t, cache.MarkRegisteredAtGeneration(key, old))
	authorized := selected && !failSync
	require.Equal(t, authorized, cache.Registered())
	if authorized {
		require.NoError(t, put(3))
	} else {
		require.ErrorIs(t, put(3), store.ErrWriterNotRegistered)
	}
}
