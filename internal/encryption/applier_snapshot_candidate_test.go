package encryption_test

import (
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/stretchr/testify/require"
)

type countingSnapshotRegistry struct {
	*mapRegistryStore
	reads [][]byte
}

func (r *countingSnapshotRegistry) GetRegistryRow(key []byte) ([]byte, bool, error) {
	r.reads = append(r.reads, key)
	return r.mapRegistryStore.GetRegistryRow(key)
}

func TestSnapshotCandidateRaftWriterReadBound(t *testing.T) {
	dir := t.TempDir()
	const nodeID, epoch, raftDEK = 0x10007, 3, 2
	installed := false
	live, err := encryption.NewApplier(newMapRegistryStore(), encryption.WithKEK(&fakeKEK{}),
		encryption.WithKeystore(encryption.NewKeystore()), encryption.WithSidecarPath(filepath.Join(dir, "keys.json")),
		encryption.WithSnapshotRaftWrapPreparer(nodeID, epoch, func(index uint64, key uint32, registered bool) (func(), error) {
			require.EqualValues(t, 7, index)
			require.EqualValues(t, raftDEK, key)
			require.True(t, registered)
			return func() { installed = true }, nil
		}))
	require.NoError(t, err)
	candidate, _, err := live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(dir, "candidate.json"), 5, 0, encryption.SnapshotCheckpoint{})
	require.NoError(t, err)
	require.NoError(t, candidate.ApplyBootstrap(6, fsmwire.BootstrapPayload{
		StorageDEKID: 1, RaftDEKID: raftDEK, WrappedStorage: []byte("storage"), WrappedRaft: []byte("raft"),
	}))
	selected := &countingSnapshotRegistry{mapRegistryStore: newMapRegistryStore()}
	for id := uint32(3); id < 10003; id++ {
		require.NoError(t, selected.SetRegistryRow(encryption.RegistryKey(id, 7), []byte("unrelated")))
	}
	publish, err := live.PrepareSnapshotRaftWrap(candidate, selected)
	require.NoError(t, err)
	require.NotNil(t, publish)
	storageKey := encryption.RegistryKey(1, encryption.NodeID16(nodeID))
	require.Equal(t, [][]byte{storageKey}, selected.reads, "only the storage writer before Raft cutover")
	selected.reads = nil

	require.NoError(t, candidate.ApplyRotation(7, fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: raftDEK,
		ProposerRegistration: fsmwire.RegistrationPayload{DEKID: raftDEK, FullNodeID: nodeID, LocalEpoch: epoch},
	}))
	key := encryption.RegistryKey(raftDEK, encryption.NodeID16(nodeID))
	require.NoError(t, selected.SetRegistryRow(key, encryption.EncodeRegistryValue(encryption.RegistryValue{
		FullNodeID: nodeID, LastSeenLocalEpoch: epoch,
	})))
	publish, err = live.PrepareSnapshotRaftWrap(candidate, selected)
	require.NoError(t, err)
	require.Equal(t, [][]byte{storageKey, key}, selected.reads)
	require.False(t, installed)
	selected.getEr = encryption.ErrRegistryValueMalformed
	publish()
	require.True(t, installed)
	require.Len(t, selected.reads, 2)
}

func TestSnapshotCandidateRejectsInvalidWriterEvidence(t *testing.T) {
	const nodeID, epoch, raftDEK = 0x10007, 3, 2
	registry := newMapRegistryStore()
	require.NoError(t, registry.SetRegistryRow(encryption.RegistryKey(raftDEK, encryption.NodeID16(nodeID)),
		encryption.EncodeRegistryValue(encryption.RegistryValue{
			FullNodeID: nodeID, FirstSeenLocalEpoch: epoch + 1, LastSeenLocalEpoch: epoch,
		})))
	called := false
	live, err := encryption.NewApplier(newMapRegistryStore(), encryption.WithKEK(&fakeKEK{}),
		encryption.WithKeystore(encryption.NewKeystore()), encryption.WithSidecarPath(filepath.Join(t.TempDir(), "keys.json")),
		encryption.WithSnapshotRaftWrapPreparer(nodeID, epoch, func(uint64, uint32, bool) (func(), error) {
			called = true
			return func() {}, nil
		}))
	require.NoError(t, err)
	candidate, _, err := live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(t.TempDir(), "candidate.json"), 5, 0,
		encryption.SnapshotCheckpoint{})
	require.NoError(t, err)
	require.NoError(t, candidate.ApplyBootstrap(6, fsmwire.BootstrapPayload{
		StorageDEKID: 1, RaftDEKID: raftDEK, WrappedStorage: []byte("storage"), WrappedRaft: []byte("raft"),
	}))
	require.NoError(t, candidate.ApplyRotation(7, fsmwire.RotationPayload{
		SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: raftDEK,
		ProposerRegistration: fsmwire.RegistrationPayload{DEKID: raftDEK, FullNodeID: nodeID, LocalEpoch: epoch},
	}))
	_, err = live.PrepareSnapshotRaftWrap(candidate, registry)
	require.ErrorIs(t, err, encryption.ErrRegistryValueMalformed)
	require.False(t, called)

	require.NoError(t, registry.SetRegistryRow(encryption.RegistryKey(raftDEK, encryption.NodeID16(nodeID)),
		encryption.EncodeRegistryValue(encryption.RegistryValue{
			FullNodeID: nodeID + 0x10000, FirstSeenLocalEpoch: epoch, LastSeenLocalEpoch: epoch,
		})))
	_, err = live.PrepareSnapshotRaftWrap(candidate, registry)
	require.ErrorIs(t, err, encryption.ErrWriterUint16Collision)
	require.False(t, called)

	require.NoError(t, registry.SetRegistryRow(encryption.RegistryKey(raftDEK, encryption.NodeID16(nodeID)),
		encryption.EncodeRegistryValue(encryption.RegistryValue{
			FullNodeID: nodeID, FirstSeenLocalEpoch: epoch, LastSeenLocalEpoch: epoch + 1,
		})))
	_, err = live.PrepareSnapshotRaftWrap(candidate, registry)
	require.ErrorIs(t, err, encryption.ErrLocalEpochRollback)
	require.False(t, called)
}

func TestSnapshotCandidateDoesNotOverwriteNewerLiveSidecar(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys.json")
	keys := encryption.NewKeystore()
	live, err := encryption.NewApplier(newMapRegistryStore(), encryption.WithKEK(&fakeKEK{}),
		encryption.WithKeystore(keys), encryption.WithSidecarPath(path))
	require.NoError(t, err)
	candidate, seal, err := live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(dir, "candidate.json"),
		5, 0, encryption.SnapshotCheckpoint{})
	require.NoError(t, err)
	require.NoError(t, candidate.ApplyBootstrap(6, fsmwire.BootstrapPayload{
		StorageDEKID: 1, RaftDEKID: 2, WrappedStorage: []byte("candidate storage"), WrappedRaft: []byte("candidate raft"),
	}))
	prepared, publish, err := seal()
	require.NoError(t, err)
	require.NotNil(t, prepared)
	require.NotNil(t, publish)

	require.NoError(t, live.ApplyBootstrap(7, fsmwire.BootstrapPayload{
		StorageDEKID: 3, RaftDEKID: 4, WrappedStorage: []byte("live storage"), WrappedRaft: []byte("live raft"),
	}))
	guard := live.LockSnapshotGeneration()
	install, err := guard.PreparePublication(candidate)
	guard.Release()
	require.ErrorContains(t, err, "live encryption sidecar changed")
	require.Nil(t, install)
	require.ErrorContains(t, publish(func() { t.Fatal("published stale runtime") }), "live encryption sidecar changed")
	sidecar, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.Equal(t, uint64(7), sidecar.RaftAppliedIndex)
	require.Equal(t, encryption.ActiveKeys{Storage: 3, Raft: 4}, sidecar.Active)
	require.False(t, keys.Has(1))
	require.False(t, keys.Has(2))
}

func TestSnapshotCandidateRejectsChangedKeystoreBeforeSidecar(t *testing.T) {
	const unrelated = 3
	dek := [encryption.KeySize]byte{unrelated}
	for _, op := range []string{"Set", "Delete"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "keys.json")
			var keys encryption.Keystore
			if op == "Delete" {
				require.NoError(t, keys.Set(unrelated, dek[:]))
			}
			live, err := encryption.NewApplier(newMapRegistryStore(), encryption.WithKEK(&fakeKEK{}),
				encryption.WithKeystore(&keys), encryption.WithSidecarPath(path))
			require.NoError(t, err)
			candidate, seal, err := live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(dir, "candidate.json"),
				5, 0, encryption.SnapshotCheckpoint{})
			require.NoError(t, err)
			require.NoError(t, candidate.ApplyBootstrap(6, fsmwire.BootstrapPayload{
				StorageDEKID: 1, RaftDEKID: 2, WrappedStorage: []byte("storage"), WrappedRaft: []byte("raft"),
			}))
			_, publish, err := seal()
			require.NoError(t, err)
			if op == "Set" {
				require.NoError(t, keys.Set(unrelated, dek[:]))
			} else {
				keys.Delete(unrelated)
			}
			require.ErrorContains(t, publish(func() { t.Fatal("published stale runtime") }), "live keystore changed")
			require.NoFileExists(t, path)
			require.False(t, keys.Has(1))
			require.False(t, keys.Has(2))
			require.Equal(t, op == "Set", keys.Has(unrelated))
		})
	}
}

func TestSnapshotCandidateAcceptsAuthenticatedIndexOnlyCheckpointAdvance(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys.json")
	live, err := encryption.NewApplier(newMapRegistryStore(), encryption.WithKEK(&fakeKEK{}),
		encryption.WithKeystore(encryption.NewKeystore()), encryption.WithSidecarPath(path))
	require.NoError(t, err)
	require.NoError(t, live.ApplyBootstrap(2, fsmwire.BootstrapPayload{
		StorageDEKID: 1, RaftDEKID: 2, WrappedStorage: []byte("storage"), WrappedRaft: []byte("raft"),
	}))
	base, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	advanced := *base
	advanced.RaftAppliedIndex = 5
	checkpoint, err := encryption.SidecarCheckpoint(&advanced)
	require.NoError(t, err)
	altered := advanced
	altered.Active.Storage++
	wrong, err := encryption.SidecarCheckpoint(&altered)
	require.NoError(t, err)
	_, _, err = live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(dir, "wrong.json"), 5, 0, wrong)
	require.ErrorContains(t, err, "differs from the local baseline")
	_, seal, err := live.SnapshotCandidate(newMapRegistryStore(), filepath.Join(dir, "candidate.json"), 5, 0, checkpoint)
	require.NoError(t, err)
	prepared, publish, err := seal()
	require.NoError(t, err)
	require.NotNil(t, prepared)
	require.NoError(t, prepared.Validate(5, 5))
	tampered := *prepared
	tamperedCheckpoint := *prepared.Snapshot
	tamperedCheckpoint.State[0] ^= 1
	tampered.Snapshot = &tamperedCheckpoint
	require.ErrorContains(t, tampered.Validate(5, 5), "differs from snapshot checkpoint")
	require.NoError(t, publish(func() {}))
	current, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.Equal(t, checkpoint.Index, current.RaftAppliedIndex)
	got, err := encryption.SidecarCheckpoint(current)
	require.NoError(t, err)
	require.Equal(t, checkpoint, got)

	// A crash after the authenticated generation is selected but before the
	// sidecar is published must replay the index-only advance on restart.
	require.NoError(t, encryption.WriteSidecar(path, base))
	require.NoError(t, prepared.Recover(path, &fakeKEK{}, 5, 5, func() error { return nil }))
	recovered, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	recoveredCheckpoint, err := encryption.SidecarCheckpoint(recovered)
	require.NoError(t, err)
	require.Equal(t, checkpoint, recoveredCheckpoint)
}
