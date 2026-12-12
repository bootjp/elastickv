package encryption_test

import (
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/stretchr/testify/require"
)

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
	require.ErrorContains(t, publish(), "live encryption sidecar changed")
	sidecar, err := encryption.ReadSidecar(path)
	require.NoError(t, err)
	require.Equal(t, uint64(7), sidecar.RaftAppliedIndex)
	require.Equal(t, encryption.ActiveKeys{Storage: 3, Raft: 4}, sidecar.Active)
	require.False(t, keys.Has(1))
	require.False(t, keys.Has(2))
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
	require.NoError(t, publish())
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
