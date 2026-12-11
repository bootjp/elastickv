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
