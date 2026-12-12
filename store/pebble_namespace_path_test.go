package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

func TestCheckpointCollectorUsesPinnedNamespace(t *testing.T) {
	root := t.TempDir()
	checkpoint := filepath.Join(root, "db-sst-checkpoint-one")
	require.NoError(t, os.Mkdir(checkpoint, dirPerms))
	pin, err := pinPebbleParent(checkpoint)
	require.NoError(t, err)
	defer pin.close()

	guard, err := lockCheckpointCollector(pin.path)
	require.NoError(t, err)
	defer guard.Close()
	lockPath := filepath.Join(root, storeLifecycleLockDir, storeLifecycleLockDir)
	other, err := fileutil.TryLockFile(lockPath, os.O_RDWR, storeLifecycleLockPerms)
	if err == nil {
		other.Close()
		t.Fatal("collector did not hold the primary namespace lock")
	}
	require.ErrorIs(t, err, fileutil.ErrLocked)
}

func TestPebbleNamespaceRejectsSymlinkEntries(t *testing.T) {
	for _, linkFile := range []bool{false, true} {
		root := t.TempDir()
		namespace := filepath.Join(root, storeLifecycleLockDir)
		if linkFile {
			require.NoError(t, os.Mkdir(namespace, dirPerms))
			require.NoError(t, os.WriteFile(filepath.Join(namespace, "other"), nil, storeLifecycleLockPerms))
			require.NoError(t, os.Symlink("other", filepath.Join(namespace, storeLifecycleLockDir)))
		} else {
			require.NoError(t, os.Mkdir(filepath.Join(root, "other"), dirPerms))
			require.NoError(t, os.Symlink("other", namespace))
		}
		guard, err := lockSnapshotNamespace(filepath.Join(root, "db"))
		if err == nil {
			guard.Close()
			t.Fatal("accepted symlink in namespace lock path")
		}
		if !linkFile {
			entries, err := os.ReadDir(filepath.Join(root, "other"))
			require.NoError(t, err)
			require.Empty(t, entries)
		}
	}
}
