package store

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

// The marker binds a directory to its intended name and purpose. A prefix
// only narrows the directory listing. In particular an export for a store
// whose own name contains "-sst-ingest-" belongs to that store alone.
func pebbleOwnerMarker(identity string) string {
	return fmt.Sprintf(".elastickv-owner-%x", sha256.Sum256([]byte(identity)))
}

func hasPebbleOwner(dir, identity string) (bool, error) {
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer parent.Close()
	return hasPebbleOwnerAt(parent, filepath.Base(dir), identity)
}

func hasPebbleOwnerAt(parent *os.Root, name, identity string) (bool, error) {
	info, err := parent.Lstat(name)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil || !info.IsDir() {
		return false, errors.WithStack(err)
	}
	info, err = parent.Lstat(filepath.Join(name, pebbleOwnerMarker(identity)))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	return info.IsDir(), nil
}

func markPebbleOwner(dir, identity string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.Mkdir(pebbleOwnerMarker(identity), restoreWorkPerms))
}

func removePebbleArtifact(dir, identity string) error {
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	defer parent.Close()
	name := filepath.Base(dir)
	owned, err := hasPebbleOwnerAt(parent, name, identity)
	if err != nil || !owned {
		return err
	}
	return errors.WithStack(parent.RemoveAll(name))
}

func newPebbleArtifact(parent, prefix string) (string, error) {
	dir, err := os.MkdirTemp(parent, prefix)
	if err != nil {
		return "", errors.WithStack(err)
	}
	if err := markPebbleOwner(dir, snapshotArtifactIdentity(dir, prefix)); err != nil {
		return "", errors.Join(err, os.Remove(dir))
	}
	return dir, nil
}

func snapshotArtifactIdentity(dir, prefix string) string {
	return "snapshot/" + prefix + "/" + filepath.Base(dir)
}

// Serialize claims, restore renames and collection of operation-owned names.
func lockSnapshotNamespace(dir string) (*fileutil.LockedFile, error) {
	lockDir := filepath.Dir(pebbleLifecycleLockPath(dir))
	if err := os.MkdirAll(lockDir, dirPerms); err != nil {
		return nil, errors.WithStack(err)
	}
	// The namespace directory itself is a reserved sibling name. Its lock
	// cannot alias the per-name lock of an independent sibling database.
	lock, err := fileutil.LockFile(filepath.Join(lockDir, storeLifecycleLockDir), os.O_CREATE|os.O_RDWR, storeLifecycleLockPerms)
	return lock, errors.WithStack(err)
}

// The checkpoint collector locks the namespace beside the primary. Reach
// that same directory from the pinned checkpoint parent, including when a
// symlink or inode path was used. Keep ".." for the kernel to resolve.
func lockCheckpointCollector(parent string) (*fileutil.LockedFile, error) {
	lockDir := parent + string(os.PathSeparator) + filepath.Join("..", storeLifecycleLockDir)
	if err := os.MkdirAll(lockDir, dirPerms); err != nil {
		return nil, errors.WithStack(err)
	}
	lock, err := fileutil.LockFile(lockDir+string(os.PathSeparator)+storeLifecycleLockDir, os.O_CREATE|os.O_RDWR, storeLifecycleLockPerms)
	return lock, errors.WithStack(err)
}

// The permanent lifecycle lock records a claim even before the DB's
// identity is installed. The identity survives loss of the lock entry.
func independentPebbleClaim(dir string) (bool, error) {
	if _, err := os.Lstat(pebbleLifecycleLockPath(dir)); !os.IsNotExist(err) {
		return err == nil, errors.WithStack(err)
	}
	return hasPebbleOwner(dir, pebbleDBIdentity(dir))
}

func snapshotArtifactName(dir string) bool {
	base := filepath.Base(dir)
	return strings.Contains(base, "-sst-") || strings.HasPrefix(base, "sst-export-")
}

func removeSnapshotArtifact(dir, prefix string) (retErr error) {
	identity := snapshotArtifactIdentity(dir, prefix)
	owned, err := hasPebbleOwner(dir, identity)
	if err != nil || !owned {
		return err
	}
	if snapshotArtifactName(dir) {
		lock, err := lockSnapshotNamespace(dir)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, lock.Close()) }()
	}
	independent, err := independentPebbleClaim(dir)
	if err != nil || independent {
		return err
	}
	if strings.HasSuffix(prefix, "-sst-checkpoint-") {
		claimed, err := independentPebbleClaim(filepath.Join(dir, "checkpoint"))
		if err != nil || claimed {
			return err
		}
	}
	return removePebbleArtifact(dir, identity)
}

func pebbleDBIdentity(dir string) string {
	return "db/" + filepath.Base(dir)
}

func ensurePebbleDBIdentity(dir, owner string) error {
	id := pebbleDBIdentity(owner)
	owned, err := hasPebbleOwner(dir, id)
	if err != nil {
		return err
	}
	if !owned {
		if err := markPebbleOwner(dir, id); err != nil {
			return err
		}
	}
	// An adopted scratch name must retain its independent identity even
	// if the newly created sibling lifecycle lock is lost on power failure.
	if dir == owner && snapshotArtifactName(dir) {
		return syncRestoreDirectory(dir)
	}
	return nil
}
