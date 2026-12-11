package kv

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

const inspectionLeaseMode os.FileMode = 0600
const inspectionPrefix = ".activation-checkpoint-"

// Keep the lease inside the private group directory. Its name binds it to the
// individual inspection. Hold it from before opening Pebble through cleanup.
type checkpointWork struct {
	root  *os.Root
	dir   *os.Root
	name  string
	lease *fileutil.LockedFile
}

func newCheckpointWork(group string) (*checkpointWork, error) {
	root, err := os.OpenRoot(group)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	path, err := os.MkdirTemp(group, inspectionPrefix)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	name := filepath.Base(path)
	work, err := openCheckpointWork(root, name, true)
	if err != nil {
		return nil, errors.Join(err, root.Remove(name), root.Close())
	}
	return work, nil
}

func openCheckpointWork(root *os.Root, name string, create bool) (*checkpointWork, error) {
	info, err := root.Lstat(name)
	if err != nil || !info.IsDir() {
		return nil, errors.Join(err, errors.New("irregular activation inspection directory"))
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	marker := name + ".owner"
	lease, err := fileutil.TryLockFile(filepath.Join(dir.Name(), marker), flags, inspectionLeaseMode)
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	w := &checkpointWork{root: root, name: name, dir: dir, lease: lease}
	if err := w.verify(); err != nil {
		return nil, errors.Join(err, lease.Close(), dir.Close())
	}
	return w, nil
}
func (w *checkpointWork) verify() error {
	named, err := w.root.Lstat(w.name)
	opened, statErr := w.dir.Stat(".")
	if err != nil || statErr != nil || !os.SameFile(named, opened) {
		return errors.Join(err, statErr, errors.New("activation inspection directory changed"))
	}
	anchor, err := w.dir.Lstat(w.name + ".owner")
	locked, statErr := w.lease.Stat()
	if err != nil || statErr != nil || !anchor.Mode().IsRegular() || !os.SameFile(anchor, locked) {
		return errors.Join(err, statErr, errors.New("activation inspection lease changed"))
	}
	return nil
}
func (w *checkpointWork) remove() (retErr error) {
	defer func() { retErr = errors.Join(retErr, w.lease.Close(), w.dir.Close()) }()
	if err := w.verify(); err != nil {
		return err
	}
	entries, err := os.ReadDir(w.dir.Name())
	if err != nil {
		return errors.WithStack(err)
	}
	marker := w.name + ".owner"
	for _, entry := range entries {
		if entry.Name() != marker {
			if err := w.dir.RemoveAll(entry.Name()); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	// Remove the marker last so a crash during recursive removal is retryable.
	if err := w.dir.Remove(marker); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(w.root.Remove(w.name))
}
func (w *checkpointWork) close() error { return errors.Join(w.remove(), w.root.Close()) }

// ReclaimBootstrapInspections runs after native group selection acquired
// exclusive ownership. Unmarked directories and independently held inspections
// are never claimed. A pre-lease crash can leave only an empty directory.
func ReclaimBootstrapInspections(group string) (retErr error) {
	root, err := os.OpenRoot(group)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()
	entries, err := os.ReadDir(group)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), inspectionPrefix) {
			continue
		}
		if err := reclaimCheckpointWork(root, entry.Name()); err != nil {
			return err
		}
	}
	return nil
}
func reclaimCheckpointWork(root *os.Root, name string) error {
	marker := filepath.Join(name, name+".owner")
	info, err := root.Lstat(marker)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return errors.Join(err, errors.New("invalid activation inspection lease"))
	}
	w, err := openCheckpointWork(root, name, false)
	if errors.Is(err, fileutil.ErrLocked) {
		return nil
	}
	if err != nil {
		return err
	}
	return w.remove()
}
