package atomicdir

import (
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
)

// Lstat inspects a direct child of a pinned parent without following the child.
func Lstat(path string) (os.FileInfo, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer root.Close()
	info, err := root.Lstat(filepath.Base(path))
	return info, errors.WithStack(err)
}

// OpenFile opens a direct child within its configured parent. A symlink that
// leaves the parent is rejected by os.Root.
func OpenFile(path string, flags int, mode os.FileMode) (*os.File, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer root.Close()
	file, err := root.OpenFile(filepath.Base(path), flags, mode)
	return file, errors.WithStack(err)
}

// RenameSibling renames entries in the same pinned parent directory.
func RenameSibling(from, to string) error {
	parent := filepath.Dir(from)
	if parent != filepath.Dir(to) {
		return errors.New("rename requires sibling paths")
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.Rename(filepath.Base(from), filepath.Base(to)))
}

// Remove removes a direct child within its parent.
func Remove(path string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.Remove(filepath.Base(path)))
}

// RemoveAll removes a direct child and its contents within its parent.
func RemoveAll(path string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.RemoveAll(filepath.Base(path)))
}

// Mkdir creates a direct child within its parent.
func Mkdir(path string, mode os.FileMode) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.Mkdir(filepath.Base(path), mode))
}
