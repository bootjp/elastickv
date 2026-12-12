//go:build !linux && !darwin

package etcd

import (
	"os"

	"github.com/cockroachdb/errors"
)

func renameDirNoReplace(oldPath string, newPath string) error {
	if _, err := os.Lstat(newPath); err == nil {
		return os.ErrExist
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.Rename(oldPath, newPath)
}

func isRenameNoReplaceExists(err error) bool {
	return errors.Is(err, os.ErrExist)
}

func renameCheckpointNoReplace(root *os.Root, oldName, newName string) error {
	if err := root.Link(oldName, newName); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(root.Remove(oldName))
}

func renameOwnedEntryNoReplace(root *os.Root, oldName, newName string) error {
	if _, err := root.Lstat(newName); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(err)
	}
	return errors.WithStack(root.Rename(oldName, newName))
}
