//go:build linux

package etcd

import (
	"os"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

func renameDirNoReplace(oldPath string, newPath string) error {
	return renameNoReplaceAt(unix.AT_FDCWD, oldPath, newPath)
}

func renameNoReplaceAt(fd int, oldPath, newPath string) error {
	if err := unix.Renameat2(fd, oldPath, fd, newPath, unix.RENAME_NOREPLACE); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func isRenameNoReplaceExists(err error) bool {
	return errors.Is(err, unix.EEXIST) || errors.Is(err, os.ErrExist)
}

func renameCheckpointNoReplace(root *os.Root, oldName, newName string) error {
	return renameOwnedEntryNoReplace(root, oldName, newName)
}

func renameOwnedEntryNoReplace(root *os.Root, oldName, newName string) error {
	dir, err := root.Open(".")
	if err != nil {
		return errors.WithStack(err)
	}
	defer dir.Close()
	return renameNoReplaceAt(int(dir.Fd()), oldName, newName)
}
