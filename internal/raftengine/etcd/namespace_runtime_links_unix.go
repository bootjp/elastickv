//go:build linux || darwin

package etcd

import (
	"os"
	"syscall"

	"github.com/cockroachdb/errors"
)

func namespacePreallocationUnlinked(info os.FileInfo) error {
	if !nativeFileHasSingleLink(info) {
		return errors.Wrap(ErrOfflineBaseline, "runtime WAL preallocation must have exactly one link")
	}
	return nil
}

func nativeFileHasSingleLink(info os.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Nlink == 1
}
