//go:build linux || darwin

package clusterbootstrap

import (
	"io"
	"os"
	"syscall"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

// Use Pebble's nonblocking whole-file POSIX record lock. Closing *any*
// other descriptor on the inode would release the process lock, so
// require an unaliased LOCK and keep this descriptor until DB close.
func lockInventoryFile(path string) (io.Closer, error) {
	before, err := bootstrapOfflineLstat(path)
	if err != nil || !before.Mode().IsRegular() {
		return nil, errors.Wrap(errBootstrapOfflineStore, "existing inventory lock required")
	}
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: io.SeekStart}
	if err = unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lock); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if err = verifyInventoryLock(f, path, before); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func verifyInventoryLock(f *os.File, path string, before os.FileInfo) error {
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	after, err := bootstrapOfflineLstat(path)
	stat, ok := info.Sys().(*syscall.Stat_t)
	if err != nil || !ok || stat.Nlink != 1 || !os.SameFile(before, info) || !os.SameFile(info, after) {
		return errors.Wrap(errBootstrapOfflineStore, "aliased or replaced inventory lock")
	}
	return nil
}

// Exclude aliased files before trying the WAL or Pebble locks. The
// pinned check runs again under the engine's offline directory lock.
func checkInventoryTree(dir string) error {
	count := 0
	return bootstrapOfflineWalk(dir, func(_ string, entry os.DirEntry, err error) error {
		if err != nil {
			return errors.WithStack(err)
		}
		count++
		if count > bootstrapOfflineTreeLimit {
			return errors.WithStack(errBootstrapOfflineStore)
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return errors.WithStack(err)
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !info.Mode().IsRegular() || !ok || stat.Nlink != 1 {
			return errors.Wrap(errBootstrapOfflineStore, "expected an unaliased regular file")
		}
		return nil
	})
}
