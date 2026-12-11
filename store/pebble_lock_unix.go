//go:build darwin || linux

package store

import (
	"io"
	"os"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"golang.org/x/sys/unix"
)

var contendedPebbleLocks = struct {
	sync.Mutex
	files map[*os.File]os.FileInfo
	timer *time.Timer
}{files: make(map[*os.File]os.FileInfo)}

// Pebble normally supplements process-owned fcntl locks with a map keyed by
// pathname. The lifecycle and a raw Pebble opener can name the same inode
// differently. Open-description locks conflict with Pebble's POSIX locks even
// within one process, and allow us to use the pinned name for LOCK as well.
func (pebbleLockFS) Lock(name string) (io.Closer, error) {
	contendedPebbleLocks.Lock()
	defer contendedPebbleLocks.Unlock()

	file, err := openPebbleLockFile(name)
	if err != nil {
		return nil, err
	}
	err = tryPebbleFileLock(file)
	if err == nil {
		delete(contendedPebbleLocks.files, file)
		return file, nil
	}
	if !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EACCES) {
		delete(contendedPebbleLocks.files, file)
		return nil, errors.Join(err, file.Close())
	}
	// Closing any descriptor for an inode drops this process's POSIX lock on
	// it, including one owned by a raw Pebble DB. Reuse a single descriptor
	// on retries and release it only once we can hold the exclusive lock.
	if _, waiting := contendedPebbleLocks.files[file]; !waiting {
		info, statErr := file.Stat()
		if statErr != nil {
			return nil, errors.Join(statErr, file.Close())
		}
		if contendedPebbleLocks.timer == nil {
			contendedPebbleLocks.timer = time.AfterFunc(time.Second, releaseContendedPebbleLocks)
		}
		contendedPebbleLocks.files[file] = info
	}
	return nil, fileutil.ErrLocked
}

// Called under contendedPebbleLocks.Mutex. Reuse an open file description
// when a raw DB in this process owns the inode's POSIX lock.
func openPebbleLockFile(name string) (*os.File, error) {
	if len(contendedPebbleLocks.files) != 0 {
		info, err := os.Stat(name)
		if err != nil && !os.IsNotExist(err) {
			return nil, errors.WithStack(err)
		}
		for held, inode := range contendedPebbleLocks.files {
			if os.SameFile(inode, info) {
				return held, nil
			}
		}
	}
	file, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, storeLifecycleLockPerms)
	return file, errors.WithStack(err)
}

func tryPebbleFileLock(file *os.File) error {
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: io.SeekStart}
	for {
		err := unix.FcntlFlock(file.Fd(), pebbleOFDSetLock, &lock)
		if err != unix.EINTR {
			return errors.WithStack(err)
		}
	}
}

func releaseContendedPebbleLocks() {
	contendedPebbleLocks.Lock()
	defer contendedPebbleLocks.Unlock()
	for file := range contendedPebbleLocks.files {
		if tryPebbleFileLock(file) == nil {
			delete(contendedPebbleLocks.files, file)
			_ = file.Close()
		}
	}
	if len(contendedPebbleLocks.files) != 0 {
		contendedPebbleLocks.timer.Reset(time.Second)
	} else {
		contendedPebbleLocks.timer = nil
	}
}
