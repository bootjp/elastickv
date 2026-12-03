package meter

import (
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2/vfs"
)

type measuredFS struct{ vfs.FS }
type measuredWAL struct{ vfs.File }

// WrapFS counts completed Pebble WAL persistence calls, not physical device
// flushes. All filesystem semantics and descriptors remain with the wrapped FS.
func WrapFS(fs vfs.FS) vfs.FS       { return measuredFS{FS: fs} }
func (f measuredFS) Unwrap() vfs.FS { return f.FS }

func measuredFile(name string, file vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return file, errors.WithStack(err)
	}
	if strings.HasSuffix(name, ".log") {
		return measuredWAL{File: file}, nil
	}
	return file, nil
}

func (f measuredFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.FS.Create(name, category)
	return measuredFile(name, file, err)
}
func (f measuredFS) OpenReadWrite(name string, category vfs.DiskWriteCategory, options ...vfs.OpenOption) (vfs.File, error) {
	file, err := f.FS.OpenReadWrite(name, category, options...)
	return measuredFile(name, file, err)
}
func (f measuredFS) ReuseForWrite(oldName, newName string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.FS.ReuseForWrite(oldName, newName, category)
	return measuredFile(newName, file, err)
}
func (f measuredWAL) Write(data []byte) (int, error) {
	n, err := f.File.Write(data)
	Count("pebble_wal_written_bytes", uint64(max(0, n)))
	return n, errors.WithStack(err)
}
func (f measuredWAL) Sync() error {
	err := f.File.Sync()
	if err == nil {
		Count("pebble_wal_sync_successes", 1)
	}
	return errors.WithStack(err)
}
func (f measuredWAL) SyncData() error {
	err := f.File.SyncData()
	if err == nil {
		Count("pebble_wal_sync_successes", 1)
	}
	return errors.WithStack(err)
}
func (f measuredWAL) SyncTo(length int64) (bool, error) {
	full, err := f.File.SyncTo(length)
	if err == nil && full {
		Count("pebble_wal_sync_successes", 1)
	}
	return full, errors.WithStack(err)
}
