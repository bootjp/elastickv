package store

import (
	"io"

	"github.com/cockroachdb/pebble/v2/objstorage"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// The owned exporter reopens this private scratch file to hash and stream it.
// Recovery uses the separately persisted snapshot and never reads this file.
func newTransientSnapshotWritable(file vfs.File) objstorage.Writable {
	return objstorageprovider.NewFileWritable(transientSnapshotFile{file})
}

type transientSnapshotFile struct{ vfs.File }

func (transientSnapshotFile) Sync() error { return nil }

func (f transientSnapshotFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	if n < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}
