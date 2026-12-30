package clusterbootstrap

import (
	"context"
	"io"
	"path/filepath"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// The inventory runs in a dedicated offline process. Keep the bootstrap
// checks but do not delegate Lock to Pebble: its Unix implementation uses
// os.Create even for a read-only DB, truncating LOCK before checking it.
func withInventoryData(ctx context.Context, dir string, inspect func(*pebble.DB) error) (retErr error) {
	// The read-only inspection can meet a storage-library panic during
	// open or traversal. Leave the FSM section unverified and continue to
	// the command's structured error report.
	defer func() {
		if recover() != nil {
			retErr = errors.New("Pebble could not inspect the stopped copy")
		}
	}()

	fs := inventoryFS{
		BootstrapOfflineFS: BootstrapOfflineFS{FS: vfs.Default, ReadOnly: true},
		lock:               filepath.Join(dir, BootstrapOfflineDataPath, "LOCK"),
	}
	var sawCorruption atomic.Bool
	opts := &pebble.Options{ReadOnly: true, FS: fs, Logger: inventoryLogger{},
		EventListener: &pebble.EventListener{DataCorruption: func(pebble.DataCorruptionInfo) { sawCorruption.Store(true) }},
	}
	err := withOfflinePebble(ctx, dir, opts, inspect)
	if sawCorruption.Load() {
		return errors.New("Pebble reported corruption in the stopped copy")
	}
	return err
}

type inventoryFS struct {
	BootstrapOfflineFS
	lock string
}

func (f inventoryFS) Lock(path string) (io.Closer, error) {
	if filepath.Clean(path) != f.lock {
		return nil, errors.New("unexpected inventory lock path")
	}
	return lockInventoryFile(f.lock)
}

// Keep any file, key or value details out of the command's JSON and stderr.
type inventoryLogger struct{}

func (inventoryLogger) Infof(string, ...any)  {}
func (inventoryLogger) Errorf(string, ...any) {}
func (inventoryLogger) Fatalf(string, ...any) {
	pebble.DefaultLogger.Fatalf("fatal Pebble error reading the stopped copy")
}
