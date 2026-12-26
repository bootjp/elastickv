package clusterbootstrap

import (
	"context"
	"io"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// The inventory runs in a dedicated offline process. Keep the bootstrap
// checks but do not delegate Lock to Pebble: its Unix implementation uses
// os.Create even for a read-only DB, truncating LOCK before checking it.
func withInventoryData(ctx context.Context, dir string, inspect func(*pebble.DB) error) error {
	fs := inventoryFS{
		BootstrapOfflineFS: BootstrapOfflineFS{FS: vfs.Default, ReadOnly: true},
		lock:               filepath.Join(dir, BootstrapOfflineDataPath, "LOCK"),
	}
	return withOfflinePebble(ctx, dir, &pebble.Options{ReadOnly: true, FS: fs, Logger: inventoryLogger{}}, inspect)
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
