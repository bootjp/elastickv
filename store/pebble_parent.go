package store

import (
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// Pebble, fileutil and the SST APIs take pathnames. Keep the directory open
// and give them a kernel path to that directory for the entire DB lifetime,
// including background I/O, both swap renames and recursive scratch cleanup.
type pebbleParent struct {
	files        []*os.File
	windowsRoots []*os.Root
	path         string
	refs         atomic.Int64
}

func pinPebbleParent(dir string) (*pebbleParent, error) {
	base, name := pebbleParentEntry(dir)
	file, err := os.OpenInRoot(base, name)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	p := &pebbleParent{files: []*os.File{file}}
	if err := p.pinAncestorHandles(dir); err != nil {
		return nil, errors.Join(err, p.closeFiles())
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, p.closeFiles())
	}
	entryRoot, err := os.OpenRoot(base)
	if err != nil {
		return nil, errors.Join(err, p.closeFiles())
	}
	defer entryRoot.Close()
	entry, err := entryRoot.Lstat(name)
	if err != nil || !os.SameFile(info, entry) {
		return nil, errors.Join(errors.Errorf("Pebble parent changed while pinning %s", dir), err, p.closeFiles())
	}
	p.path = pinnedDirectoryPath(file, info)
	actual, err := os.Stat(p.path)
	if err != nil || !os.SameFile(info, actual) || !info.IsDir() {
		return nil, errors.Join(errors.Errorf("cannot address pinned Pebble parent %s", dir), err, p.closeFiles())
	}
	p.refs.Store(1)
	return p, nil
}

// A volume root is its own parent and has no child name.
func pebbleParentEntry(dir string) (string, string) {
	base := filepath.Dir(dir)
	if base == dir {
		return base, "."
	}
	return base, filepath.Base(dir)
}

func (p *pebbleParent) pinAncestorHandles(dir string) error {
	if runtime.GOOS != "windows" {
		return nil
	}
	// OpenRoot(path) uses a Windows directory handle that denies delete
	// sharing. Relative opens on an os.Root permit delete sharing. Pin each
	// resolved component top-down before the leaf pathname is used again.
	base, name := pebbleParentEntry(dir)
	if base != dir {
		if err := p.pinAncestorHandles(base); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(p.windowsRoots) > 0 {
		parent := p.windowsRoots[len(p.windowsRoots)-1]
		info, err := root.Stat(".")
		if err != nil {
			return errors.Join(err, root.Close())
		}
		entry, err := parent.Lstat(name)
		if err != nil || !os.SameFile(info, entry) {
			return errors.Join(err, root.Close(), errors.Errorf("invalid Pebble parent component %s", dir))
		}
	}
	p.windowsRoots = append(p.windowsRoots, root)
	return nil
}

// sync persists sibling entries through the handle authenticated at acquisition.
func (p *pebbleParent) sync() error {
	return errors.Wrapf(p.files[0].Sync(), "sync pinned Pebble parent %s", p.path)
}

func (p *pebbleParent) close() error {
	if p.refs.Add(-1) == 0 {
		return p.closeFiles()
	}
	return nil
}

func (p *pebbleParent) closeFiles() error {
	var err error
	for _, file := range p.files {
		err = errors.Join(err, file.Close())
	}
	for _, root := range p.windowsRoots {
		err = errors.Join(err, root.Close())
	}
	return err
}

type pebbleLockFS struct{ vfs.FS }

func (fs pebbleLockFS) Unwrap() vfs.FS { return fs.FS }
