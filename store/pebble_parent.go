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
	files []*os.File
	path  string
	refs  atomic.Int64
}

func pinPebbleParent(dir string) (*pebbleParent, error) {
	file, err := os.Open(dir)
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
	entry, err := os.Lstat(dir)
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

func (p *pebbleParent) pinAncestorHandles(dir string) error {
	// Windows directory handles opened with os.Open deny delete sharing.
	// Hold ancestors as well so no component of the resolved path can move.
	if runtime.GOOS == "windows" {
		for ancestor := dir; filepath.Dir(ancestor) != ancestor; {
			ancestor = filepath.Dir(ancestor)
			f, err := os.Open(ancestor)
			if err != nil {
				return errors.WithStack(err)
			}
			p.files = append(p.files, f)
		}
	}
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
	return err
}

type pebbleLockFS struct{ vfs.FS }

func (fs pebbleLockFS) Unwrap() vfs.FS { return fs.FS }
