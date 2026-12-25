package backup

import (
	"os"

	"github.com/cockroachdb/errors"
)

// walkDumpDir treats only an initially absent directory as optional.
// List and process entries through the same open root. The visitor must
// consume each entry before returning and must not retain the root.
func walkDumpDir(dir string, visit func(*os.Root, os.DirEntry) error) error {
	if err := lstatDumpDir(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { _ = root.Close() }()
	entries, err := readRootDirEntries(root)
	if err != nil {
		return err
	}
	for _, ent := range entries {
		if err := visit(root, ent); err != nil {
			return err
		}
	}
	return nil
}
