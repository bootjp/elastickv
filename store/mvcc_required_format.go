package store

import (
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// OpenRequiredMemComparableStore opens an offline-migrated FSM. A missing FSM
// is initialized as v2 only when the group has no local Raft WAL or snapshot.
func OpenRequiredMemComparableStore(dir string, opts ...PebbleStoreOption) (MVCCStore, error) {
	lock, err := lockPebbleRestoreDir(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.Close() }()
	if err := recoverPebbleRestoreBackupLocked(dir); err != nil {
		return nil, err
	}
	if err := ensureMemComparableFSM(dir); err != nil {
		return nil, err
	}
	format, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return nil, err
	}
	if format != pebbleMemComparableKeys {
		return nil, errors.WithStack(errors.Newf(
			"Raft FSM uses the old MVCC format; stop every replica and run /elastickv-mvcc-migrate -group-dir %q before starting this version",
			filepath.Dir(dir),
		))
	}
	return newPebbleStoreInFormatLocked(dir, format, opts...)
}

func ensureMemComparableFSM(dir string) error {
	_, err := atomicdir.Lstat(dir)
	if err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(err)
	}
	if err := checkFreshMVCCGroup(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := writeSnapshotCandidate(dir, pebbleMemComparableKeys, false, func(*pebble.DB) error { return nil }); err != nil {
		return err
	}
	return syncPebbleDirectory(filepath.Dir(dir))
}

func checkFreshMVCCGroup(groupDir string) error {
	for _, name := range []string{"wal", "snap"} {
		_, err := atomicdir.Lstat(filepath.Join(groupDir, name))
		if err == nil {
			return errors.New("missing FSM has existing Raft state")
		}
		if !errors.Is(err, os.ErrNotExist) {
			return errors.WithStack(err)
		}
	}
	return nil
}
