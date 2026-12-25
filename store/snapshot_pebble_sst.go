package store

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

const (
	pebbleRestoreLockFilePerm = 0600
)

var pebbleSSTIngestSnapshotMagic = [8]byte{'E', 'K', 'V', 'S', 'S', 'T', 'I', '1'}

type pebbleSnapshotMetadata struct {
	LastCommitTS         uint64
	MinRetainedTS        uint64
	PendingMinRetainedTS uint64
	AppliedIndex         uint64
	AppliedIndexPresent  bool
}

func cleanupPebbleSnapshotArtifacts(dir string) error {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	base := filepath.Base(clean)
	if err := recoverPebbleRestoreBackupLocked(clean); err != nil {
		return err
	}
	if err := atomicdir.RemoveAll(clean + ".restore-tmp"); err != nil {
		return errors.WithStack(err)
	}
	prefixes := []string{
		base + "-sst-checkpoint-",
		base + "-sst-ingest-",
		base + "-sst-receive-",
		base + "-pebble-native-",
		base + "-native-v2-",
		base + "-snapshot-v2-",
		base + "-restore-reservation-",
		base + "-" + waitingMVCCFSMStage + "-",
	}
	for _, prefix := range prefixes {
		matches, err := siblingPathsWithPrefix(parent, prefix)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, match := range matches {
			if err := atomicdir.RemoveAll(match); err != nil {
				return errors.Wrapf(err, "remove stale snapshot artifact %s", match)
			}
		}
	}
	return nil
}

// lockPebbleRestoreDir serializes startup recovery with an active restore's
// directory exchange. The lock lives beside the DB so renaming the DB cannot
// change the lock inode. It must remain present across process restarts.
func lockPebbleRestoreDir(dir string) (*fileutil.LockedFile, error) {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	// #nosec G703 -- the configured Pebble directory is already the filesystem target of this store.
	if err := os.MkdirAll(parent, dirPerms); err != nil {
		return nil, errors.WithStack(err)
	}
	lock, err := fileutil.LockFile(filepath.Join(parent, filepath.Base(clean)+".restore.lock"), os.O_RDWR|os.O_CREATE, pebbleRestoreLockFilePerm)
	return lock, errors.WithStack(err)
}

func siblingPathsWithPrefix(parent, prefix string) ([]string, error) {
	entries, err := os.ReadDir(parent)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, errors.WithStack(err)
	}
	paths := make([]string, 0)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			paths = append(paths, filepath.Join(parent, entry.Name()))
		}
	}
	return paths, nil
}

func recoverPebbleRestoreBackup(dir string) error {
	lock, err := lockPebbleRestoreDir(dir)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	return recoverPebbleRestoreBackupLocked(dir)
}

// recoverPebbleRestoreBackupLocked requires the persistent sibling lock.
func recoverPebbleRestoreBackupLocked(dir string) error {
	live, complete, err := inspectPebbleCanonicalDir(dir)
	if err != nil {
		return err
	}
	clean := filepath.Clean(dir)
	backups, err := siblingPathsWithPrefix(filepath.Dir(clean), filepath.Base(clean)+"-restore-backup-")
	if err != nil {
		return errors.WithStack(err)
	}
	if len(backups) == 0 {
		return nil
	}
	backup, err := choosePebbleRestoreBackup(clean, backups, complete)
	if err != nil {
		return err
	}
	if backup == "" {
		return nil
	}
	_, backupComplete, err := inspectPebbleCanonicalDir(backup)
	if err != nil {
		return err
	}
	if !backupComplete {
		return errors.New("Pebble restore backup is incomplete")
	}
	if strings.HasPrefix(filepath.Base(backup), filepath.Base(clean)+"-restore-backup-pending-") {
		if err := retireOlderRestoreBackups(clean, backups, backup); err != nil {
			return err
		}
	}
	return installPebbleRestoreBackup(dir, backup, live)
}

func retireOlderRestoreBackups(dir string, backups []string, pending string) error {
	parent := filepath.Dir(dir)
	for _, backup := range backups {
		if backup == pending {
			continue
		}
		discard, err := makeSiblingTempDir(dir, "restore-discard")
		if err != nil {
			return err
		}
		if err := atomicdir.RenameSibling(backup, discard); err != nil {
			return errors.WithStack(err)
		}
		if err := syncPebbleDirectory(parent); err != nil {
			return err
		}
	}
	return nil
}

func installPebbleRestoreBackup(dir, backup string, live bool) error {
	if live {
		if _, err := quarantineRestoreCandidate(dir); err != nil {
			return errors.Wrap(err, "quarantine incomplete Pebble restore candidate")
		}
	}
	if err := atomicdir.RenameSibling(backup, dir); err != nil {
		return errors.Wrapf(err, "recover Pebble restore backup %s", backup)
	}
	return syncPebbleDirectory(filepath.Dir(dir))
}

func choosePebbleRestoreBackup(dir string, backups []string, liveComplete bool) (string, error) {
	prefix := filepath.Base(dir) + "-restore-backup-pending-"
	var pending []string
	for _, backup := range backups {
		if strings.HasPrefix(filepath.Base(backup), prefix) {
			pending = append(pending, backup)
		}
	}
	if len(pending) > 1 {
		return "", errors.New("multiple pending Pebble restore backups")
	}
	if len(pending) == 1 {
		return pending[0], nil
	}
	if liveComplete {
		return chooseStableRestoreBackup(dir, backups)
	}
	if len(backups) != 1 {
		return "", errors.WithStack(errors.Newf("cannot recover Pebble store with %d restore backups", len(backups)))
	}
	return backups[0], nil
}

func chooseStableRestoreBackup(dir string, backups []string) (string, error) {
	if len(backups) != 1 || !strings.HasPrefix(filepath.Base(backups[0]), filepath.Base(dir)+"-restore-backup-stable-") {
		return "", nil
	}
	_, backupComplete, err := inspectPebbleCanonicalDir(backups[0])
	if err != nil || !backupComplete {
		return "", err
	}
	return backups[0], nil
}

func inspectPebbleCanonicalDir(dir string) (exists, complete bool, retErr error) {
	live, err := atomicdir.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, false, nil
	}
	if err != nil {
		return false, false, errors.WithStack(err)
	}
	if !live.IsDir() {
		return true, false, errors.New("Pebble store path is not a directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true, false, errors.WithStack(err)
	}
	for _, entry := range entries {
		if entry.Name() == "CURRENT" || strings.HasPrefix(entry.Name(), "marker.manifest.") {
			return true, true, nil
		}
	}
	return true, false, nil
}

func syncPebbleDirectory(path string) error {
	dir, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.Wrapf(err, "open Pebble directory %s", path)
	}
	return errors.Wrapf(errors.Join(dir.Sync(), dir.Close()), "sync Pebble directory %s", path)
}

func cleanupPebbleRestoreBackups(dir string) error {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	backups, err := siblingPathsWithPrefix(parent, filepath.Base(clean)+"-restore-backup-")
	if err != nil {
		return errors.WithStack(err)
	}
	if len(backups) == 0 {
		return nil
	}
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	for _, backup := range backups {
		if err := atomicdir.RemoveAll(backup); err != nil {
			return errors.Wrapf(err, "remove stale Pebble restore backup %s", backup)
		}
	}
	return syncPebbleDirectory(parent)
}

func cleanupPebbleRestoreDiscards(dir string) error {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	discards, err := siblingPathsWithPrefix(parent, filepath.Base(clean)+"-restore-discard-")
	if err != nil {
		return errors.WithStack(err)
	}
	// A restore may have stopped after renaming a backup to discard but
	// before the parent sync. Persist that rename before deleting any child;
	// otherwise a power cut could resurrect a partially deleted stable backup.
	if len(discards) != 0 {
		if err := syncPebbleDirectory(parent); err != nil {
			return err
		}
	}
	for _, discard := range discards {
		if err := atomicdir.RemoveAll(discard); err != nil {
			return errors.Wrapf(err, "remove discarded Pebble restore candidate %s", discard)
		}
	}
	if len(discards) != 0 {
		return syncPebbleDirectory(parent)
	}
	return nil
}

func readPebbleMetadata(src pebbleUint64Getter) (pebbleSnapshotMetadata, error) {
	lastCommitTS, err := readPebbleUint64(src, metaLastCommitTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	minRetainedTS, err := readPebbleUint64(src, metaMinRetainedTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	pendingMinRetainedTS, err := readPebbleUint64(src, metaPendingMinRetainedTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	appliedIndex, present, err := readPebbleUint64Present(src, metaAppliedIndexBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	return pebbleSnapshotMetadata{
		LastCommitTS:         lastCommitTS,
		MinRetainedTS:        minRetainedTS,
		PendingMinRetainedTS: pendingMinRetainedTS,
		AppliedIndex:         appliedIndex,
		AppliedIndexPresent:  present,
	}, nil
}

func readPebbleUint64Present(src pebbleUint64Getter, key []byte) (uint64, bool, error) {
	val, closer, err := src.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	if len(val) < timestampSize {
		return 0, false, nil
	}
	return binary.LittleEndian.Uint64(val), true, nil
}

func verifyPebbleSnapshotMetadata(db pebbleUint64Getter, expected pebbleSnapshotMetadata) error {
	actual, err := readPebbleMetadata(db)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("SST ingest snapshot metadata verification failed")
	}
	return nil
}
