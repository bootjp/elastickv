package etcd

import (
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

// walFileExt is the file extension etcd writes for every WAL segment.
// Centralising the literal keeps the WAL discovery/purge code and its
// tests from drifting apart and silences goconst's 3-occurrence rule.
const walFileExt = ".wal"

// defaultMaxWALFiles is the number of .wal segment files to retain after a
// successful snapshot. etcd's wal package allocates segments of 64 MiB each;
// keeping the most recent N segments bounds WAL disk usage at ~N * 64 MiB.
//
// Rationale for keeping more than 1:
//   - The tail segment (currently being written) must always remain.
//   - A slow follower that hasn't applied the latest snapshot can still catch
//     up via log replication from a previous segment, avoiding an expensive
//     full snapshot transfer.
//   - etcd's own defaults keep max=5 segments via fileutil.PurgeFile.
const defaultMaxWALFiles = 5

// maxWALFilesEnvVar lets operators tune the WAL retention cap without a
// rebuild. Value must parse as an integer >= 1; invalid or unset values
// fall back to defaultMaxWALFiles.
const maxWALFilesEnvVar = "ELASTICKV_RAFT_MAX_WAL_FILES"

// walLockMode is the file mode passed to fileutil.TryLockFile when probing
// whether a .wal segment is still held by the active writer. 0o600 matches
// etcd's own PurgeFile behaviour (owner read/write only): the file already
// exists so the mode is only consulted on create, but we pin it here to
// avoid an mnd lint exception at the call site.
const walLockMode = 0o600

// maxWALFilesFromEnv returns the effective WAL retention cap. Operators can
// override via ELASTICKV_RAFT_MAX_WAL_FILES; invalid values are ignored and
// the default is used instead (retention is safety-critical, so we prefer a
// conservative fallback over failing open).
func maxWALFilesFromEnv() int {
	v := strings.TrimSpace(os.Getenv(maxWALFilesEnvVar))
	if v == "" {
		return defaultMaxWALFiles
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		slog.Warn("invalid ELASTICKV_RAFT_MAX_WAL_FILES; using default",
			"value", v, "default", defaultMaxWALFiles)
		return defaultMaxWALFiles
	}
	return n
}

// purgeOldWALFiles removes .wal segment files beyond the keep most recent.
//
// Safety:
//   - Segments still held under a flock by the active WAL writer (tail and
//     any segments whose lock the wal package has NOT yet released via
//     ReleaseLockTo) stop the purge at the first lock to preserve a contiguous suffix.
//   - Filenames are sorted lexicographically; .wal names are
//     %016x-%016x.wal (seq-index), so lex order == chronological order.
//   - We never delete more than (N - keep) files, so when segments are held
//     the active tail is naturally preserved.
//
// This function must be called only AFTER persist.Release(snap) has run so
// that the wal package has closed the flocks on segments strictly older
// than the snapshot. Calling it earlier is a no-op (TryLockFile will fail
// on every segment) rather than a safety violation.
func purgeOldWALFiles(walDir string, keep int) error {
	// A native writer with a journal must pass its live authenticated segment
	// boundary. A journal file on its own cannot authorize deletion.
	if _, err := os.Lstat(filepath.Join(filepath.Dir(walDir), mvccWALCommitFile)); !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	return purgeRetainedWALFiles(walDir, keep, "")
}

func purgeWALAfterCheckpoint(persist any, walDir string, keep int) error {
	native, ok := persist.(*nativeRaftStorage)
	if !ok || native.mvccJournal == nil {
		return purgeOldWALFiles(walDir, keep)
	}
	native.mu.Lock()
	defer native.mu.Unlock()
	journal := native.mvccJournal
	if journal.pending || journal.current.Boundary.FirstSegment == "" {
		return nil
	}
	return purgeRetainedWALFiles(walDir, keep, journal.current.Boundary.FirstSegment)
}

func purgeRetainedWALFiles(walDir string, keep int, protectedFrom string) error {
	if keep < 1 {
		keep = 1
	}
	root, err := openOwnedRaftDirectory(walDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".") // sorted by segment name
	if err != nil {
		return errors.WithStack(err)
	}

	names := collectWALNames(entries)
	if len(names) <= keep {
		return nil
	}
	victims := names[:len(names)-keep]
	for _, name := range victims {
		if protectedFrom != "" && name >= protectedFrom {
			break
		}
		err = tryPurgeWALSegment(root, name)
		if errors.Is(err, fileutil.ErrLocked) {
			err = nil
			break
		}
		if err != nil {
			break
		}
	}
	return errors.Join(err, syncRaftDirectoryRoot(root))
}

// A lock conflict defers this segment and all newer victims until the next purge.
func tryPurgeWALSegment(root *os.Root, name string) (err error) {
	expected, err := root.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !expected.Mode().IsRegular() {
		return errors.Errorf("wal purge: segment changed type: %s", name)
	}
	// etcd's platform-specific lock API takes a path. Verify the descriptor
	// it locked against the entry in our pinned directory before unlinking.
	path := filepath.Join(root.Name(), name)
	l, lockErr := fileutil.TryLockFile(path, os.O_WRONLY|syscall.O_NONBLOCK, walLockMode)
	if lockErr != nil {
		if errors.Is(lockErr, fileutil.ErrLocked) {
			slog.Debug("skipping locked wal segment", "path", path)
			return fileutil.ErrLocked
		}
		slog.Warn("wal purge: TryLockFile failed with non-lock error",
			"path", path, "error", lockErr)
		return errors.WithStack(lockErr)
	}
	defer func() { err = errors.CombineErrors(err, l.Close()) }()
	return unlinkLockedWALSegment(root, name, expected, l)
}

func unlinkLockedWALSegment(root *os.Root, name string, expected os.FileInfo, l *fileutil.LockedFile) error {
	locked, err := l.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	current, err := root.Lstat(name)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(expected, locked) || !os.SameFile(locked, current) {
		return errors.Errorf("wal purge: locked segment changed: %s", name)
	}
	if err := root.Remove(name); err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	return nil
}

// Only canonical regular segments count toward retention. A recovery file
// sorting after the active tail must never displace it from the keep set.
func collectWALNames(entries []os.DirEntry) []string {
	var names []string
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		if _, err := namespaceWALSequence(e.Name()); err != nil {
			continue
		}
		names = append(names, e.Name())
	}
	return names
}
