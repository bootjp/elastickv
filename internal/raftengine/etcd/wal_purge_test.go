package etcd

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/raft/v3/raftpb"
)

// writeDummyWALSegment creates a plausible-looking WAL filename in dir so
// purgeOldWALFiles has something to pick up. The wal package's naming format
// is %016x-%016x.wal; we only need the suffix and lexicographic ordering to
// match production so we can exercise the purge logic without standing up a
// full wal.WAL.
func writeDummyWALSegment(t *testing.T, dir string, seq, index uint64) string {
	t.Helper()
	name := fmt.Sprintf("%016x-%016x.wal", seq, index)
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte("dummy"), 0o600))
	return name
}

// listWALFiles returns the sorted set of .wal filenames currently in dir.
func listWALFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == walFileExt {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out
}

func TestPurgeOldWALFiles_NoOpWhenBelowLimit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeDummyWALSegment(t, dir, 0, 0)
	writeDummyWALSegment(t, dir, 1, 100)

	require.NoError(t, purgeOldWALFiles(dir, 5))

	got := listWALFiles(t, dir)
	require.Len(t, got, 2)
}

func TestPurgeOldWALFiles_KeepsMostRecentN(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for i := uint64(0); i < 10; i++ {
		writeDummyWALSegment(t, dir, i, i*100)
	}

	require.NoError(t, purgeOldWALFiles(dir, 3))

	got := listWALFiles(t, dir)
	// Must keep exactly the 3 newest; names are lexicographic == chronological.
	require.Len(t, got, 3)
	require.Equal(t, []string{
		fmt.Sprintf("%016x-%016x.wal", 7, 700),
		fmt.Sprintf("%016x-%016x.wal", 8, 800),
		fmt.Sprintf("%016x-%016x.wal", 9, 900),
	}, got)
}

func TestPurgeOldWALFiles_NewestSurvivesKeepCutoff(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Create 5 segments with keep=1. The newest is already excluded by the
	// lexicographic cutoff (victims := names[:len(names)-keep]), so this
	// specifically exercises the "keep at least 1" invariant without going
	// through the flock path at all.
	var names []string
	for i := uint64(0); i < 5; i++ {
		names = append(names, writeDummyWALSegment(t, dir, i, i*100))
	}
	require.NoError(t, purgeOldWALFiles(dir, 1))

	got := listWALFiles(t, dir)
	require.Len(t, got, 1)
	require.Equal(t, names[len(names)-1], got[0])
}

func TestPurgeOldWALFiles_SkipsLockedMidListSegment(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fileutil flock test is posix-only")
	}
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	dir := filepath.Join(f.cfg.DataDir, walDirName)
	for _, entry := range nativeReceivedEntries(2, 5, 2) {
		entry.Data = make([]byte, 256<<10) // force a segment cut on each Save
		require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: entry.Term, Commit: entry.Index}, []*raftpb.Entry{entry}))
	}
	checkpoint := raftTestSnapshot(5, 2, []uint64{1, 2, 3}, []byte("checkpoint"))
	require.NoError(t, f.e.persist.SaveSnap(&checkpoint))
	suffix := nativeReceivedEntries(6, 6, 2)
	require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: suffix[0].Term, Commit: suffix[0].Index}, suffix))
	f.stop(t)
	names := listWALFiles(t, dir)
	require.Len(t, names, 5)
	lock, err := fileutil.TryLockFile(filepath.Join(dir, names[2]), os.O_WRONLY, walLockMode)
	require.NoError(t, err)
	purgeErr := purgeOldWALFiles(dir, 1)
	require.NoError(t, lock.Close())
	require.NoError(t, purgeErr)

	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	defer p.Close()
	require.Equal(t, names[2:], listWALFiles(t, dir))
	require.EqualValues(t, 5, p.SnapshotIndex())
	require.EqualValues(t, 6, p.CommitIndex())
	require.Len(t, p.selected.entries, 1)
	require.Equal(t, suffix[0].Data, p.selected.entries[0].Data)
}

func TestPurgeOldWALFiles_MissingDirIsNoOp(t *testing.T) {
	t.Parallel()
	// Directory that doesn't exist -> nil error, not a failure.
	require.NoError(t, purgeOldWALFiles(filepath.Join(t.TempDir(), "no-such-dir"), 3))
}

func TestPurgeOldWALFiles_ClampsKeepToOne(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for i := uint64(0); i < 4; i++ {
		writeDummyWALSegment(t, dir, i, i*100)
	}
	// keep=0 is an invalid configuration; the function must clamp to 1
	// rather than delete every segment (which would destroy the WAL).
	require.NoError(t, purgeOldWALFiles(dir, 0))

	got := listWALFiles(t, dir)
	require.Len(t, got, 1)
}

func TestPurgeOldWALFiles_IgnoresNonWALEntries(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeDummyWALSegment(t, dir, 0, 0)
	writeDummyWALSegment(t, dir, 1, 100)
	writeDummyWALSegment(t, dir, 2, 200)
	// Non-.wal files must be left untouched: operators sometimes drop
	// hand-crafted recovery artefacts here.
	otherPath := filepath.Join(dir, "NOTES.txt")
	require.NoError(t, os.WriteFile(otherPath, []byte("hello"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "subdir"), 0o700))

	require.NoError(t, purgeOldWALFiles(dir, 1))

	got := listWALFiles(t, dir)
	require.Len(t, got, 1)
	_, statErr := os.Stat(otherPath)
	require.NoError(t, statErr, "non-wal file must not be deleted")
}

func TestMaxWALFilesFromEnv_DefaultsWhenUnset(t *testing.T) {
	t.Setenv(maxWALFilesEnvVar, "")
	require.Equal(t, defaultMaxWALFiles, maxWALFilesFromEnv())
}

func TestMaxWALFilesFromEnv_ReadsOverride(t *testing.T) {
	t.Setenv(maxWALFilesEnvVar, "2")
	require.Equal(t, 2, maxWALFilesFromEnv())
}

func TestMaxWALFilesFromEnv_FallsBackOnInvalid(t *testing.T) {
	t.Setenv(maxWALFilesEnvVar, "not-a-number")
	require.Equal(t, defaultMaxWALFiles, maxWALFilesFromEnv())

	t.Setenv(maxWALFilesEnvVar, "0")
	require.Equal(t, defaultMaxWALFiles, maxWALFilesFromEnv())

	t.Setenv(maxWALFilesEnvVar, "-3")
	require.Equal(t, defaultMaxWALFiles, maxWALFilesFromEnv())
}

func TestSnapshotEveryFromEnv_DefaultsWhenUnset(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "")
	require.Equal(t, uint64(defaultSnapshotEvery), snapshotEveryFromEnv())
}

func TestSnapshotEveryFromEnv_ReadsOverride(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "1500")
	require.Equal(t, uint64(1500), snapshotEveryFromEnv())
}

func TestSnapshotEveryFromEnv_ClampsZeroToOne(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "0")
	require.Equal(t, uint64(1), snapshotEveryFromEnv())
}

func TestSnapshotEveryFromEnv_FallsBackOnInvalid(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "not-a-number")
	require.Equal(t, uint64(defaultSnapshotEvery), snapshotEveryFromEnv())
}

func TestEngineSnapshotEveryReadsConfiguredThreshold(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint64(defaultSnapshotEvery), (&Engine{}).SnapshotEvery())
	require.Equal(t, uint64(5000), (&Engine{snapshotEvery: 5000}).SnapshotEvery())
}
