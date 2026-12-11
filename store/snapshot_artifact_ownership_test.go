package store

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

// Run the second open synchronously inside the manifest write, after the
// complete manifest is observable and before the exporter opens its first SST.
type afterManifestWriter struct {
	bytes.Buffer
	afterManifest func(pebbleSSTIngestManifest)
}

func (w *afterManifestWriter) Write(p []byte) (int, error) {
	n, err := w.Buffer.Write(p)
	if w.afterManifest != nil {
		manifest, parseErr := readPebbleSSTIngestManifest(bytes.NewReader(w.Bytes()))
		if parseErr == nil {
			w.afterManifest(manifest)
			w.afterManifest = nil
		}
	}
	return n, err
}

func TestDuplicateStoreOpenPreservesLiveSSTExport(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	src := openSSTSnapshotTestStore(t, dir, WithSSTIngestSnapshots(true))
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "cut"), nil, 1, 2, 11))
	snap := captureOwnedForTest(t, src)
	out := &afterManifestWriter{afterManifest: func(manifest pebbleSSTIngestManifest) {
		require.NotEmpty(t, manifest.Files)
		paths, err := filepath.Glob(dir + "-sst-ingest-*")
		require.NoError(t, err)
		require.Len(t, paths, 1)
		require.FileExists(t, filepath.Join(paths[0], manifest.Files[0].Name))
		other, err := NewPebbleStore(dir)
		require.Error(t, err)
		require.Nil(t, other)
	}}
	_, err := snap.WriteTo(out)
	require.NoError(t, err)
	require.Nil(t, out.afterManifest, "expected an SST stream")
	require.NoError(t, snap.Close())
	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(bytes.NewReader(out.Bytes())))
	value, err := dst.GetAt(t.Context(), []byte("row"), 2)
	require.NoError(t, err)
	require.Equal(t, "cut", string(value))
}

func TestRawPebbleOwnerPreventsStoreScratchCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	raw, err := pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	scratch, err := newPebbleArtifact(filepath.Dir(dir), "db-sst-ingest-")
	require.NoError(t, err)
	_, openErr := NewPebbleStore(dir)
	require.NoError(t, raw.Close())
	require.Error(t, openErr)
	require.DirExists(t, scratch)
	openSSTSnapshotTestStore(t, dir)
	require.NoDirExists(t, scratch)
}

func TestStoreOpenDuringRestoreRenameGap(t *testing.T) {
	const child = "ELASTICKV_TEST_STORE_RESTORE_GAP"
	if os.Getenv(child) == "1" {
		_, err := NewPebbleStore("db")
		require.ErrorIs(t, err, fileutil.ErrLocked)
		return
	}
	dir := filepath.Join(t.TempDir(), "db")
	s := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, s.SetDurableAppliedIndex(11))
	// Stop at the on-disk state between the two restore renames. The store
	// owner is live, but neither a Pebble handle nor a live directory exists.
	require.NoError(t, s.db.Close())
	s.db = nil
	s.cache.Unref()
	s.cache = nil
	backup := dir + "-restore-backup-live"
	require.NoError(t, os.Rename(dir, backup))
	other, err := NewPebbleStore(dir)
	if err == nil {
		require.NoError(t, other.Close())
		t.Fatal("second open recovered a backup belonging to a live restore")
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestStoreOpenDuringRestoreRenameGap$")
	cmd.Dir = filepath.Dir(dir)
	cmd.Env = append(os.Environ(), child+"=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.NoDirExists(t, dir)
	require.DirExists(t, backup)
	require.NoError(t, os.Rename(backup, dir))
	require.NoError(t, s.reopenStoreDB(dir))
	require.NoError(t, s.Close())
	s.db = nil
	reopened := openSSTSnapshotTestStore(t, dir)
	idx, present := raftEntryAppliedIndex(t, reopened)
	require.True(t, present)
	require.EqualValues(t, 11, idx)
}

func TestStoreOpenRecoveryFailureReleasesLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, s.SetDurableAppliedIndex(11))
	originalLock, err := s.lifecycleLock.Stat()
	require.NoError(t, err)
	require.NoError(t, s.Close())
	backup := dir + "-restore-backup-original"
	require.NoError(t, os.Rename(dir, backup))
	extra := dir + "-restore-backup-ambiguous"
	require.NoError(t, os.Mkdir(extra, dirPerms))
	sentinel := filepath.Join(extra, "unknown")
	require.NoError(t, os.WriteFile(sentinel, nil, 0600))
	_, err = NewPebbleStore(dir)
	require.ErrorContains(t, err, "2 restore backups")
	require.NoDirExists(t, dir)
	require.DirExists(t, backup)
	require.NoError(t, os.Remove(sentinel))
	require.NoError(t, os.Remove(extra))
	reopened := openSSTSnapshotTestStore(t, dir)
	reopenedLock, err := reopened.lifecycleLock.Stat()
	require.NoError(t, err)
	require.True(t, os.SameFile(originalLock, reopenedLock))
	idx, present := raftEntryAppliedIndex(t, reopened)
	require.True(t, present)
	require.EqualValues(t, 11, idx)
	require.ErrorIs(t, s.Restore(bytes.NewReader(nil)), pebble.ErrClosed)
}

func TestStoreCloseWithPinRetainsLifecycleLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := openSSTSnapshotTestStore(t, dir)
	snap := captureOwnedForTest(t, s)
	require.ErrorContains(t, s.Close(), "unreleased owned snapshot")
	alias := filepath.Join(filepath.Dir(dir), "alias")
	require.NoError(t, os.Symlink(dir, alias))
	_, err := NewPebbleStore(alias)
	require.ErrorIs(t, err, fileutil.ErrLocked)
	require.NoError(t, snap.Close())
	require.NoError(t, s.Close())
	openSSTSnapshotTestStore(t, alias)
}

func TestStoreTerminalCloseErrorReleasesLifecycleLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := openSSTSnapshotTestStore(t, dir, WithSSTIngestSnapshots(false))
	ordinary, err := s.Snapshot()
	require.NoError(t, err)
	// Pebble reports a leaked ordinary snapshot after closing the DB.
	// The owned-pin refusal above happens before entering Pebble Close.
	require.ErrorContains(t, s.Close(), "leaked snapshots")
	require.NoError(t, ordinary.Close())
	openSSTSnapshotTestStore(t, dir)
}

func TestStoreMetadataOpenFailurePreservesRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	raw, err := pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, raw.Set(migrationOwnershipMetaKeyBytes, []byte("malformed"), pebble.Sync))
	require.NoError(t, raw.Close())
	backup := dir + "-restore-backup-stale"
	require.NoError(t, os.Mkdir(backup, dirPerms))
	require.NoError(t, markPebbleOwner(backup, restoreBackupIdentity(dir, backup)))
	require.NoError(t, markRestoreRollback(backup))
	require.NoError(t, acceptRestore(backup, syncRestoreDirectory))
	_, err = NewPebbleStore(dir)
	require.Error(t, err)
	require.DirExists(t, backup)
	raw, err = pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, raw.Delete(migrationOwnershipMetaKeyBytes, pebble.Sync))
	require.NoError(t, raw.Close())
	openSSTSnapshotTestStore(t, dir)
	require.NoDirExists(t, backup)
}

func TestPebblePinnedLockPreservesRawOwner(t *testing.T) {
	const child = "ELASTICKV_TEST_PROBE_PEBBLE_LOCK"
	if os.Getenv(child) == "1" {
		lock, err := pebble.LockDirectory("db", vfs.Default)
		if err == nil {
			require.NoError(t, lock.Close())
			t.Fatal("a failed duplicate open dropped the DB owner's lock")
		}
		return
	}
	dir := filepath.Join(t.TempDir(), "db")
	checkChild := func() {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPebblePinnedLockPreservesRawOwner$")
		cmd.Dir = filepath.Dir(dir)
		cmd.Env = append(os.Environ(), child+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	raw, err := pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	for range 2 {
		_, err := NewPebbleStore(dir)
		require.Error(t, err)
		checkChild()
	}
	require.NoError(t, raw.Close())
	live := openSSTSnapshotTestStore(t, dir)
	lock, err := pebble.LockDirectory(dir, vfs.Default)
	if err == nil {
		require.NoError(t, lock.Close())
		t.Fatal("raw opener acquired the live store's DB lock")
	}
	checkChild()
	require.NoError(t, live.Close())
}
