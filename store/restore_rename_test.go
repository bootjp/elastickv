package store

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPebbleRestoreCrashAtRename(t *testing.T) {
	const phaseEnv = "ELASTICKV_TEST_RESTORE_RENAME"
	const crashExit = 73
	if phase := os.Getenv(phaseEnv); phase != "" {
		crashAtRestoreRename(t, phase, crashExit)
		return
	}

	for _, format := range []string{"empty", "stream", "sst"} {
		for _, phase := range []string{"backup", "install"} {
			t.Run(format+"/"+phase, func(t *testing.T) {
				root := t.TempDir()
				dir := filepath.Join(root, "db")
				dst := openSSTSnapshotTestStore(t, dir)
				require.NoError(t, dst.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "old"), nil, 1, 2, 4))
				require.NoError(t, dst.Close())
				image := crashRenameImage(t, root, format)
				require.NoError(t, os.WriteFile(filepath.Join(root, "image"), image, 0600))
				cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPebbleRestoreCrashAtRename$")
				cmd.Dir = root
				cmd.Env = append(os.Environ(), phaseEnv+"="+phase)
				out, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit)
				require.Equal(t, crashExit, exit.ExitCode(), "%s", out)
				backups, err := filepath.Glob(dir + "-restore-backup-*")
				require.NoError(t, err)
				require.Len(t, backups, 1)
				require.DirExists(t, backups[0])
				var stages []string
				if phase == "backup" && format == "stream" {
					stages, err = filepath.Glob(filepath.Join(restoreWorkDir(backups[0]), "pebble-native-*"))
					require.NoError(t, err)
					require.Len(t, stages, 1)
				}
				// A similar name can belong to an independent store.
				neighbor := dir + "-pebble-native-123"
				other := openSSTSnapshotTestStore(t, neighbor)
				require.NoError(t, other.SetDurableAppliedIndex(99))
				require.NoError(t, other.Close())
				for range 2 {
					owner, err := AcquirePebbleLifecycle(dir)
					require.NoError(t, err)
					exists, err := owner.RecoverExisting(true)
					require.NoError(t, err)
					require.True(t, exists)
					st, err := owner.Open()
					require.NoError(t, err)
					value, err := st.GetAt(t.Context(), []byte("row"), 2)
					index, present := raftEntryAppliedIndex(t, st)
					// Both cuts precede the durable install decision.
					require.NoError(t, err)
					require.Equal(t, "old", string(value))
					require.True(t, present)
					require.EqualValues(t, 4, index)
					require.NoError(t, st.Close())
					for _, stage := range stages {
						require.NoDirExists(t, stage)
						require.NoDirExists(t, filepath.Join(restoreWorkDir(dir), filepath.Base(stage)))
					}
					other = openSSTSnapshotTestStore(t, neighbor)
					index, present = raftEntryAppliedIndex(t, other)
					require.True(t, present)
					require.EqualValues(t, 99, index)
					require.NoError(t, other.Close())
				}
			})
		}
	}
}

func crashAtRestoreRename(t *testing.T, phase string, crashExit int) {
	t.Helper()
	dst := openSSTSnapshotTestStore(t, "db")
	// Stop the process immediately after the actual filesystem rename,
	// before Restore can roll back, reopen, or remove its backup.
	dst.renameRestoreDir = func(from, to string) error {
		err := os.Rename(from, to)
		if err == nil && ((phase == "backup" && from == dst.dir) || (phase == "install" && to == dst.dir)) {
			os.Exit(crashExit)
		}
		return err
	}
	image, err := os.ReadFile("image")
	require.NoError(t, err)
	require.NoError(t, dst.Restore(bytes.NewReader(image)))
	t.Fatal("restore missed rename boundary")
}

func crashRenameImage(t *testing.T, root, format string) []byte {
	t.Helper()
	var image []byte
	if format != "empty" {
		src := openSSTSnapshotTestStore(t, filepath.Join(root, "src"), WithSSTIngestSnapshots(format == "sst"))
		require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "new"), nil, 1, 2, 10))
		payload, snap := snapshotBytesForTest(t, src)
		require.NoError(t, snap.Close())
		image = payload
		magic := pebbleSnapshotMagic
		if format == "sst" {
			magic = pebbleSSTIngestSnapshotMagic
		}
		require.True(t, bytes.HasPrefix(image, magic[:]))
	}
	return image
}

func TestPebbleRestoreRefusesSymlinkedBackupName(t *testing.T) {
	for _, state := range []string{"missing", "live"} {
		t.Run(state, func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "unrelated")
			other := openSSTSnapshotTestStore(t, target)
			require.NoError(t, other.SetDurableAppliedIndex(99))
			require.NoError(t, other.Close())
			dir := filepath.Join(root, "db")
			if state == "live" {
				live := openSSTSnapshotTestStore(t, dir)
				require.NoError(t, live.SetDurableAppliedIndex(4))
				require.NoError(t, live.Close())
			}
			backup := dir + "-restore-backup-link"
			require.NoError(t, os.Symlink(target, backup))
			for range 2 {
				st, err := NewPebbleStore(dir)
				if err == nil {
					require.NoError(t, st.Close())
					t.Fatal("opened with a symlinked restore backup")
				}
				require.ErrorContains(t, err, "symlinked Pebble restore backup")
				link, err := os.Readlink(backup)
				require.NoError(t, err)
				require.Equal(t, target, link)
				if state == "missing" {
					require.NoDirExists(t, dir)
				}
			}
			reopened := openSSTSnapshotTestStore(t, target)
			index, present := raftEntryAppliedIndex(t, reopened)
			require.True(t, present)
			require.EqualValues(t, 99, index)
		})
	}
}

func TestPebbleRestorePreservesIndependentScratchNames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	dst := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, dst.Close())
	src := NewMVCCStore()
	require.NoError(t, src.PutAt(t.Context(), []byte("row"), []byte("incoming"), 5, 0))
	snap, err := src.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	for _, suffix := range []string{"-sst-checkpoint-archive", "-sst-ingest-123", "-sst-receive-archive", "-restore-backup-123", ".restore-tmp"} {
		t.Run(suffix, func(t *testing.T) {
			neighbor := openSSTSnapshotTestStore(t, dir+suffix)
			require.NoError(t, neighbor.SetDurableAppliedIndex(99))
			require.NoError(t, neighbor.Close())
			dst := openSSTSnapshotTestStore(t, dir)
			require.Error(t, dst.Restore(bytes.NewReader(image.Bytes()[:image.Len()-1])))
			require.NoError(t, dst.Restore(bytes.NewReader(image.Bytes())))
			require.NoError(t, dst.Close())
			neighbor = openSSTSnapshotTestStore(t, dir+suffix)
			index, known := raftEntryAppliedIndex(t, neighbor)
			require.True(t, known)
			require.EqualValues(t, 99, index)
		})
	}
}

func TestPebbleRestoreRollbackMarkerENOSPC(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	dst := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, dst.SetDurableAppliedIndex(4))
	dst.syncRestoreDir = func(string) error { return syscall.ENOSPC }
	dst.markRollback = func(string) error { return syscall.ENOSPC }
	require.ErrorIs(t, dst.Restore(bytes.NewReader(nil)), syscall.ENOSPC)
	require.ErrorIs(t, dst.SetDurableAppliedIndex(10), syscall.ENOSPC)
	require.NoError(t, dst.Close())
	for range 2 {
		dst = openSSTSnapshotTestStore(t, dir)
		index, known := raftEntryAppliedIndex(t, dst)
		require.True(t, known)
		require.EqualValues(t, 4, index)
		require.NoError(t, dst.Close())
	}
}

func TestPebbleRestoreUnverifiedLegacyBackup(t *testing.T) {
	// Older stores did not record which live DB accepted a replacement.
	// An openable live DB cannot resolve that ambiguity.
	dir := filepath.Join(t.TempDir(), "db")
	for name, index := range map[string]uint64{dir: 10, dir + "-restore-backup-older": 4} {
		db, err := pebble.Open(name, &pebble.Options{})
		require.NoError(t, err)
		require.NoError(t, writePebbleUint64(db, metaAppliedIndexBytes, index, pebble.Sync))
		require.NoError(t, db.Close())
	}
	for range 2 {
		st, err := NewPebbleStore(dir)
		if err == nil {
			require.NoError(t, st.Close())
			t.Fatal("selected a DB without an install decision")
		}
		for name, index := range map[string]uint64{dir: 10, dir + "-restore-backup-older": 4} {
			db, err := pebble.Open(name, &pebble.Options{ReadOnly: true})
			require.NoError(t, err)
			got, err := readPebbleUint64(db, metaAppliedIndexBytes)
			require.NoError(t, err)
			require.Equal(t, index, got)
			require.NoError(t, db.Close())
		}
	}
}

func TestPebbleRestoreBackupNameCanBelongToIndependentStore(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	other := openSSTSnapshotTestStore(t, dir+"-restore-backup-archive")
	require.NoError(t, other.SetDurableAppliedIndex(99))
	primary := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, primary.SetDurableAppliedIndex(4))
	require.NoError(t, primary.Close())
	require.NoError(t, other.Close())
	other = openSSTSnapshotTestStore(t, dir+"-restore-backup-archive")
	index, present := raftEntryAppliedIndex(t, other)
	require.True(t, present)
	require.EqualValues(t, 99, index)
}

func TestPebbleRestoreRefusesSymlinkedRollbackQuarantine(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "db")
	neighbor := filepath.Join(root, "independent")
	require.NoError(t, os.Mkdir(neighbor, 0700))
	dst := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, dst.SetDurableAppliedIndex(4))
	var quarantine string
	dst.syncRestoreDir = func(path string) error {
		if quarantine != "" {
			return syncRestoreDirectory(path)
		}
		backups, err := filepath.Glob(dir + "-restore-backup-*")
		require.NoError(t, err)
		require.Len(t, backups, 1)
		quarantine = filepath.Join(restoreWorkDir(backups[0]), "rollback")
		require.NoError(t, os.Rename(quarantine, quarantine+".saved"))
		require.NoError(t, os.Symlink(neighbor, quarantine))
		return syscall.ENOSPC
	}
	require.ErrorIs(t, dst.Restore(bytes.NewReader(nil)), syscall.ENOSPC)
	require.NoError(t, dst.Close())
	require.NoDirExists(t, filepath.Join(neighbor, "rejected"))
	target, err := os.Readlink(quarantine)
	require.NoError(t, err)
	require.Equal(t, neighbor, target)
	st, err := NewPebbleStore(dir)
	if err == nil {
		require.NoError(t, st.Close())
		t.Fatal("accepted an unowned rollback quarantine")
	}
	require.NoDirExists(t, filepath.Join(neighbor, "rejected"))
	require.NoError(t, os.Remove(quarantine))
	require.NoError(t, os.Rename(quarantine+".saved", quarantine))
	dst = openSSTSnapshotTestStore(t, dir)
	index, present := raftEntryAppliedIndex(t, dst)
	require.True(t, present)
	require.EqualValues(t, 4, index)
}

func restoreDecisionFixture(t *testing.T) (dir, backup string) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "db")
	old := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, old.SetDurableAppliedIndex(4))
	require.NoError(t, old.Close())
	backup = dir + "-restore-backup-first"
	require.NoError(t, markPebbleOwner(dir, restoreBackupIdentity(dir, backup)))
	require.NoError(t, os.Rename(dir, backup))
	require.NoError(t, markRestoreRollback(backup))
	raw, err := pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, writePebbleUint64(raw, metaAppliedIndexBytes, 10, pebble.Sync))
	require.NoError(t, raw.Close())
	require.NoError(t, markPebbleOwner(dir, "candidate/"+filepath.Base(backup)))
	require.NoError(t, ensurePebbleDBIdentity(dir, dir))
	return dir, backup
}

func checkReopenedIndex(t *testing.T, dir string, index uint64) {
	t.Helper()
	st := openSSTSnapshotTestStore(t, dir)
	got, present := raftEntryAppliedIndex(t, st)
	require.True(t, present)
	require.Equal(t, index, got)
	require.NoError(t, st.Close())
}

func TestPebbleRestoreAmbiguousAcceptance(t *testing.T) {
	for _, marker := range []string{"accepted/", "confirmed/"} {
		t.Run(marker, func(t *testing.T) {
			dir, backup := restoreDecisionFixture(t)
			// A lone first marker may survive failed sync and rollback.
			// A lone second marker contradicts the required write ordering.
			require.NoError(t, markPebbleOwner(restoreWorkDir(backup), marker+filepath.Base(backup)))
			checkAmbiguousRestoreReopens(t, dir, backup)
		})
	}
}

func checkAmbiguousRestoreReopens(t *testing.T, dir, backup string) {
	t.Helper()
	for range 2 {
		st, err := NewPebbleStore(dir)
		require.Nil(t, st)
		require.ErrorContains(t, err, "ambiguous Pebble restore acceptance")
		for path, index := range map[string]uint64{dir: 10, backup: 4} {
			raw, err := pebble.Open(path, &pebble.Options{ReadOnly: true})
			require.NoError(t, err)
			got, err := readPebbleUint64(raw, metaAppliedIndexBytes)
			require.NoError(t, err)
			require.Equal(t, index, got)
			require.NoError(t, raw.Close())
		}
	}
}

func TestPebbleRestoreInterruptedWorkspace(t *testing.T) {
	dir, backup := restoreDecisionFixture(t)
	require.NoError(t, acceptRestore(backup, syncRestoreDirectory))
	require.NoError(t, os.Mkdir(restoreWorkDir(dir), 0700))
	for range 2 {
		checkReopenedIndex(t, dir, 10)
	}
	require.NoDirExists(t, backup)
}

func snapshotAtIndex(t *testing.T, index uint64) []byte {
	t.Helper()
	st := openSSTSnapshotTestStore(t, t.TempDir())
	require.NoError(t, st.SetDurableAppliedIndex(index))
	image, snap := snapshotBytesForTest(t, st)
	require.NoError(t, snap.Close())
	require.NoError(t, st.Close())
	return image
}

func TestPebbleRestoreAcceptanceSyncAndRollbackFail(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	var work string
	st.syncRestoreDir = func(path string) error {
		if filepath.Base(path) != restoreWorkName {
			return syncRestoreDirectory(path)
		}
		work = path
		require.NoError(t, os.Chmod(work, 0500)) // disallow acceptance-marker removal
		return syscall.EIO
	}
	st.renameRestoreDir = func(from, to string) error {
		if work != "" {
			return syscall.EROFS
		}
		return os.Rename(from, to)
	}
	err := st.Restore(bytes.NewReader(snapshotAtIndex(t, 10)))
	require.ErrorIs(t, err, syscall.EIO)
	require.ErrorIs(t, err, syscall.EROFS)
	require.ErrorIs(t, st.SetDurableAppliedIndex(20), syscall.EIO)
	require.NoError(t, os.Chmod(work, 0700))
	backup := filepath.Join(filepath.Dir(dir), filepath.Base(filepath.Dir(work)))
	require.NoError(t, st.Close())
	checkAmbiguousRestoreReopens(t, dir, backup)
}

func TestPebbleRestoreAcceptedAndPendingBackups(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	// Stop retirement at the point where it needs a workspace in the
	// replacement. The first restore still returns success.
	work := restoreWorkDir(dir)
	st.syncRestoreDir = func(path string) error {
		if filepath.Base(path) == restoreWorkName {
			require.NoError(t, os.WriteFile(work, []byte("busy"), 0600))
		}
		return syncRestoreDirectory(path)
	}
	require.NoError(t, st.Restore(bytes.NewReader(snapshotAtIndex(t, 10))))
	require.NoError(t, os.Remove(work))
	st.markRollback = func(string) error { return syscall.ENOSPC }
	require.ErrorIs(t, st.Restore(bytes.NewReader(snapshotAtIndex(t, 20))), syscall.ENOSPC)
	require.NoError(t, st.Close())
	backups, err := filepath.Glob(dir + "-restore-backup-*")
	require.NoError(t, err)
	require.Len(t, backups, 2)
	require.NoDirExists(t, dir)
	for range 2 {
		checkReopenedIndex(t, dir, 10)
	}
}

func TestPebbleRestoreMissingSuccessorOfAcceptedBackup(t *testing.T) {
	dir, backup := restoreDecisionFixture(t)
	require.NoError(t, acceptRestore(backup, syncRestoreDirectory))
	require.NoError(t, os.Rename(dir, dir+".detached"))
	for range 2 {
		st, err := NewPebbleStore(dir)
		require.Nil(t, st)
		require.ErrorContains(t, err, "without a live DB")
		require.NoDirExists(t, dir)
		require.DirExists(t, backup)
	}
}

func TestPebbleRestoreUnrelatedWorkspace(t *testing.T) {
	for _, kind := range []string{"nonempty", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			dir, backup := restoreDecisionFixture(t)
			require.NoError(t, acceptRestore(backup, syncRestoreDirectory))
			work := restoreWorkDir(dir)
			target := work
			if kind == "symlink" {
				target = t.TempDir()
				require.NoError(t, os.Symlink(target, work))
			} else {
				require.NoError(t, os.Mkdir(work, 0700))
			}
			sentinel := filepath.Join(target, "unrelated")
			require.NoError(t, os.WriteFile(sentinel, []byte("keep"), 0600))
			for range 2 {
				st, err := NewPebbleStore(dir)
				require.Nil(t, st)
				require.ErrorContains(t, err, "invalid Pebble restore workspace")
				data, err := os.ReadFile(sentinel)
				require.NoError(t, err)
				require.Equal(t, "keep", string(data))
				require.DirExists(t, backup)
			}
		})
	}
}

func TestPebbleRestoreAdoptedScratch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	primary := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, primary.SetDurableAppliedIndex(4))
	require.NoError(t, primary.Close())
	scratch, err := newPebbleArtifact(filepath.Dir(dir), "db-sst-checkpoint-")
	require.NoError(t, err)
	// The claim is visible even before Open can install a DB identity.
	owner, err := AcquirePebbleLifecycle(scratch)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	checkReopenedIndex(t, dir, 4)
	owned, err := hasPebbleOwner(scratch, snapshotArtifactIdentity(scratch, "db-sst-checkpoint-"))
	require.NoError(t, err)
	require.True(t, owned)
	other, err := owner.Open()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, other.Close()) })
	writer, ok := other.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, writer.SetDurableAppliedIndex(99))
	require.NoError(t, other.Close())
	for range 2 {
		checkReopenedIndex(t, dir, 4)
		checkReopenedIndex(t, scratch, 99)
	}
}

func TestPebbleRestoreBackupAdoption(t *testing.T) {
	for _, conflicting := range []bool{false, true} {
		dir := filepath.Join(t.TempDir(), "db")
		st := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, st.SetDurableAppliedIndex(4))
		require.NoError(t, st.Close())
		backup := dir + "-restore-backup-old"
		require.NoError(t, markPebbleOwner(dir, restoreBackupIdentity(dir, backup)))
		require.NoError(t, os.Rename(dir, backup))
		if conflicting {
			// An earlier binary already adopted the predecessor.
			require.NoError(t, ensurePebbleDBIdentity(backup, backup))
			raw, err := pebble.Open(backup, &pebble.Options{})
			require.NoError(t, err)
			require.NoError(t, writePebbleUint64(raw, metaAppliedIndexBytes, 99, pebble.Sync))
			require.NoError(t, raw.Close())
			for range 2 {
				opened, err := NewPebbleStore(dir)
				if opened != nil {
					require.NoError(t, opened.Close())
				}
				require.ErrorContains(t, err, "conflicting Pebble restore backup ownership")
				require.NoDirExists(t, dir)
				raw, err := pebble.Open(backup, &pebble.Options{ReadOnly: true})
				require.NoError(t, err)
				got, err := readPebbleUint64(raw, metaAppliedIndexBytes)
				require.NoError(t, err)
				require.EqualValues(t, 99, got)
				require.NoError(t, raw.Close())
			}
			continue
		}
		other, err := NewPebbleStore(backup)
		if other != nil {
			require.NoError(t, other.Close())
		}
		require.ErrorContains(t, err, "refusing independent open")
		require.NoFileExists(t, pebbleLifecycleLockPath(backup))
		for range 2 {
			checkReopenedIndex(t, dir, 4)
		}
	}
}

func TestPebbleRestoreAdoptedCheckpointChild(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	artifact, err := newPebbleArtifact(filepath.Dir(dir), "db-sst-checkpoint-")
	require.NoError(t, err)
	child := filepath.Join(artifact, "checkpoint")
	require.NoError(t, st.db.Checkpoint(child))
	require.NoError(t, st.Close())
	owner, err := AcquirePebbleLifecycle(child)
	require.NoError(t, err)
	defer owner.Close()
	// Collection also respects a claim between lifecycle acquisition and Open.
	checkReopenedIndex(t, dir, 4)
	other, err := owner.Open()
	require.NoError(t, err)
	require.NoError(t, pebbleStoreApplied(t, other).SetDurableAppliedIndex(99))
	require.NoError(t, other.Close())
	require.NoError(t, os.Remove(pebbleLifecycleLockPath(child)))
	for range 2 {
		checkReopenedIndex(t, dir, 4)
		checkReopenedIndex(t, child, 99)
	}
}

func TestPebbleRestoreAdoptedCheckpointExport(t *testing.T) {
	root := t.TempDir()
	st := openSSTSnapshotTestStore(t, filepath.Join(root, "src"), WithSSTIngestSnapshots(true))
	require.NoError(t, st.SetDurableAppliedIndex(4))
	snapshot, err := st.Snapshot()
	require.NoError(t, err)
	defer snapshot.Close()
	sst, ok := snapshot.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	checkpointDir := filepath.Join(root, filepath.Base(filepath.Dir(sst.checkpointDir)), "checkpoint")
	child := openSSTSnapshotTestStore(t, checkpointDir)
	require.NoError(t, child.PutAt(t.Context(), []byte("independent"), []byte("private"), 2, 0))
	require.NoError(t, child.SetDurableAppliedIndex(99))
	require.NoError(t, child.Close())
	var body bytes.Buffer
	_, err = snapshot.WriteTo(&body)
	require.NoError(t, err)
	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(&body))
	_, err = dst.GetAt(t.Context(), []byte("independent"), 2)
	require.ErrorIs(t, err, ErrKeyNotFound)
	index, present := raftEntryAppliedIndex(t, dst)
	require.True(t, present)
	require.EqualValues(t, 4, index)
	require.NoError(t, snapshot.Close())
	checkReopenedIndex(t, checkpointDir, 99)
}

func TestPebbleRestoreConfirmationSync(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	var backup string
	st.syncRestoreDir = func(path string) error {
		if filepath.Base(path) == restoreWorkName {
			name := filepath.Base(filepath.Dir(path))
			confirmed, err := hasPebbleOwner(path, "confirmed/"+name)
			require.NoError(t, err)
			if confirmed {
				backup = filepath.Join(filepath.Dir(dir), name)
				return syscall.EIO
			}
		}
		return syncRestoreDirectory(path)
	}
	err := st.Restore(bytes.NewReader(snapshotAtIndex(t, 10)))
	require.ErrorIs(t, err, syscall.EIO)
	require.ErrorIs(t, st.SetDurableAppliedIndex(20), syscall.EIO)
	require.NoError(t, st.Close())
	// Lose only the unsynced directory entry at power loss.
	require.NoError(t, os.Remove(filepath.Join(restoreWorkDir(backup), pebbleOwnerMarker("confirmed/"+filepath.Base(backup)))))
	checkAmbiguousRestoreReopens(t, dir, backup)
}

func TestPebbleRestoreConfirmationCreation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	var backup string
	st.syncRestoreDir = func(path string) error {
		if filepath.Base(path) == restoreWorkName {
			name := filepath.Base(filepath.Dir(path))
			backup = filepath.Join(filepath.Dir(dir), name)
			require.NoError(t, os.WriteFile(filepath.Join(path, pebbleOwnerMarker("confirmed/"+name)), nil, 0600))
		}
		return syncRestoreDirectory(path)
	}
	require.ErrorIs(t, st.Restore(bytes.NewReader(snapshotAtIndex(t, 10))), os.ErrExist)
	require.ErrorIs(t, st.SetDurableAppliedIndex(20), os.ErrExist)
	require.NoError(t, st.Close())
	checkAmbiguousRestoreReopens(t, dir, backup)
}

func TestPebbleRestoreEmptyBackupReservation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	st := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	reserved, err := os.MkdirTemp(filepath.Dir(dir), "db-restore-backup-")
	require.NoError(t, err)
	require.NoError(t, st.Close())
	st = openSSTSnapshotTestStore(t, dir)
	st.markRollback = func(string) error { return syscall.ENOSPC }
	require.ErrorIs(t, st.Restore(bytes.NewReader(snapshotAtIndex(t, 10))), syscall.ENOSPC)
	require.NoError(t, st.Close())
	require.NoDirExists(t, dir)
	for range 2 {
		checkReopenedIndex(t, dir, 4)
		entries, err := os.ReadDir(reserved)
		require.NoError(t, err)
		require.Empty(t, entries)
	}
}

func TestPebbleRestoreEmptyReservationWithoutPredecessor(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	reserved, err := os.MkdirTemp(filepath.Dir(dir), "db-restore-backup-")
	require.NoError(t, err)
	for range 2 {
		st, err := NewPebbleStore(dir)
		require.Nil(t, st)
		require.ErrorContains(t, err, "without a live DB or pending predecessor")
		require.NoDirExists(t, dir)
		require.DirExists(t, reserved)
	}
}
