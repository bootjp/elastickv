package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

func TestPebbleLifecycleAmbiguousBackups(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	for _, name := range []string{"a", "b"} {
		backup := dir + "-restore-backup-" + name
		st, err := pebble.Open(backup, &pebble.Options{})
		require.NoError(t, err)
		require.NoError(t, writePebbleUint64(st, metaAppliedIndexBytes, 4, pebble.Sync))
		require.NoError(t, st.Close())
		require.NoError(t, markPebbleOwner(backup, restoreBackupIdentity(dir, backup)))
	}
	for range 2 {
		lock, err := AcquirePebbleLifecycle(dir)
		require.NoError(t, err)
		_, err = lock.RecoverExisting(true)
		require.ErrorContains(t, err, "2 restore backups")
		require.NoError(t, lock.Close())
		require.NoDirExists(t, dir)
		for _, name := range []string{"a", "b"} {
			backup, err := pebble.Open(dir+"-restore-backup-"+name, &pebble.Options{ReadOnly: true})
			require.NoError(t, err)
			index, err := readPebbleUint64(backup, metaAppliedIndexBytes)
			require.NoError(t, err)
			require.EqualValues(t, 4, index)
			require.NoError(t, backup.Close())
		}
	}
}

func TestPebbleLifecycleFailedInstallSync(t *testing.T) {
	for _, parent := range []bool{false, true} {
		name := "database"
		if parent {
			name = "parent"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fsm.db")
			dst := openSSTSnapshotTestStore(t, path)
			require.NoError(t, dst.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "old"), nil, 1, 4, 4))
			replacement := openSSTSnapshotTestStore(t, path+"-incoming")
			require.NoError(t, replacement.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "new"), nil, 1, 10, 10))
			require.NoError(t, replacement.Close())
			failure := errors.New("injected directory sync failure")
			stop := dst.dir
			if parent {
				stop = filepath.Dir(dst.dir)
			}
			installPath := dst.dir
			var synced []string
			failed := false
			err := dst.installRestoredDB(path+"-incoming", nil, func(dir string) error {
				synced = append(synced, dir)
				if dir == stop && !failed {
					failed = true
					return failure
				}
				return syncRestoreDirectory(dir)
			})
			require.ErrorIs(t, err, failure)
			for pass := 0; pass < 3; pass++ {
				if pass > 0 {
					require.NoError(t, dst.Close())
					dst = openSSTSnapshotTestStore(t, path)
				}
				index, present, err := dst.LastAppliedIndex()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 4, index)
				value, err := dst.GetAt(t.Context(), []byte("row"), 10)
				require.NoError(t, err)
				require.Equal(t, "old", string(value))
				require.EqualValues(t, 4, dst.LastCommitTS())
			}
			expected := []string{installPath}
			if parent {
				expected = append(expected, stop)
			}
			require.Equal(t, append(expected, filepath.Dir(installPath)), synced)
		})
	}
}

func TestPebbleLifecycleRecoveryHandoff(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	s := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, s.SetDurableAppliedIndex(4))
	require.NoError(t, s.Close())
	require.NoError(t, os.Rename(dir, dir+"-restore-backup-install"))
	owner, err := AcquirePebbleLifecycle(dir)
	require.NoError(t, err)
	defer owner.Close()
	exists, err := owner.RecoverExisting(true)
	require.NoError(t, err)
	require.True(t, exists)
	_, err = NewPebbleStore(dir)
	require.ErrorIs(t, err, fileutil.ErrLocked)
	db, err := owner.Open()
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, owner.Close())
	_, err = AcquirePebbleLifecycle(dir)
	require.ErrorIs(t, err, fileutil.ErrLocked)
	idx, present, err := pebbleStoreApplied(t, db).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 4, idx)
}

func TestPebbleLifecycleSymlinkRenameGap(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "data", "canonical")
	s := openSSTSnapshotTestStore(t, target)
	require.NoError(t, s.SetDurableAppliedIndex(9))
	require.NoError(t, s.Close())
	alias := filepath.Join(root, "fsm.db")
	require.NoError(t, os.Symlink("intermediate", alias))
	require.NoError(t, os.Symlink("data/canonical", filepath.Join(root, "intermediate")))
	backup := target + "-restore-backup-received"
	require.NoError(t, os.Rename(target, backup))
	owner, err := AcquirePebbleLifecycle(alias)
	require.NoError(t, err)
	defer owner.Close()
	_, err = AcquirePebbleLifecycle(target)
	require.ErrorIs(t, err, fileutil.ErrLocked)
	exists, err := owner.RecoverExisting(true)
	require.NoError(t, err)
	require.True(t, exists)
	db, err := owner.Open()
	require.NoError(t, err)
	defer db.Close()
	restored, ok := db.(*pebbleStore)
	require.True(t, ok)
	index, known, err := restored.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	require.EqualValues(t, 9, index)
	require.NoDirExists(t, backup)
	link, err := os.Readlink(alias)
	require.NoError(t, err)
	require.Equal(t, "intermediate", link)
}

func TestPebbleLifecycleRefusesMissingRecoveryDB(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	owner, err := AcquirePebbleLifecycle(dir)
	require.NoError(t, err)
	defer owner.Close()
	_, err = owner.RecoverExisting(true)
	require.Error(t, err)
	require.NoDirExists(t, dir)
}

func TestPebbleLifecycleDanglingAliasRequiresRecoveryDB(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "canonical")
	alias := filepath.Join(root, "fsm.db")
	require.NoError(t, os.Symlink(path+"/", alias))
	_, err := NewPebbleStore(alias)
	require.Error(t, err)
	require.NoDirExists(t, path)
	owner, err := AcquirePebbleLifecycle(alias)
	require.NoError(t, err)
	defer owner.Close()
	_, err = owner.RecoverExisting(false)
	require.Error(t, err)
	require.NoDirExists(t, path)
}

func TestPebbleLifecycleRetargetedParent(t *testing.T) {
	for _, gap := range []bool{false, true} {
		name := "live"
		if gap {
			name = "rename-gap"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			a, b := filepath.Join(root, "A", "db"), filepath.Join(root, "B", "db")
			for path, marker := range map[string]uint64{a: 4, b: 99} {
				st := openSSTSnapshotTestStore(t, path)
				require.NoError(t, st.SetDurableAppliedIndex(marker))
				require.NoError(t, st.Close())
			}
			if gap {
				require.NoError(t, os.Rename(a, a+"-restore-backup-original"))
			}
			alias := filepath.Join(root, "current")
			require.NoError(t, os.Symlink("A", alias))
			owner, err := AcquirePebbleLifecycle(filepath.Join(alias, "db"))
			require.NoError(t, err)
			defer owner.Close()
			var live MVCCStore
			if !gap {
				live, err = owner.Open()
				require.NoError(t, err)
				defer live.Close()
			}
			next := filepath.Join(root, "next")
			require.NoError(t, os.Symlink("B", next))
			require.NoError(t, os.Rename(next, alias))
			_, err = AcquirePebbleLifecycle(a)
			require.ErrorIs(t, err, fileutil.ErrLocked)
			if gap {
				exists, err := owner.RecoverExisting(true)
				require.NoError(t, err)
				require.True(t, exists)
				live, err = owner.Open()
				require.NoError(t, err)
				defer live.Close()
				index, present := raftEntryAppliedIndex(t, live)
				require.True(t, present)
				require.EqualValues(t, 4, index)
			}
			require.NoError(t, live.Restore(bytes.NewReader(nil)))
			require.NoError(t, live.Close())
			for range 2 {
				untouched := openSSTSnapshotTestStore(t, b)
				index, present := raftEntryAppliedIndex(t, untouched)
				require.True(t, present)
				require.EqualValues(t, 99, index)
				require.NoError(t, untouched.Close())
				restored := openSSTSnapshotTestStore(t, a)
				_, present = raftEntryAppliedIndex(t, restored)
				require.False(t, present)
				require.NoError(t, restored.Close())
			}
		})
	}
}

func TestPebbleLifecycleFailedRollbackSync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	dst := openSSTSnapshotTestStore(t, path)
	require.NoError(t, dst.SetDurableAppliedIndex(4))
	replacement := openSSTSnapshotTestStore(t, path+"-incoming")
	require.NoError(t, replacement.SetDurableAppliedIndex(10))
	require.NoError(t, replacement.Close())
	failure := errors.New("persistent parent sync failure")
	err := dst.installRestoredDB(path+"-incoming", nil, func(dir string) error {
		if dir == filepath.Dir(dst.dir) {
			return failure
		}
		return syncRestoreDirectory(dir)
	})
	require.ErrorIs(t, err, failure)
	marker, present := raftEntryAppliedIndex(t, dst)
	require.True(t, present)
	require.EqualValues(t, 4, marker)
	require.Error(t, dst.SetDurableAppliedIndex(11))
	require.Error(t, dst.Restore(bytes.NewReader(nil)))
	require.NoError(t, dst.Close())
	for range 2 {
		dst = openSSTSnapshotTestStore(t, path)
		marker, present = raftEntryAppliedIndex(t, dst)
		require.True(t, present)
		require.EqualValues(t, 4, marker)
		require.NoError(t, dst.Close())
	}
}

// FailInstallDirectorySync injects one failure in the real restore path.
func FailInstallDirectorySync(call int, failure error) PebbleStoreOption {
	return func(st *pebbleStore) {
		st.syncRestoreDir = func(path string) error {
			call--
			if call == 0 {
				return failure
			}
			return syncRestoreDirectory(path)
		}
	}
}

func TestPebbleRestoreFencesUnavailableDB(t *testing.T) {
	for _, failure := range []string{"leaked-snapshot", "move-rejected", "restore-predecessor"} {
		t.Run(failure, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			st := openSSTSnapshotTestStore(t, dir, WithSSTIngestSnapshots(false))
			defer st.Close()
			require.NoError(t, st.SetDurableAppliedIndex(4))
			fault := errors.New(failure)
			if failure == "leaked-snapshot" {
				snap, err := st.Snapshot()
				require.NoError(t, err)
				err = st.Restore(bytes.NewReader(nil))
				require.ErrorContains(t, err, "leaked snapshots")
				require.NoError(t, snap.Close())
			} else {
				rename := st.renameRestoreDir
				st.syncRestoreDir = func(string) error { return errors.New("install sync failed") }
				installRenames := 0
				st.renameRestoreDir = func(from, to string) error {
					if installRenames >= 2 && ((failure == "move-rejected" && from == st.dir) ||
						(failure == "restore-predecessor" && to == st.dir)) {
						return fault
					}
					installRenames++
					return rename(from, to)
				}
				require.ErrorIs(t, st.Restore(bytes.NewReader(nil)), fault)
			}
			checkFencedRestoreOperations(t, st)
			require.NoError(t, st.Close())
			for range 2 {
				recovered := openSSTSnapshotTestStore(t, dir)
				index, present := raftEntryAppliedIndex(t, recovered)
				require.True(t, present)
				require.EqualValues(t, 4, index)
				require.NoError(t, recovered.Close())
			}
		})
	}
}

func TestPebbleClosedScanEntrypoints(t *testing.T) {
	for name, format := range map[string]pebbleKeyFormat{"v1": pebbleLegacyKeys, "v2": pebbleMemComparableKeys} {
		t.Run(name, func(t *testing.T) {
			st := openTestMemComparableStore(t, format)
			require.NoError(t, st.Close())
			ctx := t.Context()
			for _, limit := range []int{-1, 0, 1} {
				_, err := st.ScanAt(ctx, nil, nil, limit, 1)
				require.ErrorIs(t, err, pebble.ErrClosed)
				_, err = st.ScanKeysAt(ctx, nil, nil, limit, 1)
				require.ErrorIs(t, err, pebble.ErrClosed)
				_, err = st.ReverseScanAt(ctx, nil, nil, limit, 1)
				require.ErrorIs(t, err, pebble.ErrClosed)
				_, err = st.ReverseScanKeyRowsAt(ctx, nil, nil, limit, 1)
				require.ErrorIs(t, err, pebble.ErrClosed)

				for _, budget := range []int{-1, 0, 1} {
					_, _, err = st.ScanAtPhysicalLimit(ctx, nil, nil, limit, budget, 1)
					require.ErrorIs(t, err, pebble.ErrClosed)
					_, _, err = st.ReverseScanAtPhysicalLimit(ctx, nil, nil, limit, budget, 1)
					require.ErrorIs(t, err, pebble.ErrClosed)
				}
			}
		})
	}
}

func checkFencedRestoreOperations(t *testing.T, st *pebbleStore) {
	t.Helper()
	for range 2 {
		_, present, err := st.LastAppliedIndex()
		require.Error(t, err)
		require.False(t, present)
		require.ErrorIs(t, st.Restore(bytes.NewReader(nil)), err)
		require.ErrorIs(t, st.SetDurableAppliedIndex(10), err)
		_, controlErr := st.ReadRaftControlMetadata(t.Context(), []byte("marker"))
		require.ErrorIs(t, controlErr, err)
		for name, op := range map[string]func() error{
			"snapshot": func() error { _, e := st.Snapshot(); return e },
			"sst-snapshot": func() error {
				st.sstIngestSnapshots = true
				defer func() { st.sstIngestSnapshots = false }()
				_, e := st.Snapshot()
				return e
			},
			"owner-snapshot": func() error { _, e := st.CaptureOwnerSnapshot(); return e },
			"apply": func() error {
				return st.ApplyRaftEntry(t.Context(), 11, func(context.Context) error { return errors.New("called apply callback") })
			},
			"get":              func() error { _, e := st.GetAt(t.Context(), []byte("key"), 1); return e },
			"put":              func() error { return st.PutAt(t.Context(), []byte("key"), []byte("value"), 1, 0) },
			"scan":             func() error { _, e := st.ScanAt(t.Context(), nil, nil, 0, 1); return e },
			"reverse-scan":     func() error { _, e := st.ReverseScanAt(t.Context(), nil, nil, 0, 1); return e },
			"physical-scan":    func() error { _, _, e := st.ScanAtPhysicalLimit(t.Context(), nil, nil, 1, 0, 1); return e },
			"batch-get-empty":  func() error { _, e := st.GetAtBatch(t.Context(), nil, 1); return e },
			"stage-control":    func() error { return st.StageRaftControlMetadata(t.Context(), []byte("marker"), []byte("value")) },
			"decision-history": func() error { return st.CheckTxnDecisionHistory(t.Context(), []byte("key")) },
			"checkpoint":       func() error { _, _, e := st.LoadEncryptionSnapshotCheckpoint(); return e },
			"export":           func() error { _, e := st.ExportVersions(t.Context(), ExportVersionsOptions{}); return e },
			"chunk-list":       func() error { _, e := st.ListLocalChunkBlobs(t.Context()); return e },
			"compact":          func() error { return st.Compact(t.Context(), 1) },
			"admission":        func() error { _, e := st.MigrationServingSummary(t.Context()); return e },
			"registry": func() error {
				reg, e := WriterRegistryFor(st)
				require.NoError(t, e)
				_, _, e = reg.GetRegistryRow([]byte("key"))
				return e
			},
		} {
			t.Run(name, func(t *testing.T) { require.ErrorIs(t, op(), err) })
		}
		st.SetMinRetainedTS(12)
		require.Zero(t, st.MinRetainedTS())
	}
}

func TestPebbleLifecycleRotatedResolvedParent(t *testing.T) {
	for _, phase := range []string{"swap", "recovery"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
			moved := filepath.Join(root, "moved")
			for parent, index := range map[string]uint64{a: 4, b: 99} {
				st := openSSTSnapshotTestStore(t, filepath.Join(parent, "db"))
				require.NoError(t, st.SetDurableAppliedIndex(index))
				require.NoError(t, st.Close())
			}
			alias := filepath.Join(root, "alias")
			require.NoError(t, os.Symlink(a, alias))
			rotate := func() {
				require.NoError(t, os.Rename(a, moved))
				require.NoError(t, os.Symlink(b, a))
			}
			if phase == "swap" {
				st := openSSTSnapshotTestStore(t, filepath.Join(alias, "db"))
				rename := st.renameRestoreDir
				var decoyPath string
				st.renameRestoreDir = func(from, to string) error {
					if from == st.dir {
						stages, err := filepath.Glob(filepath.Join(restoreWorkDir(filepath.Join(a, "db")), "pebble-native-*"))
						require.NoError(t, err)
						require.Len(t, stages, 1)
						// A pathname-based installer can consume this unrelated directory.
						decoy := filepath.Join(restoreWorkDir(filepath.Join(b, "db")), filepath.Base(stages[0]))
						require.NoError(t, os.MkdirAll(decoy, 0700))
						decoyPath = decoy
						rotate()
					}
					return rename(from, to)
				}
				require.NoError(t, st.Restore(bytes.NewReader(nil)))
				require.NoError(t, st.Close())
				require.DirExists(t, decoyPath)
			} else {
				for _, parent := range []string{a, b} {
					dir := filepath.Join(parent, "db")
					require.NoError(t, os.Rename(dir, dir+"-restore-backup-old"))
				}
				owner, err := AcquirePebbleLifecycle(filepath.Join(alias, "db"))
				require.NoError(t, err)
				rotate()
				_, _ = owner.RecoverExisting(true)
				require.NoError(t, owner.Close())
				require.NoDirExists(t, filepath.Join(b, "db"))
			}
			for range 2 {
				other := openSSTSnapshotTestStore(t, filepath.Join(b, "db"))
				index, present := raftEntryAppliedIndex(t, other)
				require.True(t, present)
				require.EqualValues(t, 99, index)
				require.NoError(t, other.Close())
			}
		})
	}
}

func TestPebbleLifecycleCreateNestedParentThroughAlias(t *testing.T) {
	root := t.TempDir()
	canonical := filepath.Join(root, "canonical")
	require.NoError(t, os.Mkdir(canonical, dirPerms))
	alias := filepath.Join(root, "alias")
	require.NoError(t, os.Symlink(canonical, alias))

	owner, err := AcquirePebbleLifecycle(alias + "/a/./b/db")
	require.NoError(t, err)
	defer owner.Close()
	_, err = AcquirePebbleLifecycle(filepath.Join(canonical, "a", "b", "db"))
	require.ErrorIs(t, err, fileutil.ErrLocked)
}

func TestPebbleLifecycleRejectsTraversalInMissingParent(t *testing.T) {
	root := t.TempDir()
	path := root + "/missing/../new/db"
	_, err := AcquirePebbleLifecycle(path)
	require.Error(t, err)
	require.NoDirExists(t, filepath.Join(root, "missing"))
	require.NoDirExists(t, filepath.Join(root, "new"))
}
