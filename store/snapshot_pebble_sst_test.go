package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
)

type shortWriteBuffer struct {
	bytes.Buffer
}

func (w *shortWriteBuffer) Write(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return w.Buffer.Write(p)
}

func openSSTSnapshotTestStore(t *testing.T, dir string, opts ...PebbleStoreOption) *pebbleStore {
	t.Helper()
	mvcc, err := NewPebbleStore(dir, opts...)
	require.NoError(t, err)
	store, ok := mvcc.(*pebbleStore)
	require.True(t, ok)
	t.Cleanup(func() {
		if store.db != nil {
			require.NoError(t, store.Close())
		}
	})
	return store
}

func snapshotBytesForTest(t *testing.T, store *pebbleStore) ([]byte, Snapshot) {
	t.Helper()
	snapshot, err := store.Snapshot()
	require.NoError(t, err)
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	return raw.Bytes(), snapshot
}

func TestPebbleStoreCleansStaleSSTSnapshotArtifacts(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	t.Run("recovers backup when interrupted deletion leaves an empty live directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		original.db = nil
		backup := dir + "-restore-backup-interrupted"
		require.NoError(t, os.Rename(dir, backup))
		require.NoError(t, os.Mkdir(dir, 0o700))
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(context.Background(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		require.NoDirExists(t, backup)
	})
	t.Run("recovers backup after candidate quarantine", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		original.db = nil
		backup := dir + "-restore-backup-interrupted"
		require.NoError(t, os.Rename(dir, backup))
		discard := dir + "-restore-discard-interrupted"
		candidate := openSSTSnapshotTestStore(t, discard)
		require.NoError(t, candidate.PutAt(context.Background(), []byte("replacement"), []byte("discard"), 9, 0))
		require.NoError(t, candidate.Close())
		candidate.db = nil
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(context.Background(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		require.NoDirExists(t, backup)
		require.NoDirExists(t, discard)
	})
	t.Run("pending backup wins over a complete but unverified candidate", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		original.db = nil
		backup := dir + "-restore-backup-pending-interrupted"
		require.NoError(t, os.Rename(dir, backup))
		staleStable := dir + "-restore-backup-stable-older"
		require.NoError(t, os.Mkdir(staleStable, 0o700))
		candidateDir := dir + "-candidate"
		candidate := openSSTSnapshotTestStore(t, candidateDir)
		require.NoError(t, candidate.PutAt(context.Background(), []byte("replacement"), []byte("discard"), 9, 0))
		require.NoError(t, candidate.Close())
		candidate.db = nil
		require.NoError(t, os.Rename(candidateDir, dir))
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(context.Background(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		_, err = restored.GetAt(context.Background(), []byte("replacement"), 10)
		require.ErrorIs(t, err, ErrKeyNotFound)
		require.NoDirExists(t, backup)
		require.NoDirExists(t, staleStable)
		discards, err := filepath.Glob(dir + "-restore-discard-*")
		require.NoError(t, err)
		require.Empty(t, discards)
	})
	t.Run("recovers interrupted swap", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		original.db = nil

		backup := dir + "-restore-backup-interrupted"
		require.NoError(t, os.Rename(dir, backup))
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(context.Background(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		require.NoDirExists(t, backup)
	})

	t.Run("removes stale artifacts around live store", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm[1].db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		original.db = nil

		stale := []string{
			dir + "-sst-checkpoint-stale",
			dir + "-sst-ingest-stale",
			dir + "-sst-receive-stale",
			dir + "-native-v2-stale",
			dir + "-snapshot-v2-stale",
			dir + "-restore-backup-stale",
			dir + "-restore-discard-stale",
			dir + "-restore-reservation-stale",
		}
		for _, path := range stale {
			require.NoError(t, os.MkdirAll(path, 0755))
		}
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(context.Background(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		for _, path := range stale {
			require.NoDirExists(t, path)
		}
	})

	t.Run("preserves ambiguous restore backups", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		backups := []string{
			dir + "-restore-backup-first",
			dir + "-restore-backup-second",
		}
		for _, backup := range backups {
			require.NoError(t, os.MkdirAll(backup, 0755))
		}
		require.Error(t, cleanupPebbleSnapshotArtifacts(dir))
		for _, backup := range backups {
			require.DirExists(t, backup)
		}
		require.NoDirExists(t, dir)
	})
}

func TestSnapshotBackupPromotionUsesStoreBasename(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "restore-backup-pending-parent")
	require.NoError(t, os.Mkdir(parent, 0o700))
	dir := filepath.Join(parent, "fsm-restore-backup-pending-name")
	backup, err := makeSnapshotRestoreBackup(dir, true)
	require.NoError(t, err)
	require.NoDirExists(t, backup, "a reservation must not look like a usable backup")
	require.NoError(t, os.Mkdir(backup, 0o700))
	stable, err := commitSnapshotRestoreBackup(dir, backup, true)
	require.NoError(t, err)
	require.Equal(t, parent, filepath.Dir(stable))
	require.True(t, strings.HasPrefix(filepath.Base(stable), filepath.Base(dir)+"-restore-backup-stable-"))
	require.NoDirExists(t, backup)
	require.DirExists(t, stable)
}

func TestSnapshotSwapRemovesOlderStableBackupBeforePendingSwap(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "destination")
	destination := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, destination.PutAt(t.Context(), []byte("old"), []byte("value"), 4, 0))
	stale := dir + "-restore-backup-stable-older"
	require.NoError(t, os.Mkdir(stale, 0o700))
	source := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "source"))
	require.NoError(t, source.PutAt(t.Context(), []byte("incoming"), []byte("value"), 5, 0))
	raw := externalTestSnapshot(t, source)
	require.NoError(t, destination.Restore(bytes.NewReader(raw)))
	require.NoDirExists(t, stale)
	value, err := destination.GetAt(t.Context(), []byte("incoming"), 5)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)
}

func TestRaftSnapshotCandidateRejectionLeavesOriginalAndWALUnchanged(t *testing.T) {
	source := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "source"))
	require.NoError(t, source.PutAt(t.Context(), []byte("incoming"), []byte("candidate"), 9, 0))
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	defer snapshot.Close()
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)

	destination := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "destination"))
	require.NoError(t, destination.PutAt(t.Context(), []byte("original"), []byte("keep"), 5, 0))
	committed := false
	validated := false
	err = destination.RestoreWithRaftSnapshotCommitAtCheckedWithCandidateValidation(
		bytes.NewReader(payload.Bytes()), 10, func() error { committed = true; return nil },
		encryption.SnapshotCheckpoint{}, func(candidate MVCCStore) error {
			validated = true
			value, readErr := candidate.GetAt(t.Context(), []byte("incoming"), 10)
			require.NoError(t, readErr)
			require.Equal(t, []byte("candidate"), value)
			return ErrInvalidImportVersion
		})
	require.ErrorIs(t, err, ErrInvalidImportVersion)
	require.True(t, validated)
	require.False(t, committed)
	value, err := destination.GetAt(t.Context(), []byte("original"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), value)
	err = destination.RestoreWithRaftSnapshotCommitAtCheckedWithCandidateValidation(
		bytes.NewReader(payload.Bytes()), 10, func() error { return ErrInvalidImportVersion },
		encryption.SnapshotCheckpoint{}, func(MVCCStore) error { return nil })
	require.ErrorIs(t, err, ErrInvalidImportVersion)
	_, err = destination.GetAt(t.Context(), []byte("original"), 10)
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
}

func TestSwapInTempDBRollsBackOnMetadataFailure(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	parent := t.TempDir()
	dstDir := filepath.Join(parent, "dst")
	dst := openSSTSnapshotTestStore(t, dstDir)
	require.NoError(t, dst.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))

	tmpDir, err := makeSiblingTempDir(dstDir, "test-replacement")
	require.NoError(t, err)
	replacement, err := NewPebbleStore(tmpDir)
	require.NoError(t, err)
	require.NoError(t, replacement.PutAt(context.Background(), []byte("replacement"), []byte("discard"), 9, 0))
	require.NoError(t, replacement.Close())

	dst.maintenanceMu.Lock()
	dst.dbMu.Lock()
	dst.mtx.Lock()
	err = dst.swapInTempDBWithMetadata(tmpDir, &pebbleSnapshotMetadata{LastCommitTS: 999}, nil)
	dst.mtx.Unlock()
	dst.dbMu.Unlock()
	dst.maintenanceMu.Unlock()
	require.Error(t, err)

	value, err := dst.GetAt(context.Background(), []byte("sentinel"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), value)
	_, err = dst.GetAt(context.Background(), []byte("replacement"), 10)
	require.ErrorIs(t, err, ErrKeyNotFound)
	matches, err := filepath.Glob(dstDir + "-restore-backup-*")
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestCountingWriterRejectsShortWrites(t *testing.T) {
	t.Parallel()
	var dst shortWriteBuffer
	writer := &countingWriter{w: &dst}
	n, err := writer.Write([]byte("transport"))
	require.Equal(t, 1, n)
	require.ErrorIs(t, err, io.ErrShortWrite)
}
