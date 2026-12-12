package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2/sstable"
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

func TestSSTExportCompressionPolicy(t *testing.T) {
	t.Parallel()
	require.Nil(t, sstExportCompression(false))
	require.Same(t, sstable.NoCompression, sstExportCompression(true))
}

func TestRestoreOwnedStageGenerationExchange(t *testing.T) {
	for name, sst := range map[string]bool{"native": false, "sst": true} {
		t.Run(name, func(t *testing.T) {
			src := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "source"))
			src.sstIngestSnapshots = sst
			require.NoError(t, src.PutAt(t.Context(), []byte("row"), []byte("received"), 7, 0))
			stream := externalTestSnapshot(t, src)
			if sst {
				require.True(t, bytes.HasPrefix(stream, pebbleSSTIngestSnapshotMagic[:]))
			}
			parent := t.TempDir()
			alias := filepath.Join(t.TempDir(), "parent")
			require.NoError(t, os.Symlink(parent, alias))
			dir := filepath.Join(parent, "live")
			dst := openSSTSnapshotTestStore(t, filepath.Join(alias, "live"))
			// Publication must still reach the pinned parent after the alias moves.
			require.NoError(t, os.Remove(alias))
			decoy := t.TempDir()
			require.NoError(t, os.Symlink(decoy, alias))
			completed := false
			stamp := []byte("test generation")
			require.NoError(t, dst.RestoreRaftSnapshotGeneration(bytes.NewReader(stream), 8, stamp, func() error {
				completed = true
				return nil
			}))
			require.True(t, completed)
			entries, err := os.ReadDir(decoy)
			require.NoError(t, err)
			require.Empty(t, entries)
			got, err := dst.GetAt(t.Context(), []byte("row"), 7)
			require.NoError(t, err)
			require.Equal(t, []byte("received"), got)
			installed, err := os.ReadFile(filepath.Join(dir, atomicdir.SnapshotGenerationFile))
			require.NoError(t, err)
			require.Equal(t, stamp, installed)
			require.DirExists(t, filepath.Join(filepath.Dir(dir), atomicdir.SnapshotGenerationSwapDir))
		})
	}
}

func TestMoveRaftSnapshotCandidateRequiresOwnedStage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "live")
	require.NoError(t, os.Mkdir(dir, 0700))
	stage, err := newRestoreStage(dir, "sst-ingest-")
	require.NoError(t, err)
	work := restoreWorkDir(dir)
	exchange := filepath.Join(filepath.Dir(dir), atomicdir.SnapshotGenerationSwapDir)
	unowned := filepath.Join(work, "other")
	require.NoError(t, os.Mkdir(unowned, 0700))
	require.ErrorContains(t, moveRaftSnapshotCandidate(dir, unowned, exchange), "unowned")
	require.DirExists(t, unowned)
	require.NoDirExists(t, exchange)
	require.NoError(t, moveRaftSnapshotCandidate(dir, stage, exchange))
	require.NoDirExists(t, stage)
	require.DirExists(t, exchange)
	require.DirExists(t, unowned)
}

func withSSTIngestTargetFileBytesForTest(target uint64) PebbleStoreOption {
	return func(store *pebbleStore) {
		store.sstIngestTargetFileBytes = target
	}
}

func writeSSTSnapshotTestData(t *testing.T, store *pebbleStore) {
	t.Helper()
	ctx := context.Background()
	timestamps := []uint64{10, 11, 12, 13}
	for i, key := range []string{"alpha", "bravo", "charlie", "delta"} {
		value := strings.Repeat(key, 32)
		require.NoError(t, store.PutAt(ctx, []byte(key), []byte(value), timestamps[i], 0))
	}
	require.NoError(t, store.SetDurableAppliedIndex(77))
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

func TestPebbleStoreSSTIngestSnapshotRoundTrip(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	src := openSSTSnapshotTestStore(
		t,
		filepath.Join(t.TempDir(), "src"),
		WithSSTIngestSnapshots(true),
		withSSTIngestTargetFileBytesForTest(128),
	)
	writeSSTSnapshotTestData(t, src)

	snapshot, err := src.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	sstSnapshot, ok := snapshot.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	checkpointDir := sstSnapshot.checkpointDir
	var scratch snapshotScratchFiles
	sstSnapshot.newWritable = scratch.record(sstSnapshot.newWritable)
	require.DirExists(t, checkpointDir)

	// This write happens after the checkpoint and must not leak into the image.
	require.NoError(t, src.PutAt(context.Background(), []byte("late"), []byte("not-in-snapshot"), 99, 0))
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.Equal(t, pebbleSSTIngestSnapshotMagic[:], raw.Bytes()[:len(pebbleSSTIngestSnapshotMagic)])

	reader := bytes.NewReader(raw.Bytes())
	manifest, err := readPebbleSSTIngestManifest(reader)
	require.NoError(t, err)
	scratch.requireFinished(t, manifest, 1)
	exports, err := filepath.Glob(filepath.Join(checkpointDir, "sst-export-*"))
	require.NoError(t, err)
	require.Empty(t, exports)
	require.GreaterOrEqual(t, manifest.EntryCount, uint64(4))
	require.NotNil(t, manifest.AppliedIndex)
	require.Equal(t, uint64(77), *manifest.AppliedIndex)

	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.PutAt(context.Background(), []byte("old"), []byte("remove-me"), 1, 0))
	require.NoError(t, dst.Restore(iotest.OneByteReader(bytes.NewReader(raw.Bytes()))))

	for _, key := range []string{"alpha", "bravo", "charlie", "delta"} {
		value, getErr := dst.GetAt(context.Background(), []byte(key), 100)
		require.NoError(t, getErr)
		require.Equal(t, strings.Repeat(key, 32), string(value))
	}
	_, err = dst.GetAt(context.Background(), []byte("late"), 100)
	require.ErrorIs(t, err, ErrKeyNotFound)
	_, err = dst.GetAt(context.Background(), []byte("old"), 100)
	require.ErrorIs(t, err, ErrKeyNotFound)
	applied, present, err := dst.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, uint64(77), applied)

	require.NoError(t, snapshot.Close())
	require.NoDirExists(t, checkpointDir)
}

func TestPebbleStoreEncryptedSSTIngestSnapshotRoundTrip(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	const keyID = uint32(7)
	ks := encryption.NewKeystore()
	require.NoError(t, ks.Set(keyID, bytes.Repeat([]byte{0x47}, encryption.KeySize)))
	cipher, err := encryption.NewCipher(ks)
	require.NoError(t, err)
	encryptionOption := func(epoch uint16) PebbleStoreOption {
		return WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, epoch), func() (uint32, bool) {
			return keyID, true
		})
	}

	src := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "src"),
		WithSSTIngestSnapshots(true), encryptionOption(1))
	writeSSTSnapshotTestData(t, src)
	raw, snapshot := snapshotBytesForTest(t, src)
	sstSnapshot, ok := snapshot.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	require.True(t, sstSnapshot.disableCompression)
	require.NoError(t, snapshot.Close())

	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"), encryptionOption(2))
	require.NoError(t, dst.Restore(bytes.NewReader(raw)))
	value, err := dst.GetAt(context.Background(), []byte("alpha"), 100)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("alpha", 32), string(value))
}

func TestPebbleStoreSSTIngestSnapshotCorruptionPreservesDestination(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	src := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "src"), WithSSTIngestSnapshots(true))
	writeSSTSnapshotTestData(t, src)
	raw, snapshot := snapshotBytesForTest(t, src)
	require.NoError(t, snapshot.Close())

	manifestLen, err := internalutil.Uint64ToInt(binary.BigEndian.Uint64(raw[len(pebbleSSTIngestSnapshotMagic):]))
	require.NoError(t, err)
	dataOffset := len(pebbleSSTIngestSnapshotMagic) + 8 + sstIngestSnapshotDigestBytes + manifestLen
	require.Less(t, dataOffset, len(raw))

	tests := []struct {
		name    string
		corrupt func([]byte) []byte
	}{
		{"manifest digest", func(corrupt []byte) []byte {
			manifestOffset := len(pebbleSSTIngestSnapshotMagic) + 8 + sstIngestSnapshotDigestBytes
			corrupt[manifestOffset] ^= 0x01
			return corrupt
		}},
		{"file digest", func(corrupt []byte) []byte {
			corrupt[dataOffset] ^= 0x01
			return corrupt
		}},
		{"truncated file", func(corrupt []byte) []byte {
			return corrupt[:len(corrupt)-1]
		}},
		{"trailing bytes", func(corrupt []byte) []byte {
			return append(corrupt, 0x01)
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			corrupt := append([]byte(nil), raw...)
			corrupt = test.corrupt(corrupt)
			dstDir := filepath.Join(t.TempDir(), "dst")
			dst := openSSTSnapshotTestStore(t, dstDir)
			require.NoError(t, dst.PutAt(context.Background(), []byte("sentinel"), []byte("keep"), 5, 0))
			require.Error(t, dst.Restore(bytes.NewReader(corrupt)))
			value, err := dst.GetAt(context.Background(), []byte("sentinel"), 10)
			require.NoError(t, err)
			require.Equal(t, []byte("keep"), value)
			matches, err := filepath.Glob(dstDir + "-sst-*")
			require.NoError(t, err)
			require.Empty(t, matches)
		})
	}
}

func TestPebbleStoreSSTIngestSnapshotFallsBackBeforeStreaming(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	src := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "src"), WithSSTIngestSnapshots(true))
	writeSSTSnapshotTestData(t, src)
	snapshot, err := src.Snapshot()
	require.NoError(t, err)
	sstSnapshot, ok := snapshot.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	require.NoError(t, os.RemoveAll(sstSnapshot.checkpointDir))

	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.Equal(t, pebbleSnapshotMagic[:], raw.Bytes()[:len(pebbleSnapshotMagic)])

	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	value, err := dst.GetAt(context.Background(), []byte("alpha"), 100)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("alpha", 32), string(value))
	require.NoError(t, snapshot.Close())
}

func TestPebbleStoreCleansStaleSSTSnapshotArtifacts(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	interruptedRestore := func(t *testing.T) (dir, backup string) {
		t.Helper()
		dir = filepath.Join(t.TempDir(), "fsm.db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(t.Context(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())
		backup = dir + "-restore-backup-pending-interrupted"
		require.NoError(t, markPebbleOwner(dir, restoreBackupIdentity(dir, backup)))
		require.NoError(t, os.Rename(dir, backup))
		require.NoError(t, markRestoreRollback(backup))
		return dir, backup
	}
	newCandidate := func(t *testing.T, dir, backup string) string {
		t.Helper()
		path := dir + "-candidate"
		candidate := openSSTSnapshotTestStore(t, path)
		require.NoError(t, candidate.PutAt(t.Context(), []byte("replacement"), []byte("discard"), 9, 0))
		require.NoError(t, candidate.Close())
		require.NoError(t, markPebbleOwner(path, "candidate/"+filepath.Base(backup)))
		return path
	}
	checkRollback := func(t *testing.T, dir, backup string) {
		t.Helper()
		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(t.Context(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		_, err = restored.GetAt(t.Context(), []byte("replacement"), 10)
		require.ErrorIs(t, err, ErrKeyNotFound)
		require.NoDirExists(t, backup)
		require.NoDirExists(t, restoreWorkDir(dir))
	}

	t.Run("recovers backup when an owned candidate is empty", func(t *testing.T) {
		dir, backup := interruptedRestore(t)
		require.NoError(t, os.Mkdir(dir, 0o700))
		require.NoError(t, markPebbleOwner(dir, "candidate/"+filepath.Base(backup)))
		checkRollback(t, dir, backup)
	})
	t.Run("preserves an unowned empty live directory", func(t *testing.T) {
		dir, backup := interruptedRestore(t)
		require.NoError(t, os.Mkdir(dir, 0o700))
		restored, err := NewPebbleStore(dir)
		require.Nil(t, restored)
		require.ErrorContains(t, err, "unexpected live Pebble database during restore rollback")
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Empty(t, entries)
		require.DirExists(t, backup)
	})
	t.Run("recovers backup after candidate quarantine", func(t *testing.T) {
		dir, backup := interruptedRestore(t)
		candidate := newCandidate(t, dir, backup)
		rejected := filepath.Join(restoreWorkDir(backup), "rollback", "rejected")
		require.NoError(t, os.Rename(candidate, rejected))
		checkRollback(t, dir, backup)
	})
	t.Run("pending backup wins over a complete but unaccepted candidate", func(t *testing.T) {
		dir, backup := interruptedRestore(t)
		staleStable := dir + "-restore-backup-stable-older"
		require.NoError(t, os.Mkdir(staleStable, 0o700))
		candidate := newCandidate(t, dir, backup)
		require.NoError(t, os.Rename(candidate, dir))
		checkRollback(t, dir, backup)
		require.DirExists(t, staleStable)
	})
	t.Run("recovers interrupted swap", func(t *testing.T) {
		dir, backup := interruptedRestore(t)
		checkRollback(t, dir, backup)
	})

	t.Run("removes owned stale artifacts and preserves unowned evidence", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm[1].db")
		original := openSSTSnapshotTestStore(t, dir)
		require.NoError(t, original.PutAt(t.Context(), []byte("sentinel"), []byte("keep"), 5, 0))
		require.NoError(t, original.Close())

		stale := []string{
			dir + "-sst-checkpoint-stale",
			dir + "-sst-ingest-stale",
			dir + "-sst-receive-stale",
			dir + "-native-v2-stale",
			dir + "-snapshot-v2-stale",
			dir + "-restore-reservation-stale",
		}
		for _, path := range stale {
			require.NoError(t, os.Mkdir(path, 0o700))
			identity := snapshotArtifactIdentity(path, strings.TrimSuffix(filepath.Base(path), "stale"))
			require.NoError(t, markPebbleOwner(path, identity))
		}
		accepted := dir + "-restore-backup-accepted"
		require.NoError(t, os.Mkdir(accepted, 0o700))
		require.NoError(t, markPebbleOwner(accepted, restoreBackupIdentity(dir, accepted)))
		require.NoError(t, markRestoreRollback(accepted))
		require.NoError(t, acceptRestore(accepted, syncRestoreDirectory))

		unownedBackup := dir + "-restore-backup-unowned"
		unownedDiscard := dir + "-restore-discard-stale"
		unowned := []string{unownedBackup, unownedDiscard}
		for _, path := range unowned {
			require.NoError(t, os.Mkdir(path, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(path, "evidence"), []byte("keep"), 0o600))
		}
		// Exercise an accepted backup name without operation-specific ownership.
		require.NoError(t, markRestoreRollback(unownedBackup))
		require.NoError(t, acceptRestore(unownedBackup, syncRestoreDirectory))
		discardIdentity := snapshotArtifactIdentity(unownedDiscard, filepath.Base(dir)+"-restore-discard-")
		require.NoError(t, markPebbleOwner(unownedDiscard, discardIdentity))

		restored := openSSTSnapshotTestStore(t, dir)
		value, err := restored.GetAt(t.Context(), []byte("sentinel"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
		for _, path := range stale {
			require.NoDirExists(t, path)
		}
		require.NoDirExists(t, accepted)
		require.NoDirExists(t, restoreWorkDir(dir))
		for _, path := range unowned {
			evidence, err := os.ReadFile(filepath.Join(path, "evidence"))
			require.NoError(t, err)
			require.Equal(t, []byte("keep"), evidence)
		}
	})

	t.Run("preserves ambiguous restore backups", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		backups := []string{
			dir + "-restore-backup-first",
			dir + "-restore-backup-second",
		}
		for _, backup := range backups {
			require.NoError(t, os.Mkdir(backup, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(backup, "evidence"), []byte("keep"), 0o600))
		}
		restored, err := NewPebbleStore(dir)
		require.Nil(t, restored)
		require.ErrorContains(t, err, "2 restore backups")
		for _, backup := range backups {
			evidence, err := os.ReadFile(filepath.Join(backup, "evidence"))
			require.NoError(t, err)
			require.Equal(t, []byte("keep"), evidence)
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

func TestSnapshotSwapPreservesUnownedBackupLikeDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "destination")
	destination := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, destination.PutAt(t.Context(), []byte("old"), []byte("value"), 4, 0))
	stale := dir + "-restore-backup-stable-older"
	require.NoError(t, os.Mkdir(stale, 0o700))
	source := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "source"))
	require.NoError(t, source.PutAt(t.Context(), []byte("incoming"), []byte("value"), 5, 0))
	raw := externalTestSnapshot(t, source)
	require.NoError(t, destination.Restore(bytes.NewReader(raw)))
	require.DirExists(t, stale, "a backup-like name does not prove ownership")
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

func TestSSTIngestSnapshotConfigurationAndManifestValidation(t *testing.T) {
	t.Parallel()
	require.False(t, resolveSSTIngestSnapshots(""))
	require.False(t, resolveSSTIngestSnapshots("invalid"))
	require.True(t, resolveSSTIngestSnapshots(" true "))
	require.True(t, resolveSSTIngestSnapshots("1"))

	manifest := pebbleSSTIngestManifest{
		Version:        sstIngestSnapshotVersion,
		TotalFileBytes: 1,
		Files: []pebbleSSTIngestFileMeta{{
			Name:     "../escape.sst",
			Size:     1,
			SHA256:   strings.Repeat("0", 64),
			Smallest: []byte("a"),
			Largest:  []byte("b"),
		}},
	}
	require.Error(t, validateSSTIngestManifest(manifest))
}

func TestSSTIngestManifestRejectsNegativeLength(t *testing.T) {
	t.Parallel()

	var stream bytes.Buffer
	stream.Write(pebbleSSTIngestSnapshotMagic[:])
	require.NoError(t, binary.Write(&stream, binary.BigEndian, int64(-1)))

	_, err := readPebbleSSTIngestManifest(&stream)
	require.ErrorContains(t, err, "invalid SST ingest manifest length")
}

func TestCountingWriterRejectsShortWrites(t *testing.T) {
	t.Parallel()
	var dst shortWriteBuffer
	writer := &countingWriter{w: &dst}
	n, err := writer.Write([]byte("transport"))
	require.Equal(t, 1, n)
	require.ErrorIs(t, err, io.ErrShortWrite)
}
