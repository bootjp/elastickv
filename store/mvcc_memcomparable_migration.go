package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	mvccV2CandidateDir = ".fsm-memcomparable-v2"
	mvccV2FormatFile   = "ELASTICKV-MVCC-FORMAT"
	mvccV2BuildFile    = "ELASTICKV-MVCC-BUILD"
	mvccV2BuildIntent  = "elastickv/mvcc-v2/candidate-build\n"
)

// MemComparableMigrationCut identifies the offline Raft cut supplied by the
// caller. It is recorded on the candidate for revalidation, not authorization
// to serve the candidate as a Raft replica.
type MemComparableMigrationCut struct {
	AppliedIndex uint64 `json:"applied_index"`
	RaftDigest   string `json:"raft_digest"`
}

type MemComparableMigrationResult struct {
	Path              string                    `json:"path"`
	Format            string                    `json:"format"`
	Cut               MemComparableMigrationCut `json:"cut"`
	Rows              uint64                    `json:"rows"`
	SourceBytes       uint64                    `json:"source_bytes"`
	CandidateBytes    uint64                    `json:"candidate_bytes"`
	SourceDigest      string                    `json:"source_digest"`
	CandidateDigest   string                    `json:"candidate_digest"`
	ReplayGeneration  string                    `json:"replay_generation,omitempty"`
	ReplayActivation  uint64                    `json:"replay_activation,omitempty"`
	ProtectedEvidence string                    `json:"protected_evidence,omitempty"`
}

// PrepareMemComparableMigration converts a plaintext v1 FSM at an already
// recovered Raft cut. The caller must hold the offline group ownership for the
// entire operation. Pebble also holds the source database lock while it checks
// the source and publishes the candidate. The active path is left in place.
func PrepareMemComparableMigration(ctx context.Context, groupDir string, cut MemComparableMigrationCut) (result MemComparableMigrationResult, err error) {
	if err := ctx.Err(); err != nil {
		return result, errors.WithStack(err)
	}
	digest, digestErr := hex.DecodeString(cut.RaftDigest)
	if cut.AppliedIndex == 0 || digestErr != nil || len(digest) != sha256.Size {
		return result, errors.New("MVCC migration requires a verified nonempty Raft cut")
	}
	active := filepath.Join(groupDir, "fsm.db")
	if err := validateOfflineMigrationSource(active); err != nil {
		return result, err
	}
	var source *pebble.DB
	source, err = openMigrationDB(active, nil, true)
	if err != nil {
		return result, errors.Wrap(err, "open v1 migration source")
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	index, err := migrationAppliedIndex(source, metaAppliedIndexBytes)
	if err != nil {
		return result, err
	}
	if index != cut.AppliedIndex {
		return result, errors.WithStack(errors.Newf("FSM applied index %d differs from the offline Raft commit %d", index, cut.AppliedIndex))
	}
	return prepareMemComparableCandidate(ctx, groupDir, source, cut)
}

func validateOfflineMigrationSource(active string) error {
	if err := recoverPebbleRestoreBackup(active); err != nil {
		return err
	}
	if exists, err := migrationDirectoryExists(active); err != nil {
		return err
	} else if !exists {
		return errors.New("migration source fsm.db is absent")
	}
	if _, err := atomicdir.Lstat(filepath.Join(active, mvccV2FormatFile)); err == nil {
		return errors.New("migration source already has an MVCC format record")
	} else if !errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(err)
	}
	return nil
}

func migrationDirectoryExists(path string) (bool, error) {
	info, err := atomicdir.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if !info.IsDir() {
		return false, errors.WithStack(errors.Newf("expected an ordinary directory at %s", path))
	}
	return true, nil
}

func migrationAppliedIndex(db *pebble.DB, key []byte) (uint64, error) {
	value, closer, err := db.Get(key)
	if err != nil {
		return 0, errors.Wrap(err, "read migration applied index")
	}
	defer closer.Close()
	if len(value) != timestampSize {
		return 0, errors.New("invalid migration applied index")
	}
	return binary.LittleEndian.Uint64(value), nil
}

func openMigrationDB(dir string, comparer *pebble.Comparer, readOnly bool) (*pebble.DB, error) {
	opts, cache := defaultPebbleOptionsWithCache(false)
	defer cache.Unref()
	opts.Comparer = comparer
	opts.ReadOnly = readOnly
	opts.ErrorIfNotExists = readOnly
	opts.ErrorIfExists = !readOnly
	db, err := pebble.Open(dir, opts)
	return db, errors.WithStack(err)
}

func prepareMemComparableCandidate(ctx context.Context, groupDir string, source *pebble.DB, cut MemComparableMigrationCut) (MemComparableMigrationResult, error) {
	final := filepath.Join(groupDir, mvccV2CandidateDir)
	if exists, err := migrationDirectoryExists(final); err != nil {
		return MemComparableMigrationResult{}, err
	} else if exists {
		result, err := verifyPublishedMigration(ctx, source, final, cut)
		return result, errors.Join(err, syncPebbleDirectory(groupDir))
	}
	stage := final + ".building"
	if _, err := migrationDirectoryExists(stage); err != nil {
		return MemComparableMigrationResult{}, err
	}
	if _, err := atomicdir.Lstat(filepath.Join(stage, mvccV2FormatFile)); err == nil {
		result, err := verifyPublishedMigration(ctx, source, stage, cut)
		if err != nil {
			return MemComparableMigrationResult{}, err
		}
		return publishMemComparableCandidate(ctx, groupDir, stage, final, result)
	} else if !errors.Is(err, os.ErrNotExist) {
		return MemComparableMigrationResult{}, errors.WithStack(err)
	}
	if err := startMigrationCandidate(stage); err != nil {
		return MemComparableMigrationResult{}, err
	}
	result, err := buildMemComparableCandidate(ctx, source, stage, cut, nil)
	if err != nil {
		return MemComparableMigrationResult{}, err
	}
	return publishMemComparableCandidate(ctx, groupDir, stage, final, result)
}

func buildMemComparableCandidate(ctx context.Context, source *pebble.DB, stage string, cut MemComparableMigrationCut, reseal *mvccResealSession) (MemComparableMigrationResult, error) {
	result, err := copyMigrationRows(ctx, source, stage, cut, reseal)
	if err != nil {
		return MemComparableMigrationResult{}, err
	}
	if err := verifyMigrationCandidate(ctx, source, stage, &result, reseal); err != nil {
		return MemComparableMigrationResult{}, err
	}
	if err := writeMigrationFormat(stage, result); err != nil {
		return MemComparableMigrationResult{}, err
	}
	return result, nil
}

func publishMemComparableCandidate(ctx context.Context, groupDir, stage, final string, result MemComparableMigrationResult) (MemComparableMigrationResult, error) {
	if err := ctx.Err(); err != nil {
		return MemComparableMigrationResult{}, errors.WithStack(err)
	}
	if err := syncPebbleDirectory(stage); err != nil {
		return MemComparableMigrationResult{}, err
	}
	if err := atomicdir.RenameSibling(stage, final); err != nil {
		return MemComparableMigrationResult{}, errors.WithStack(err)
	}
	if err := syncPebbleDirectory(groupDir); err != nil {
		return MemComparableMigrationResult{}, err
	}
	if err := checkPublishedMigrationFormat(final, result); err != nil {
		return MemComparableMigrationResult{}, err
	}
	result.Path = final
	return result, nil
}

func checkPublishedMigrationFormat(dir string, expected MemComparableMigrationResult) (err error) {
	saved, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	expected.Path = ""
	if saved != expected {
		return errors.New("published MVCC format record changed during migration")
	}
	db, err := openMigrationDB(dir, mvccV2Comparer, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return checkMigrationCandidateIndex(db, expected.Cut.AppliedIndex)
}

const (
	mvccMigrationDirectoryMode = 0o700
	mvccMigrationRecordMode    = 0o600
)

func startMigrationCandidate(path string) error {
	exists, err := migrationDirectoryExists(path)
	if err != nil {
		return err
	}
	if !exists {
		if err := atomicdir.Mkdir(path, mvccMigrationDirectoryMode); err != nil {
			return errors.WithStack(err)
		}
		return writeMigrationFile(path, mvccV2BuildFile, []byte(mvccV2BuildIntent))
	}
	return resetMigrationCandidate(path)
}

func resetMigrationCandidate(path string) error {
	files, err := os.ReadDir(path)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(files) == 0 {
		return writeMigrationFile(path, mvccV2BuildFile, []byte(mvccV2BuildIntent))
	}
	marker := filepath.Join(path, mvccV2BuildFile)
	intent, err := readMigrationSmallFile(marker)
	if err != nil {
		return errors.Wrap(err, "read MVCC build ownership marker")
	}
	if string(intent) != mvccV2BuildIntent {
		return repairPartialMigrationMarker(path, len(files), intent)
	}
	// Keep the ownership marker while discarding a partial Pebble image. A
	// second crash during cleanup can therefore resume the same cleanup.
	for _, file := range files {
		if file.Name() != mvccV2BuildFile {
			if err := atomicdir.RemoveAll(filepath.Join(path, file.Name())); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	return syncPebbleDirectory(path)
}

func repairPartialMigrationMarker(path string, files int, intent []byte) error {
	if files != 1 || !bytes.HasPrefix([]byte(mvccV2BuildIntent), intent) {
		return errors.New("MVCC migration build directory has no valid ownership marker")
	}
	if err := atomicdir.Remove(filepath.Join(path, mvccV2BuildFile)); err != nil {
		return errors.WithStack(err)
	}
	return writeMigrationFile(path, mvccV2BuildFile, []byte(mvccV2BuildIntent))
}

func readMigrationSmallFile(path string) ([]byte, error) {
	const maxSize = 4096
	info, err := atomicdir.Lstat(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxSize {
		return nil, errors.WithStack(errors.Newf("invalid migration record %s", path))
	}
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	data, readErr := io.ReadAll(io.LimitReader(f, maxSize+1))
	if len(data) > maxSize {
		readErr = errors.Newf("oversized migration record %s", path)
	}
	return data, errors.Join(readErr, f.Close())
}

func writeMigrationFile(dir, name string, body []byte) error {
	if err := writeSyncedMigrationFile(dir, name, body); err != nil {
		return err
	}
	return syncPebbleDirectory(dir)
}

// The caller syncs the directory after publishing the file under its final name.
func writeSyncedMigrationFile(dir, name string, body []byte) error {
	f, err := atomicdir.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, mvccMigrationRecordMode)
	if err != nil {
		return errors.WithStack(err)
	}
	_, writeErr := f.Write(body)
	return errors.WithStack(errors.Join(writeErr, f.Sync(), f.Close()))
}

func writeMigrationFormat(dir string, result MemComparableMigrationResult) error {
	// Store a relative path so equal offline copies can be revalidated.
	result.Path = ""
	data, err := json.Marshal(result)
	if err != nil {
		return errors.WithStack(err)
	}
	tmp := mvccV2FormatFile + ".tmp"
	if err := writeMigrationFile(dir, tmp, data); err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(filepath.Join(dir, tmp), filepath.Join(dir, mvccV2FormatFile)); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(dir)
}

func readMigrationFormat(dir string) (MemComparableMigrationResult, error) {
	var result MemComparableMigrationResult
	data, err := readMigrationSmallFile(filepath.Join(dir, mvccV2FormatFile))
	if err != nil {
		return result, err
	}
	return result, errors.WithStack(json.Unmarshal(data, &result))
}

func copyMigrationRows(ctx context.Context, source *pebble.DB, stage string, cut MemComparableMigrationCut, reseal *mvccResealSession) (result MemComparableMigrationResult, err error) {
	result = MemComparableMigrationResult{Format: mvccV2Comparer.Name, Cut: cut}
	dest, err := openMigrationDB(stage, mvccV2Comparer, false)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, dest.Close()) }()
	batch := dest.NewBatch()
	defer func() { _ = batch.Close() }()
	digest := sha256.New()
	var encoded []byte
	err = scanMigrationDB(ctx, source, func(raw, value []byte) error {
		next, newValue, err := reseal.encodeMigrationRow(encoded[:0], raw, value)
		if err != nil {
			return err
		}
		encoded = next
		migrationDigestRow(digest, raw, value)
		result.Rows++
		result.SourceBytes += uint64(len(raw)) + uint64(len(value))
		if err := flushSnapshotBatchIfNeeded(dest, &batch, len(encoded), len(newValue)); err != nil {
			return err
		}
		return batch.Set(encoded, newValue, nil)
	})
	if err != nil {
		return result, err
	}
	result.SourceDigest = hex.EncodeToString(digest.Sum(nil))
	if err := batch.Commit(pebble.Sync); err != nil {
		return result, errors.WithStack(err)
	}
	return result, errors.WithStack(dest.Flush())
}

func validateCleartextMigrationRow(raw, value []byte, metadata bool) error {
	if isPebbleWriterRegistryKey(raw) || bytes.Equal(raw, encryptionCheckpointKey) {
		return errors.New("MVCC migration requires encryption resealing authorization for this database")
	}
	if !metadata || IsRaftControlMetadataKey(raw) {
		_, _, encryptionState, err := decodeValueHeader(value)
		if err != nil {
			return errors.Wrap(err, "decode migration value header")
		}
		if encryptionState != encStateCleartext {
			return errors.New("MVCC migration cannot move an encrypted value without resealing it")
		}
	}
	return nil
}

func encodeMigrationV2Row(dst, raw, value []byte) ([]byte, error) {
	metadata := isPebbleMetaKey(raw)
	if err := validateCleartextMigrationRow(raw, value, metadata); err != nil {
		return nil, err
	}
	return encodeMigrationV2PhysicalKey(dst, raw, metadata)
}

func encodeMigrationV2PhysicalKey(dst, raw []byte, metadata bool) ([]byte, error) {
	if metadata {
		return append(append(dst, mvccV2Metadata), raw...), nil
	}
	key, ts := decodeKeyView(raw)
	if key == nil || len(raw) > maxPebbleEncodedKeySize {
		return nil, errors.New("invalid v1 MVCC key length")
	}
	return encodeMVCCV2Key(dst, key, ts), nil
}

func scanMigrationDB(ctx context.Context, db *pebble.DB, row func(key, value []byte) error) (err error) {
	it, err := db.NewIter(&pebble.IterOptions{KeyTypes: pebble.IterKeyTypePointsAndRanges})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if _, hasRange := it.HasPointAndRange(); hasRange {
			return errors.New("MVCC migration encountered an unsupported Pebble range key")
		}
		value, err := it.ValueAndErr()
		if err != nil {
			return errors.WithStack(err)
		}
		if err := row(it.Key(), value); err != nil {
			return err
		}
	}
	return errors.Join(it.Error(), ctx.Err())
}

func migrationDigestRow(digest hash.Hash, key, value []byte) {
	var lengths [16]byte
	binary.BigEndian.PutUint64(lengths[:8], uint64(len(key)))
	binary.BigEndian.PutUint64(lengths[8:], uint64(len(value)))
	_, _ = digest.Write(lengths[:])
	_, _ = digest.Write(key)
	_, _ = digest.Write(value)
}

func verifyMigrationCandidate(ctx context.Context, source *pebble.DB, path string, result *MemComparableMigrationResult, reseal *mvccResealSession) (err error) {
	db, err := openMigrationDB(path, mvccV2Comparer, true)
	if err != nil {
		return errors.Wrap(err, "reopen v2 migration candidate")
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if err := checkMigrationCandidateIndex(db, result.Cut.AppliedIndex); err != nil {
		return err
	}
	digest := sha256.New()
	var rows, size uint64
	var legacy []byte
	err = scanMigrationDB(ctx, db, func(key, value []byte) error {
		var err error
		legacy, err = legacyKeyFromMVCCV2(legacy[:0], key)
		if err != nil {
			return err
		}
		if err := compareMigrationRow(source, legacy, key, value, reseal); err != nil {
			return err
		}
		migrationDigestRow(digest, key, value)
		rows++
		size += uint64(len(key)) + uint64(len(value))
		return nil
	})
	if err != nil {
		return err
	}
	if rows != result.Rows {
		return errors.WithStack(errors.Newf("v2 migration candidate row count %d differs from source %d", rows, result.Rows))
	}
	result.CandidateBytes = size
	result.CandidateDigest = hex.EncodeToString(digest.Sum(nil))
	return nil
}

func checkMigrationCandidateIndex(db *pebble.DB, expected uint64) error {
	index, err := migrationAppliedIndex(db, append([]byte{mvccV2Metadata}, metaAppliedIndexBytes...))
	if err != nil {
		return err
	}
	if index != expected {
		return errors.New("v2 migration candidate applied index differs from the source")
	}
	return nil
}

func compareMigrationRow(source *pebble.DB, oldKey, newKey, got []byte, reseal *mvccResealSession) error {
	want, closer, err := source.Get(oldKey)
	if err != nil {
		return errors.Wrap(err, "look up v2 migration row in v1 source")
	}
	difference := reseal.compare(oldKey, newKey, snapshotRetentionValue(oldKey, want), got)
	return errors.Join(difference, closer.Close())
}

func verifyPublishedMigration(ctx context.Context, source *pebble.DB, path string, cut MemComparableMigrationCut) (MemComparableMigrationResult, error) {
	recorded, err := readMigrationFormat(path)
	if err != nil {
		return recorded, err
	}
	if recorded.Format != mvccV2Comparer.Name || recorded.Cut != cut || recorded.Path != "" {
		return MemComparableMigrationResult{}, errors.New("existing v2 migration candidate belongs to a different source cut")
	}
	var checked MemComparableMigrationResult
	checked.Format, checked.Cut = recorded.Format, cut
	digest := sha256.New()
	err = scanMigrationDB(ctx, source, func(key, value []byte) error {
		migrationDigestRow(digest, key, value)
		checked.Rows++
		checked.SourceBytes += uint64(len(key)) + uint64(len(value))
		return nil
	})
	if err != nil {
		return MemComparableMigrationResult{}, err
	}
	checked.SourceDigest = hex.EncodeToString(digest.Sum(nil))
	if err := verifyMigrationCandidate(ctx, source, path, &checked, nil); err != nil {
		return MemComparableMigrationResult{}, err
	}
	if checked != recorded {
		return MemComparableMigrationResult{}, errors.New("existing v2 migration candidate differs from its verified format record")
	}
	checked.Path = path
	return checked, nil
}
