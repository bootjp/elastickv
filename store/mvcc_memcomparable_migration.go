package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	mvccV2FormatFile = "ELASTICKV-MVCC-FORMAT"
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

func openMigrationDB(dir string, comparer *pebble.Comparer) (*pebble.DB, error) {
	opts, cache := defaultPebbleOptionsWithCache(false)
	defer cache.Unref()
	opts.Comparer = comparer
	opts.ReadOnly = true
	opts.ErrorIfNotExists = true
	db, err := pebble.Open(dir, opts)
	return db, errors.WithStack(err)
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

const mvccMigrationRecordMode = 0o600

func writeMigrationFile(dir, name string, body []byte) error {
	f, err := atomicdir.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, mvccMigrationRecordMode)
	if err != nil {
		return errors.WithStack(err)
	}
	_, writeErr := f.Write(body)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(dir)
}

func writeMigrationFormat(dir string, result MemComparableMigrationResult) error {
	// Store a relative path so equal offline copies can be revalidated.
	result.Path = ""
	data, err := json.Marshal(result)
	if err != nil {
		return errors.WithStack(err)
	}
	return publishMigrationFile(dir, mvccV2FormatFile, data)
}

// Each attempt uses a fresh sibling so an interrupted write cannot block retry.
func publishMigrationFile(dir, name string, data []byte) error {
	tmp := name + ".tmp-" + rand.Text()
	defer func() { _ = atomicdir.Remove(filepath.Join(dir, tmp)) }()
	if err := writeMigrationFile(dir, tmp, data); err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(filepath.Join(dir, tmp), filepath.Join(dir, name)); err != nil {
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

func validateCleartextMigrationRow(raw, value []byte, metadata bool) error {
	if bytes.Equal(raw, encryptionCheckpointKey) {
		_, err := decodeOfflineEncryptionCheckpoint(value)
		return err
	}
	if isPebbleWriterRegistryKey(raw) {
		_, err := encryption.DecodeRegistryValue(value)
		return errors.WithStack(err)
	}
	if !metadata || IsRaftControlMetadataKey(raw) {
		_, _, encryptionState, err := decodeValueHeader(value)
		if err != nil {
			return errors.Wrap(err, "decode migration value header")
		}
		if encryptionState != encStateCleartext {
			return errors.New("cannot restore an encrypted value without a configured cipher")
		}
	}
	return nil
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
