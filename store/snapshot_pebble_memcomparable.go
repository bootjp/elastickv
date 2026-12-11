package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func (f pebbleKeyFormat) writeRestoreFormat(dir string) error {
	if f == pebbleLegacyKeys {
		return nil
	}
	return writeMigrationFormat(dir, MemComparableMigrationResult{Format: mvccV2ComparerName})
}

// Legacy snapshot readers continue to validate their existing formats, including
// SST comparer and manifest metadata, before translation into a v2 candidate.
func (s *pebbleStore) publishLegacySnapshotDB(dir string, expected *pebbleSnapshotMetadata, commit *snapshotRestoreCommit) (err error) {
	if s.keys == pebbleLegacyKeys {
		return s.swapInTempDBWithMetadata(dir, expected, commit)
	}
	defer func() { _ = atomicdir.RemoveAll(dir) }()
	replacement, err := makeSiblingTempDir(s.dir, "snapshot-v2")
	if err != nil {
		return err
	}
	defer func() { _ = atomicdir.RemoveAll(replacement) }()
	if err := s.translateLegacySnapshot(dir, replacement); err != nil {
		return err
	}
	// The source reader already checked any format-specific manifest. After
	// translation, the store reloads watermarks using the destination codec.
	return s.swapInTempDBWithMetadata(replacement, nil, commit)
}

func (s *pebbleStore) translateLegacySnapshot(source, destination string) (err error) {
	legacy, err := openMigrationDB(source, pebble.DefaultComparer, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, legacy.Close()) }()
	reseal, err := s.reserveMVCCSnapshotReseal(legacy, pebbleLegacyKeys)
	if err != nil {
		return err
	}
	return writeSnapshotCandidate(destination, pebbleMemComparableKeys, s.cipher != nil, func(db *pebble.DB) error {
		batch := db.NewBatch()
		defer func() {
			if batch != nil {
				_ = batch.Close()
			}
		}()
		err := scanMigrationDB(context.Background(), legacy, func(key, value []byte) error {
			physical, next, err := reseal.encodeMigrationRow(nil, key, value)
			if err != nil {
				return err
			}
			return stageTranslatedSnapshotRow(db, &batch, physical, next)
		})
		if err != nil {
			return err
		}
		return errors.WithStack(batch.Commit(pebble.Sync))
	})
}

func (s *pebbleStore) reserveMVCCSnapshotReseal(db pebble.Reader, format pebbleKeyFormat) (*mvccResealSession, error) {
	if s.cipher == nil {
		return nil, nil
	}
	view := pebbleStore{keys: format, cipher: s.cipher}
	activation, exists, err := view.readMVCCActivation(db)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errors.New("encrypted cross-format restoration requires an authorized MVCC activation")
	}
	return s.beginMVCCReseal(context.Background(), activation, encryption.MVCCResealRestore)
}

func writeSnapshotCandidate(dir string, keys pebbleKeyFormat, encrypted bool, write func(*pebble.DB) error) error {
	opts, cache := defaultPebbleOptionsWithCache(encrypted)
	defer cache.Unref()
	opts.Comparer = keys.comparer()
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := errors.Join(write(db), db.Close()); err != nil {
		return err
	}
	return keys.writeRestoreFormat(dir)
}

func (s *pebbleStore) prepareSnapshotAppliedIndex(dir string, index uint64) (err error) {
	opts, cache := defaultPebbleOptionsWithCache(s.cipher != nil)
	defer cache.Unref()
	opts.Comparer = s.keys.comparer()
	opts.ErrorIfNotExists = true
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if err := s.verifySnapshotMVCCActivation(db, index); err != nil {
		return err
	}
	if err := s.verifySnapshotMVCCHistoryHold(db, index); err != nil {
		return err
	}
	if err := s.verifySnapshotMVCCReclamations(db, index); err != nil {
		return err
	}
	key := s.keys.meta(metaAppliedIndexBytes)
	have, present, err := readPebbleUint64Present(db, key)
	if err != nil {
		return err
	}
	if have > index {
		return errors.WithStack(errors.Newf("snapshot FSM applied index %d exceeds Raft snapshot index %d", have, index))
	}
	if present && have == index {
		return nil
	}
	return writePebbleUint64(db, key, index, pebble.Sync)
}

func (s *pebbleStore) restoreMemComparableNative(r io.Reader, ts uint64, validate func(string) error, commit *snapshotRestoreCommit) error {
	keys := s.keys
	if validate != nil {
		// Existing external validators inspect and rebase the legacy typed
		// metadata. Perform that validation before constructing v2 output.
		keys = pebbleLegacyKeys
	}
	dir, err := makeSiblingTempDir(s.dir, "native-v2")
	if err != nil {
		return err
	}
	defer func() { _ = atomicdir.RemoveAll(dir) }()
	var reseal *mvccResealSession
	if keys == pebbleLegacyKeys {
		reseal, err = s.reserveMVCCSnapshotReseal(s.db, s.keys)
		if err != nil {
			return err
		}
	}
	err = writeSnapshotCandidate(dir, keys, s.cipher != nil, func(db *pebble.DB) error {
		if err := s.restoreMemComparableSnapshotRows(r, db, keys, ts, reseal); err != nil {
			return err
		}
		return writePebbleUint64(db, keys.meta(metaLastCommitTSBytes), ts, pebble.Sync)
	})
	if err != nil {
		return err
	}
	if err := validateRestoreTempDB(dir, validate); err != nil {
		return err
	}
	if keys == pebbleLegacyKeys {
		return s.publishLegacySnapshotDB(dir, nil, commit)
	}
	return s.swapInTempDBWithMetadata(dir, nil, commit)
}

func (s *pebbleStore) restoreMemComparableSnapshotRows(r io.Reader, db *pebble.DB, target pebbleKeyFormat, ts uint64, reseal *mvccResealSession) error {
	batch := db.NewBatch()
	defer func() {
		if batch != nil {
			_ = batch.Close()
		}
	}()
	sum := sha256.New()
	_, _ = sum.Write(binary.LittleEndian.AppendUint64(nil, ts))
	body := io.TeeReader(r, sum)
	var keyBuf, previous, value []byte
	for {
		kLen, vLen, eof, err := pebbleMemComparableKeys.readRestoreEntry(body, &keyBuf)
		if err != nil {
			return err
		}
		if eof {
			return finishMemComparableSnapshot(r, sum.Sum(nil), batch)
		}
		raw := keyBuf[:kLen]
		legacy, err := validateMemComparableSnapshotKey(previous, raw)
		if err != nil {
			return err
		}
		previous = append(previous[:0], raw...)
		if cap(value) < vLen {
			value = make([]byte, vLen)
		}
		value = value[:vLen]
		if _, err := io.ReadFull(body, value); err != nil {
			return errors.WithStack(err)
		}
		value = pebbleMemComparableKeys.snapshotRetentionValue(raw, value)
		raw, value, err = s.convertMemComparableSnapshotRow(target, raw, legacy, value, reseal)
		if err != nil {
			return err
		}
		if err := stageTranslatedSnapshotRow(db, &batch, raw, value); err != nil {
			return err
		}
	}
}

func finishMemComparableSnapshot(r io.Reader, sum []byte, batch *pebble.Batch) error {
	if err := verifyMemComparableSnapshotFooter(r, sum); err != nil {
		return err
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}

func validateMemComparableSnapshotKey(previous, raw []byte) ([]byte, error) {
	if len(previous) != 0 && bytes.Compare(previous, raw) >= 0 {
		return nil, errors.New("MemComparable snapshot keys are out of order or repeated")
	}
	legacy, err := legacyKeyFromMVCCV2(nil, raw)
	if err != nil || len(legacy) > maxPebbleEncodedKeySize {
		return nil, errors.WithStack(errors.Newf("invalid MemComparable snapshot key of length %d", len(raw)))
	}
	return legacy, nil
}

func (s *pebbleStore) convertMemComparableSnapshotRow(target pebbleKeyFormat, raw, legacy, value []byte,
	reseal *mvccResealSession,
) ([]byte, []byte, error) {
	if reseal != nil {
		next, err := reseal.reseal(legacy, raw, legacy, value)
		return legacy, next, err
	}
	if s.cipher == nil {
		if err := validateCleartextMigrationRow(legacy, value, pebbleMemComparableKeys.isMeta(raw)); err != nil {
			return nil, nil, err
		}
	} else if hasMVCCEnvelope(legacy) {
		row, err := decodeValue(value)
		if err != nil {
			return nil, nil, err
		}
		if err := s.authenticateForKey(raw, row, row.Value); err != nil {
			return nil, nil, err
		}
	}
	if target == pebbleLegacyKeys {
		return legacy, value, nil
	}
	return raw, value, nil
}

func verifyMemComparableSnapshotFooter(r io.Reader, expected []byte) error {
	var footer [sha256.Size]byte
	if _, err := io.ReadFull(r, footer[:]); err != nil {
		return errors.Wrap(err, "missing MemComparable snapshot checksum")
	}
	if !bytes.Equal(expected, footer[:]) {
		return errors.WithStack(ErrInvalidChecksum)
	}
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); !errors.Is(err, io.EOF) {
		return errors.Join(errors.New("data after MemComparable snapshot checksum"), err)
	}
	return nil
}

func stageTranslatedSnapshotRow(db *pebble.DB, batch **pebble.Batch, key, value []byte) error {
	if err := flushSnapshotBatchIfNeeded(db, batch, len(key), len(value)); err != nil {
		*batch = nil // A failed flush already closed this batch.
		return err
	}
	if err := (*batch).Set(key, value, nil); err != nil {
		return errors.WithStack(err)
	}
	if snapshotBatchShouldFlush(*batch) {
		if err := flushSnapshotBatch(db, batch, pebble.NoSync); err != nil {
			*batch = nil
			return err
		}
	}
	return nil
}
