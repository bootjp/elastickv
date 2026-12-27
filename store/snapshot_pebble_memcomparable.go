package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func (f pebbleKeyFormat) writeRestoreFormat(dir string) error {
	return writeMigrationFormat(dir, MemComparableMigrationResult{Format: mvccV2ComparerName})
}

func markMVCCRebasedLogicalRules(dir string) (err error) {
	opts, cache := defaultPebbleOptionsWithCache(false)
	defer cache.Unref()
	opts.Comparer = mvccV2Comparer
	opts.ErrorIfNotExists = true
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return errors.WithStack(db.Set(pebbleMemComparableKeys.meta(mvccRebasedLogicalRulesKey), encodeValue([]byte{1}, false, 0, encStateCleartext), pebble.Sync))
}

func writeSnapshotCandidate(dir string, keys pebbleKeyFormat, encrypted bool, write func(*pebble.DB) error) error {
	opts, cache := defaultPebbleOptionsWithCache(encrypted)
	defer cache.Unref()
	opts.Comparer = keys.comparer()
	opts.ErrorIfExists = true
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
	source, err := makeSiblingTempDir(s.dir, "native-v2-source")
	if err != nil {
		return err
	}
	defer func() { _ = atomicdir.RemoveAll(source) }()
	err = writeSnapshotCandidate(source, pebbleMemComparableKeys, s.cipher != nil, func(db *pebble.DB) error {
		if err := s.restoreMemComparableSnapshotRows(r, db, ts, commit != nil && commit.metadataOnly); err != nil {
			return err
		}
		return writePebbleUint64(db, pebbleMemComparableKeys.meta(metaLastCommitTSBytes), ts, pebble.Sync)
	})
	if err != nil {
		return err
	}
	if commit != nil && commit.metadataOnly {
		return s.validateExternalMemComparableMetadata(source)
	}
	if validate != nil {
		if err := s.validateSnapshotActivationAt(source, commit); err != nil {
			return err
		}
		if err := validateRestoreTempDB(source, validate); err != nil {
			return err
		}
	}
	return s.swapInTempDBWithMetadata(source, nil, commit)
}

func (s *pebbleStore) validateMemComparableSnapshotSource(db pebble.Reader, commit *snapshotRestoreCommit) (MVCCActivation, error) {
	view := pebbleStore{keys: pebbleMemComparableKeys, cipher: s.cipher}
	activation, present, err := view.readMVCCActivation(db)
	if err != nil {
		return activation, err
	}
	if present {
		if err := s.validateIncomingSnapshotActivation(db, activation, commit); err != nil {
			return activation, err
		}
	}
	return activation, nil
}

func (s *pebbleStore) validateIncomingSnapshotActivation(db pebble.Reader, activation MVCCActivation, commit *snapshotRestoreCommit) error {
	if err := verifyIncomingSnapshotActivationIndex(db, activation, commit); err != nil {
		return err
	}
	if err := s.verifyLocalSnapshotActivation(activation, commit); err != nil {
		return err
	}
	if s.cipher == nil {
		return nil
	}
	return s.validateEncryptedIncomingActivation(db, activation, commit)
}

func (s *pebbleStore) validateEncryptedIncomingActivation(db pebble.Reader, activation MVCCActivation, commit *snapshotRestoreCommit) error {
	local, exists, err := s.readMVCCActivation(s.db)
	if err != nil {
		return err
	}
	// A pre-envelope activation can remain cleartext after migration. Only an
	// authenticated same-lineage Raft generation may introduce it to a lagger.
	trustedRaftGeneration := commit != nil && !commit.external && len(commit.stamp) != 0
	return requireEncryptedSnapshotActivation(db, (exists && local == activation && commit != nil) || trustedRaftGeneration)
}

func (s *pebbleStore) verifyLocalSnapshotActivation(activation MVCCActivation, commit *snapshotRestoreCommit) error {
	if commit == nil || commit.external {
		return nil
	}
	local, exists, err := s.readMVCCActivation(s.db)
	if err != nil {
		return err
	}
	if exists && local != activation {
		return errors.New("incoming MVCC activation differs from the active Raft lineage")
	}
	return nil
}

func verifyIncomingSnapshotActivationIndex(db pebble.Reader, activation MVCCActivation, commit *snapshotRestoreCommit) error {
	applied, indexed, err := readPebbleUint64Present(db, pebbleMemComparableKeys.meta(metaAppliedIndexBytes))
	if err != nil {
		return err
	}
	if !indexed || applied < activation.Index || (commit != nil && commit.index != 0 && activation.Index > commit.index) {
		return errors.New("incoming MVCC activation is not covered by the snapshot applied index")
	}
	return nil
}

func requireEncryptedSnapshotActivation(db pebble.Reader, verifiedLocalActivation bool) error {
	key, err := raftControlKey(mvccActivationKey)
	if err != nil {
		return err
	}
	value, closer, err := db.Get(pebbleMemComparableKeys.meta(key))
	if err != nil {
		return errors.WithStack(err)
	}
	row, decodeErr := decodeValue(value)
	if err := errors.Join(decodeErr, closer.Close()); err != nil {
		return err
	}
	if row.EncState != encStateEncrypted && !verifiedLocalActivation {
		return errors.New("encrypted cross-format restoration requires an authenticated MVCC activation")
	}
	return nil
}

func (s *pebbleStore) restoreMemComparableSnapshotRows(r io.Reader, db *pebble.DB, ts uint64, metadataOnly bool) error {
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
		raw, value, err = s.prepareMemComparableSnapshotRow(raw, legacy, value, metadataOnly)
		if err != nil {
			return err
		}
		if err := stageTranslatedSnapshotRow(db, &batch, raw, value); err != nil {
			return err
		}
	}
}

func (s *pebbleStore) prepareMemComparableSnapshotRow(raw, legacy, value []byte, metadataOnly bool) ([]byte, []byte, error) {
	if !metadataOnly {
		return s.convertMemComparableSnapshotRow(raw, legacy, value)
	}
	if hasMVCCEnvelope(legacy) {
		if _, err := decodeValue(value); err != nil {
			return nil, nil, err
		}
	}
	return raw, value, nil
}

func (s *pebbleStore) validateExternalMemComparableMetadata(dir string) (retErr error) {
	db, err := openMigrationDB(dir, pebbleMemComparableKeys.comparer())
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, db.Close()) }()
	activationKey, err := raftControlKey(mvccActivationKey)
	if err != nil {
		return err
	}
	return scanMigrationDB(context.Background(), db, func(raw, value []byte) error {
		return s.validateExternalPebbleSnapshotRow(raw, value, activationKey, true, false, false)
	})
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
	legacy, err := normalizedMVCCKey(raw)
	if err != nil || len(legacy) > maxPebbleEncodedKeySize {
		return nil, errors.WithStack(errors.Newf("invalid MemComparable snapshot key of length %d", len(raw)))
	}
	return legacy, nil
}

func (s *pebbleStore) convertMemComparableSnapshotRow(raw, legacy, value []byte) ([]byte, []byte, error) {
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

func (s *pebbleStore) validateSnapshotActivationAt(source string, commit *snapshotRestoreCommit) error {
	db, err := openMigrationDB(source, mvccV2Comparer)
	if err != nil {
		return err
	}
	_, check := s.validateMemComparableSnapshotSource(db, commit)
	return errors.Join(check, db.Close())
}
