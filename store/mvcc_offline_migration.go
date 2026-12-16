package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
)

// MigratePebbleStoreOffline converts an idle, plaintext Raft FSM after the
// caller has exclusively locked its group directory and verified the WAL cut.
// A candidate is fully checked and synced before the active FSM is exchanged.
func MigratePebbleStoreOffline(ctx context.Context, dir string, cut MemComparableMigrationCut) (result MemComparableMigrationResult, err error) {
	if err := validateOfflineMVCCCut(cut); err != nil {
		return result, err
	}
	lock, err := lockPebbleRestoreDir(dir)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if err := recoverPebbleRestoreBackupLocked(dir); err != nil {
		return result, err
	}
	format, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return result, err
	}
	if format == pebbleMemComparableKeys {
		return verifyExistingOfflineMigration(ctx, dir, cut)
	}
	s, err := openOfflineMigrationSource(dir)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	return s.migratePebbleStoreOffline(ctx, cut)
}

func verifyExistingOfflineMigration(ctx context.Context, dir string, cut MemComparableMigrationCut) (result MemComparableMigrationResult, err error) {
	result, err = readMigrationFormat(dir)
	if err != nil {
		return result, err
	}
	if !matchesOfflineMigrationRecord(result, cut) {
		return result, errors.New("existing v2 FSM does not match the requested offline migration")
	}
	if err := checkPublishedMigrationFormat(dir, result); err != nil {
		return result, err
	}
	db, err := openMigrationDB(dir, mvccV2Comparer, true)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	digest := sha256.New()
	var rows, size uint64
	if err := scanMigrationDB(ctx, db, func(key, value []byte) error {
		migrationDigestRow(digest, key, value)
		rows++
		size += uint64(len(key)) + uint64(len(value))
		return nil
	}); err != nil {
		return result, err
	}
	if rows != result.Rows || size != result.CandidateBytes || hex.EncodeToString(digest.Sum(nil)) != result.CandidateDigest {
		return result, errors.New("existing v2 FSM differs from the verified offline migration")
	}
	result.Path = filepath.Clean(dir)
	return result, nil
}

func matchesOfflineMigrationRecord(result MemComparableMigrationResult, cut MemComparableMigrationCut) bool {
	return result.Format == mvccV2ComparerName && result.Cut == cut && result.CandidateDigest != ""
}

func validateOfflineMVCCCut(cut MemComparableMigrationCut) error {
	if cut.AppliedIndex == 0 {
		return errors.New("offline MVCC migration requires a nonzero committed index")
	}
	digest, err := hex.DecodeString(cut.RaftDigest)
	if err != nil || len(digest) != 32 {
		return errors.New("offline MVCC migration requires a verified WAL digest")
	}
	return nil
}

func openOfflineMigrationSource(dir string) (*pebbleStore, error) {
	format, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return nil, err
	}
	if format != pebbleLegacyKeys {
		return nil, errors.New("offline MVCC migration requires a v1 FSM")
	}
	return newPebbleStoreInFormatLocked(dir, pebbleLegacyKeys)
}

func (s *pebbleStore) migratePebbleStoreOffline(ctx context.Context, cut MemComparableMigrationCut) (result MemComparableMigrationResult, err error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if err := ctx.Err(); err != nil {
		return result, errors.WithStack(err)
	}
	index, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return result, err
	}
	if !present || index != cut.AppliedIndex {
		return result, errors.WithStack(errors.Newf("FSM applied index %d differs from verified WAL commit %d", index, cut.AppliedIndex))
	}
	if err := s.checkLegacyMVCCHistoryDrainedAfterOpen(); err != nil {
		return result, err
	}
	stage, err := makeSiblingTempDir(s.dir, "offline-mvcc-v2")
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	if err := startMigrationCandidate(stage); err != nil {
		return result, err
	}
	result, err = buildMemComparableCandidate(ctx, s.db, stage, cut, nil)
	if err != nil {
		return result, err
	}
	if err := s.swapPreparedDB(stage, pebbleMemComparableKeys, nil, nil); err != nil {
		return result, err
	}
	result.Path = filepath.Clean(s.dir)
	return result, nil
}
