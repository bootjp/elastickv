package store

import (
	"context"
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
	s, err := openOfflineMigrationSource(dir)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	return s.migratePebbleStoreOffline(ctx, cut)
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
