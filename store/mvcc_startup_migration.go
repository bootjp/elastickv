package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// MVCCStartupCut is supplied by the Raft recovery owner after it verifies the
// activation, replay prefix and the synchronized WAL for this replica.
type MVCCStartupCut struct {
	Activation         MVCCActivation
	Commit             uint64
	ConfigurationIndex uint64
	WALDigest          [sha256.Size]byte
}

type MVCCStartupMigrator interface {
	CompleteMVCCStartupMigration(context.Context, MVCCStartupCut) error
}

// CompleteMVCCStartupMigration is called only under group ownership, after
// replay at the verified cut and before serving or capturing a new snapshot.
func (s *pebbleStore) CompleteMVCCStartupMigration(ctx context.Context, cut MVCCStartupCut) error {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if err := s.validateMVCCStartupCut(ctx, cut); err != nil {
		return err
	}
	if s.keys == pebbleMemComparableKeys {
		if s.protectedMVCC != nil {
			return s.verifyProtectedMVCCStartup(ctx, cut)
		}
		return nil
	}
	return s.convertActiveMemComparable(ctx, cut)
}

func validMVCCStartupCut(cut MVCCStartupCut) bool {
	return cut.Activation.valid() && cut.Commit >= cut.Activation.Index && cut.WALDigest != [sha256.Size]byte{}
}

func (s *pebbleStore) validateMVCCStartupCut(ctx context.Context, cut MVCCStartupCut) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if !validMVCCStartupCut(cut) {
		return errors.New("MVCC startup migration requires a verified committed activation and WAL cut")
	}
	a, present, err := s.readMVCCActivation(s.db)
	if err != nil {
		return err
	}
	if !present || a != cut.Activation {
		return errors.New("FSM activation differs from the verified Raft activation")
	}
	index, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	if !present || index != cut.Commit {
		return errors.New("FSM applied index differs from the verified Raft commit")
	}
	return nil
}

func (s *pebbleStore) convertActiveMemComparable(ctx context.Context, cut MVCCStartupCut) error {
	stage, err := makeSiblingTempDir(s.dir, "snapshot-v2")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(stage) }()
	if err := startMigrationCandidate(stage); err != nil {
		return err
	}
	conversion := MemComparableMigrationCut{
		AppliedIndex: cut.Commit,
		RaftDigest:   hex.EncodeToString(cut.WALDigest[:]),
	}
	reseal, err := s.beginMVCCReseal(ctx, cut.Activation, encryption.MVCCResealMigration)
	if err != nil {
		return err
	}
	result, err := buildMemComparableCandidate(ctx, s.db, stage, conversion, reseal)
	if err != nil {
		return err
	}
	if s.protectedMVCC != nil {
		if err := s.sealProtectedMVCCMigration(ctx, stage, cut, result); err != nil {
			return err
		}
	}
	if err := s.copyRaftGenerationStamp(stage); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return s.swapPreparedDB(stage, pebbleMemComparableKeys, nil, nil)
}

func (s *pebbleStore) copyRaftGenerationStamp(candidate string) error {
	name := atomicdir.SnapshotGenerationFile
	body, err := readMigrationSmallFile(filepath.Join(s.dir, name))
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return nil
	}
	if err != nil {
		return err
	}
	return writeMigrationFile(candidate, name, body)
}

// OpenRecoveredRaftPebbleStore opens the declared local format under the
// caller's Raft directory ownership. Its FSM must verify any v2 store before
// allowing Raft traffic.
func OpenRecoveredRaftPebbleStore(dir string, options ...PebbleStoreOption) (MVCCStore, error) {
	if err := recoverPebbleRestoreBackup(dir); err != nil {
		return nil, err
	}
	keys, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return nil, err
	}
	s, err := newPebbleStoreInFormat(dir, keys, options...)
	if err != nil {
		return nil, err
	}
	if s.RequiresMVCCStartupVerification() && s.mvccActivationIndex.Load() == 0 {
		return nil, errors.Join(errors.New("v2 Raft FSM has no durable activation"), s.Close())
	}
	return s, nil
}

func (s *pebbleStore) RequiresMVCCStartupVerification() bool {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.keys == pebbleMemComparableKeys
}

// OpenWaitingRaftPebbleStore opens the v2 FSM of a provisioned learner. Only
// the Raft owner can publish it after verifying the matching WAL receipt.
func OpenWaitingRaftPebbleStore(dir string, options ...PebbleStoreOption) (MVCCStore, error) {
	if err := recoverPebbleRestoreBackup(dir); err != nil {
		return nil, err
	}
	format, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return nil, err
	}
	if format != pebbleMemComparableKeys {
		if err := createWaitingMVCCFSM(dir, options); err != nil {
			return nil, err
		}
	}
	return newPebbleStoreInFormat(dir, pebbleMemComparableKeys, options...)
}

func createWaitingMVCCFSM(dir string, options []PebbleStoreOption) error {
	files, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	if len(files) != 0 {
		return errors.New("waiting learner cannot adopt an existing FSM")
	}
	stage, err := makeSiblingTempDir(dir, "learner-initial")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	var settings pebbleStore
	for _, option := range options {
		option(&settings)
	}
	err = writeSnapshotCandidate(stage, pebbleMemComparableKeys, settings.cipher != nil, func(db *pebble.DB) error {
		return errors.WithStack(db.LogData(nil, pebble.Sync))
	})
	if err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(filepath.Dir(dir))
}

func (s *pebbleStore) VerifyMVCCWaitingFSM() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()
	if s.keys != pebbleMemComparableKeys || iter.First() {
		return errors.New("waiting learner requires an empty v2 FSM")
	}
	return errors.WithStack(iter.Error())
}
