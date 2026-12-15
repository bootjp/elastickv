package store

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"time"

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
	restoreLock, err := lockPebbleRestoreDir(s.dir)
	if err != nil {
		return err
	}
	defer func() { _ = restoreLock.Close() }()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if err := s.validateMVCCStartupCut(ctx, cut); err != nil {
		return err
	}
	if s.keys == pebbleMemComparableKeys {
		return s.recoverMVCCStartupReplay(ctx, cut)
	}
	record, err := s.readStartupReplayRecord()
	if err != nil {
		return err
	}
	if record != nil {
		return errors.New("prepared MVCC startup replay requires isolated v1 recovery")
	}
	return s.convertActiveMemComparable(ctx, cut)
}

// The caller holds maintenanceMu, applyMu, dbMu and mtx throughout. The
// recovery owner keeps snapshot capture and ingress stopped until this returns.
func (s *pebbleStore) reopenRecoveredV2(ctx context.Context, cut MVCCStartupCut) error {
	if err := s.db.Flush(); err != nil {
		return errors.Wrap(err, "flush recovered v2 FSM")
	}
	if err := s.closeStoreDBLocked(); err != nil {
		return errors.Wrap(err, "close recovered v2 FSM")
	}
	if err := s.verifyRecoveredV2(ctx, cut); err != nil {
		return errors.Wrap(err, "verify recovered v2 FSM")
	}
	// Nothing was applied while the DB was closed, so the in-memory store
	// metadata still describes the verified cut.
	return errors.Wrap(s.reopenStoreDB(s.dir), "reopen verified v2 FSM for runtime")
}

func (s *pebbleStore) verifyRecoveredV2(ctx context.Context, cut MVCCStartupCut) (err error) {
	format, err := detectPebbleKeyFormat(s.dir)
	if err != nil {
		return err
	}
	if format != pebbleMemComparableKeys {
		return errors.New("persisted MVCC key format does not match the recovered v2 store")
	}
	db, err := openMigrationDB(s.dir, format.comparer(), true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	index, err := migrationAppliedIndex(db, format.meta(metaAppliedIndexBytes))
	if err != nil {
		return err
	}
	if index != cut.Commit {
		return errors.New("reopened FSM applied index differs from the verified Raft commit")
	}
	if s.protectedMVCC != nil {
		result, err := readMigrationFormat(s.dir)
		if err != nil {
			return err
		}
		if result.ReplayActivation != 0 {
			// Split replay verifies its exact physical proof while pending.
			// Committed images can change through local GC at the same index.
			_, _, err := s.readProtectedMVCCProof(s.dir, cut)
			return err
		}
		return s.verifyProtectedMVCCStartup(ctx, db, cut)
	}
	return nil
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

func (s *pebbleStore) convertActiveMemComparable(ctx context.Context, cut MVCCStartupCut) (err error) {
	started := time.Now()
	phase := "create_candidate"
	var result MemComparableMigrationResult
	defer func() {
		attrs := []any{"group_id", cut.Activation.Group, "source_format", "v1", "destination_format", "v2",
			"phase", phase, "elapsed", time.Since(started), "rows", result.Rows,
			"source_bytes", result.SourceBytes, "candidate_bytes", result.CandidateBytes, "applied_index", cut.Commit}
		if err != nil {
			slog.Error("MVCC startup migration failed", append(attrs, "error", err)...)
		} else {
			slog.Info("MVCC startup migration completed", attrs...)
		}
	}()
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
	phase = "build_candidate"
	result, err = buildMemComparableCandidate(ctx, s.db, stage, conversion, reseal)
	if err != nil {
		return err
	}
	if s.protectedMVCC != nil {
		phase = "seal_protected_evidence"
		if err := s.sealProtectedMVCCMigration(ctx, stage, cut, result); err != nil {
			return err
		}
	}
	if err := s.prepareMemComparableCandidateForPublish(ctx, stage); err != nil {
		return err
	}
	phase = "publish_candidate"
	err = s.swapPreparedDB(stage, pebbleMemComparableKeys, nil, nil)
	if err == nil {
		phase = "complete"
	}
	return err
}

func (s *pebbleStore) prepareMemComparableCandidateForPublish(ctx context.Context, stage string) error {
	if err := s.copyRaftGenerationStamp(stage); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return nil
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
	lock, err := lockPebbleRestoreDir(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.Close() }()
	if err := recoverPebbleRestoreBackupLocked(dir); err != nil {
		return nil, err
	}
	keys, err := detectPebbleKeyFormat(dir)
	if err != nil {
		return nil, err
	}
	s, err := newPebbleStoreInFormatLocked(dir, keys, options...)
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

const waitingMVCCFSMStage = "learner-initial"

var waitingMVCCFSMEnrollmentKey = pebbleMemComparableKeys.meta([]byte("mvcc-waiting-fsm-enrollment"))

// OpenWaitingRaftPebbleStore opens an enrolled learner's FSM, including an
// installed snapshot on a later restart. Only a missing image is initialized
// with the independently authenticated enrollment binding. The Raft owner
// verifies which generation to admit after WAL recovery.
func OpenWaitingRaftPebbleStore(dir string, binding [sha256.Size]byte, options ...PebbleStoreOption) (MVCCStore, error) {
	if binding == [sha256.Size]byte{} {
		return nil, errors.New("waiting learner FSM enrollment binding is required")
	}
	lock, err := lockPebbleRestoreDir(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.Close() }()
	if err := recoverPebbleRestoreBackupLocked(dir); err != nil {
		return nil, err
	}
	info, err := atomicdir.Lstat(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := createWaitingMVCCFSM(dir, binding, options); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, errors.WithStack(err)
	case !info.IsDir():
		return nil, errors.New("waiting learner FSM path is not a directory")
	}
	return newPebbleStoreInFormatLocked(dir, pebbleMemComparableKeys, options...)
}

func createWaitingMVCCFSM(dir string, binding [sha256.Size]byte, options []PebbleStoreOption) error {
	stage, err := makeSiblingTempDir(dir, waitingMVCCFSMStage)
	if err != nil {
		return err
	}
	defer func() { _ = atomicdir.RemoveAll(stage) }()
	var settings pebbleStore
	for _, option := range options {
		option(&settings)
	}
	err = writeSnapshotCandidate(stage, pebbleMemComparableKeys, settings.cipher != nil, func(db *pebble.DB) error {
		return errors.WithStack(db.Set(waitingMVCCFSMEnrollmentKey, binding[:], pebble.Sync))
	})
	if err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(stage, dir); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(filepath.Dir(dir))
}

func (s *pebbleStore) VerifyMVCCWaitingFSM(binding [sha256.Size]byte) error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if s.keys != pebbleMemComparableKeys || binding == [sha256.Size]byte{} {
		return errors.New("waiting learner requires a v2 FSM with an authenticated enrollment")
	}
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()
	if !iter.First() || !bytes.Equal(iter.Key(), waitingMVCCFSMEnrollmentKey) {
		return errors.Join(errors.New("waiting learner FSM enrollment evidence is missing"), iter.Error())
	}
	value, err := iter.ValueAndErr()
	if err != nil {
		return errors.WithStack(err)
	}
	if !hmac.Equal(value, binding[:]) {
		return errors.New("waiting learner FSM enrollment differs from the authenticated WAL receipt")
	}
	if iter.Next() {
		return errors.New("waiting learner requires an empty v2 FSM")
	}
	return errors.WithStack(iter.Error())
}
