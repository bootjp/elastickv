package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const mvccStartupReplayTag = "startup-replay"

// MVCCStartupReplay owns the stores used to replay a verified local WAL before
// ingress. The live store remains available at its original applied position
// until Publish installs the verified v2 image.
type MVCCStartupReplay struct {
	live, legacy, candidate *pebbleStore
	root                    string
	retain                  bool
}

func (s *pebbleStore) BeginMVCCStartupReplay() (*MVCCStartupReplay, error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		var dbRecoveryZero0 *MVCCStartupReplay
		return dbRecoveryZero0, err
	}

	if s.keys != pebbleLegacyKeys {
		return nil, errors.New("pre-activation startup replay requires a v1 FSM")
	}
	root, err := makeSiblingTempDir(s.dir, mvccStartupReplayTag)
	if err != nil {
		return nil, err
	}
	replay := &MVCCStartupReplay{live: s, root: root}
	dir := filepath.Join(root, "legacy")
	if err := s.db.Checkpoint(dir, pebble.WithFlushedWAL()); err != nil {
		return nil, errors.Join(err, replay.Close())
	}
	replay.legacy, err = replay.openStore("legacy", pebbleLegacyKeys, s.startupReplayOptions())
	if err != nil {
		return nil, errors.Join(err, replay.Close())
	}
	return replay, nil
}

// root was created under the live parent's pin. Pin the concrete replay
// directory directly: Darwin volume-relative inode paths cannot be resolved
// component by component. Both replay databases must be ordinary children.
func (r *MVCCStartupReplay) openStore(name string, format pebbleKeyFormat, option PebbleStoreOption) (*pebbleStore, error) {
	dir := filepath.Join(r.root, name)
	owner, err := acquireResolvedPebbleLifecycle(dir, false)
	if err != nil {
		return nil, err
	}
	info, err := atomicdir.Lstat(owner.dir)
	if err != nil || !info.IsDir() {
		return nil, errors.Join(errors.New("invalid startup replay database directory"), err, owner.Close())
	}
	return owner.openInFormat(format, option)
}

func (s *pebbleStore) startupReplayOptions() PebbleStoreOption {
	return func(candidate *pebbleStore) {
		s.snapshotTailOptions(nil)(candidate)
		candidate.protectedMVCC = s.protectedMVCC
	}
}

func (r *MVCCStartupReplay) Legacy() MVCCStore { return r.legacy }

func (r *MVCCStartupReplay) NeedsLegacyComparison() bool { return r.live.protectedMVCC != nil }

// Convert verifies every row at A and opens v2 for the suffix. The temporary
// marker enables opening the comparer without claiming a recovered WAL cut.
func (r *MVCCStartupReplay) Convert(ctx context.Context, activation MVCCActivation) (MVCCStore, error) {
	if r.candidate != nil {
		return nil, errors.New("startup replay already crossed MVCC activation")
	}
	index, present, err := r.legacy.LastAppliedIndex()
	if err != nil || !present || index != activation.Index {
		return nil, errors.Join(errors.New("v1 startup replay did not reach the activation cut"), err)
	}
	dir := filepath.Join(r.root, "candidate")
	if err := startMigrationCandidate(dir); err != nil {
		return nil, err
	}
	reseal, err := r.legacy.beginMVCCReseal(ctx, activation, encryption.MVCCResealMigration)
	if err != nil {
		return nil, err
	}
	if _, err := buildMemComparableCandidate(ctx, r.legacy.db, dir, MemComparableMigrationCut{AppliedIndex: index}, reseal); err != nil {
		return nil, err
	}
	r.candidate, err = r.openStore("candidate", pebbleMemComparableKeys, r.legacy.startupReplayOptions())
	if err != nil {
		return nil, err
	}
	return r.candidate, nil
}

// Publish checks the final cut using the synced, read-only candidate. The
// live store adopts the selected directory only after the atomic exchange.
func (r *MVCCStartupReplay) Publish(ctx context.Context, cut MVCCStartupCut) error {
	if r.candidate == nil {
		return errors.New("startup replay never converted at MVCC activation")
	}
	if err := r.candidate.validateMVCCStartupCut(ctx, cut); err != nil {
		return err
	}
	if err := r.candidate.db.Flush(); err != nil {
		return errors.Wrap(err, "flush startup replay candidate")
	}
	expected, err := readPebbleMetadata(formattedSnapshotMetadata{r.candidate.db, r.candidate.keys})
	if err != nil {
		return err
	}
	// The replay workspace remains addressable after the candidate closes its own parent handle.
	dir := filepath.Join(r.root, "candidate")
	if err := r.candidate.Close(); err != nil {
		return err
	}
	if err := r.seal(ctx, dir, cut); err != nil {
		return err
	}
	return r.publishPrepared(ctx, dir, expected, cut)
}

func (r *MVCCStartupReplay) publishPrepared(ctx context.Context, dir string, expected pebbleSnapshotMetadata, cut MVCCStartupCut) error {
	record, err := r.live.readStartupReplayRecord()
	if err != nil {
		return err
	}
	if record != nil {
		// Replay still reconstructs volatile state and peer inventory. Use the
		// verified original candidate, whose ciphertext may differ from this retry.
		if record.Committed || record.Cut != cut {
			return errors.New("MVCC startup retry differs from the prepared generation")
		}
		if err := r.live.verifyStagedStartupReplay(ctx, *record); err != nil {
			return err
		}
		dir = record.candidatePath(r.live.dir)
	} else {
		record, err = r.prepare(dir, cut)
		if err != nil {
			return err
		}
	}
	return r.exchange(ctx, dir, expected, *record)
}

func (r *MVCCStartupReplay) prepare(dir string, cut MVCCStartupCut) (*mvccStartupReplayRecord, error) {
	if err := r.live.copyRaftGenerationStamp(dir); err != nil {
		return nil, err
	}
	format, err := readMigrationFormat(dir)
	if err != nil {
		return nil, err
	}
	index, _, err := r.live.LastAppliedIndex()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	generation, err := startupReplaySourceGeneration(r.live.dir)
	if err != nil {
		return nil, err
	}
	record := &mvccStartupReplayRecord{
		Version: 1, Stage: filepath.Base(r.root), SourceIndex: index, SourceGeneration: generation, Cut: cut, Format: format,
	}
	if err := syncPebbleDirectory(r.root); err != nil {
		return nil, err
	}
	// If the atomic rename succeeds but its directory sync fails, a retry
	// may see this record. Keep the named candidate even on write failure.
	r.retain = true
	return record, r.live.writeStartupReplayRecord(*record)
}

func (r *MVCCStartupReplay) seal(ctx context.Context, dir string, cut MVCCStartupCut) error {
	result, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	result.ReplayActivation = cut.Activation.Index
	result.ReplayGeneration = filepath.Base(r.root)
	result.Cut = MemComparableMigrationCut{AppliedIndex: cut.Commit, RaftDigest: hex.EncodeToString(cut.WALDigest[:])}
	if r.NeedsLegacyComparison() {
		if err := r.compareAtCommit(ctx, dir, cut, &result); err != nil {
			return err
		}
		return r.candidate.sealProtectedMVCCMigration(ctx, dir, cut, result)
	}
	db, err := openMigrationDB(dir, mvccV2Comparer, true)
	if err != nil {
		return err
	}
	if err := errors.Join(digestStartupCandidate(ctx, db, &result), db.Close()); err != nil {
		return err
	}
	return writeMigrationFormat(dir, result)
}

func digestStartupCandidate(ctx context.Context, db *pebble.DB, result *MemComparableMigrationResult) error {
	if err := checkMigrationCandidateIndex(db, result.Cut.AppliedIndex); err != nil {
		return err
	}
	digest := sha256.New()
	result.Rows, result.CandidateBytes = 0, 0
	err := scanMigrationDB(ctx, db, func(key, value []byte) error {
		migrationDigestRow(digest, key, value)
		result.Rows++
		result.CandidateBytes += uint64(len(key)) + uint64(len(value))
		return nil
	})
	result.CandidateDigest = hex.EncodeToString(digest.Sum(nil))
	return err
}

func (r *MVCCStartupReplay) compareAtCommit(ctx context.Context, dir string, cut MVCCStartupCut, result *MemComparableMigrationResult) (retErr error) {
	if err := r.legacy.validateMVCCStartupCut(ctx, cut); err != nil {
		return err
	}
	if err := r.legacy.db.Flush(); err != nil {
		return errors.WithStack(err)
	}
	path := filepath.Join(r.root, "legacy")
	if err := r.legacy.Close(); err != nil {
		return err
	}
	source, err := openMigrationDB(path, pebbleLegacyKeys.comparer(), true)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, source.Close()) }()
	digest := sha256.New()
	result.Rows, result.SourceBytes = 0, 0
	if err := scanMigrationDB(ctx, source, func(key, value []byte) error {
		migrationDigestRow(digest, key, value)
		result.Rows++
		result.SourceBytes += uint64(len(key)) + uint64(len(value))
		return nil
	}); err != nil {
		return err
	}
	result.SourceDigest = hex.EncodeToString(digest.Sum(nil))
	var comparison *mvccResealSession
	if r.candidate.cipher != nil {
		comparison = &mvccResealSession{store: r.candidate}
	}
	return verifyMigrationCandidate(ctx, source, dir, result, comparison)
}

func (r *MVCCStartupReplay) exchange(ctx context.Context, dir string, expected pebbleSnapshotMetadata,
	record mvccStartupReplayRecord,
) error {
	s := r.live
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	stage := record.stagePath(s.dir)
	if err := syncPebbleDirectory(stage); err != nil {
		return err
	}
	if err := s.parent.sync(); err != nil {
		return err
	}
	if err := s.exchangeClosedStore(dir); err != nil {
		return err
	}
	s.keys = pebbleMemComparableKeys
	if err := errors.Join(syncPebbleDirectory(stage), s.parent.sync()); err != nil {
		return err
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	if err := s.reloadInstalledSnapshot(&expected); err != nil {
		return err
	}
	if err := s.validateMVCCStartupCut(ctx, record.Cut); err != nil {
		return err
	}
	if err := s.verifyPendingStartupReplay(ctx, s.dir, s.db, record); err != nil {
		return err
	}
	s.startupReplayVerified = true
	return nil
}

func (s *pebbleStore) recoverMVCCStartupReplay(ctx context.Context, cut MVCCStartupCut) error {
	record, err := s.readStartupReplayRecord()
	if err != nil {
		return err
	}
	if record != nil && !record.Committed {
		if record.Cut != cut {
			return errors.New("pending MVCC startup replay differs from the authenticated Raft cut")
		}
		if err := errors.Join(syncPebbleDirectory(record.stagePath(s.dir)), s.parent.sync()); err != nil {
			return err
		}
	}
	if err := s.reopenRecoveredV2(ctx, cut); err != nil {
		return err
	}
	if err := s.verifyStartupReplayFormat(ctx, cut, record); err != nil {
		return err
	}
	s.startupReplayVerified = record != nil
	return nil
}

func (s *pebbleStore) verifyStartupReplayFormat(ctx context.Context, cut MVCCStartupCut, record *mvccStartupReplayRecord) error {
	format, err := readMigrationFormat(s.dir)
	if err != nil {
		return err
	}
	if record != nil {
		return s.verifyRecordedStartupReplayFormat(ctx, cut, format, *record)
	}
	return s.verifyUnrecordedStartupReplayFormat(cut, format)
}

func (s *pebbleStore) verifyRecordedStartupReplayFormat(ctx context.Context, cut MVCCStartupCut,
	format MemComparableMigrationResult, record mvccStartupReplayRecord,
) error {
	if record.Cut.Activation != cut.Activation || cut.Commit < record.Cut.Commit ||
		!matchesRecordedMVCCStartupFormat(format, record, cut.Commit) {
		return errors.New("canonical MVCC startup generation differs from the replay record")
	}
	if !record.Committed {
		return s.verifyPendingStartupReplay(ctx, s.dir, s.db, record)
	}
	if s.protectedMVCC == nil && record.Format.ProtectedEvidence != "" {
		return errors.New("protected MVCC startup replay requires its configured signer scope")
	}
	return nil
}

func (s *pebbleStore) verifyUnrecordedStartupReplayFormat(cut MVCCStartupCut, format MemComparableMigrationResult) error {
	if format.ReplayActivation == 0 {
		return nil // A later snapshot may install its own format marker.
	}
	if format.ProtectedEvidence != "" && s.protectedMVCC == nil {
		return errors.New("protected MVCC startup replay requires its configured signer scope")
	}
	if format.ReplayActivation != cut.Activation.Index || cut.Commit < format.Cut.AppliedIndex {
		return errors.New("reopened MVCC startup generation differs from the verified activation or commit")
	}
	stages, err := siblingPathsWithPrefix(filepath.Dir(s.dir), startupReplayStagePrefix(s.dir))
	if err != nil {
		return err
	}
	if format.ReplayGeneration != "" || len(stages) != 0 {
		return errors.New("MVCC startup publication record is missing")
	}
	// Older successful split replays have only the format marker.
	// A stage beside an old marker is ambiguous and is preserved.
	return nil
}

func (r *MVCCStartupReplay) Close() error {
	var err error
	for _, st := range []*pebbleStore{r.candidate, r.legacy} {
		if st != nil && st.cache != nil {
			err = errors.Join(err, st.Close())
		}
	}
	if !r.retain {
		err = errors.Join(err, atomicdir.RemoveAll(r.root))
	}
	return err
}
