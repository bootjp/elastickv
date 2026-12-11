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
	replay.legacy, err = newPebbleStoreInFormat(dir, pebbleLegacyKeys, s.startupReplayOptions())
	if err != nil {
		return nil, errors.Join(err, replay.Close())
	}
	return replay, nil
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
	r.candidate, err = newPebbleStoreInFormat(dir, pebbleMemComparableKeys, r.legacy.startupReplayOptions())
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
	dir := r.candidate.dir
	if err := r.candidate.Close(); err != nil {
		return err
	}
	if err := r.seal(ctx, dir, cut); err != nil {
		return err
	}
	if err := r.live.copyRaftGenerationStamp(dir); err != nil {
		return err
	}
	format, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	if err := r.exchange(ctx, dir, expected, format, cut); err != nil {
		return err
	}
	// The previous FSM can be reclaimed after the WAL was synced and
	// the new canonical image reopened at the authenticated cut.
	r.retain = false
	return nil
}

func (r *MVCCStartupReplay) seal(ctx context.Context, dir string, cut MVCCStartupCut) error {
	result, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	result.ReplayActivation = cut.Activation.Index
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
	path := r.legacy.dir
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
	format MemComparableMigrationResult, cut MVCCStartupCut,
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
	if err := syncPebbleDirectory(r.root); err != nil {
		return err
	}
	parent := filepath.Dir(s.dir)
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	if err := s.db.Close(); err != nil {
		return errors.WithStack(err)
	}
	s.db = nil
	s.cache.Unref()
	s.cache = nil
	if err := atomicdir.Exchange(s.dir, dir); err != nil {
		return errors.Join(err, s.reopenStoreDB(s.dir))
	}
	r.retain = true
	s.keys = pebbleMemComparableKeys
	if err := errors.Join(syncPebbleDirectory(r.root), syncPebbleDirectory(parent)); err != nil {
		return err
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	return s.verifyExchangedStartupReplay(ctx, expected, format, cut)
}

func (s *pebbleStore) verifyExchangedStartupReplay(ctx context.Context, expected pebbleSnapshotMetadata,
	format MemComparableMigrationResult, cut MVCCStartupCut,
) error {
	if err := s.reloadInstalledSnapshot(&expected); err != nil {
		return err
	}
	if err := s.validateMVCCStartupCut(ctx, cut); err != nil {
		return err
	}
	installed, err := readMigrationFormat(s.dir)
	if err != nil || installed != format {
		return errors.Join(errors.New("reopened MVCC format differs from the verified startup generation"), err)
	}
	if s.protectedMVCC != nil {
		return s.verifyProtectedMVCCStartup(ctx, s.db, cut)
	}
	return nil
}

func (s *pebbleStore) recoverMVCCStartupReplay(ctx context.Context, cut MVCCStartupCut) error {
	if err := s.verifyStartupReplayFormat(ctx, cut); err != nil {
		return err
	}
	parent := filepath.Dir(s.dir)
	paths, err := siblingPathsWithPrefix(parent, filepath.Base(s.dir)+"-"+mvccStartupReplayTag+"-")
	if err != nil {
		return err
	}
	for _, path := range paths {
		if err := atomicdir.RemoveAll(path); err != nil {
			return errors.WithStack(err)
		}
	}
	if len(paths) == 0 {
		return nil
	}
	return syncPebbleDirectory(parent)
}

func (s *pebbleStore) verifyStartupReplayFormat(ctx context.Context, cut MVCCStartupCut) error {
	result, err := readMigrationFormat(s.dir)
	if err != nil || result.ReplayActivation == 0 {
		return err
	}
	if result.ReplayActivation != cut.Activation.Index || cut.Commit < result.Cut.AppliedIndex {
		return errors.New("reopened MVCC startup generation differs from the verified activation or commit")
	}
	if s.protectedMVCC != nil || cut.Commit != result.Cut.AppliedIndex {
		return nil
	}
	observed := result
	if err := digestStartupCandidate(ctx, s.db, &observed); err != nil {
		return err
	}
	if observed != result {
		return errors.New("reopened MVCC data differs from the verified startup generation")
	}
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
