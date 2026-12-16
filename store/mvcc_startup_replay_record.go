package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// This record lives beside the canonical DB, so exchange cannot move it.
// The authenticated cut digest binds the selected snapshot and WAL generation.
type mvccStartupReplayRecord struct {
	Version          int
	Committed        bool
	Stage            string
	SourceIndex      uint64
	SourceGeneration [32]byte
	Cut              MVCCStartupCut
	Format           MemComparableMigrationResult
}

func startupReplayRecordName(dir string) string {
	return filepath.Base(dir) + "-startup-replay.json"
}

func startupReplayStagePrefix(dir string) string {
	return filepath.Base(dir) + "-" + mvccStartupReplayTag + "-"
}

func (s *pebbleStore) readStartupReplayRecord() (*mvccStartupReplayRecord, error) {
	body, err := readMigrationSmallFile(filepath.Join(filepath.Dir(s.dir), startupReplayRecordName(s.dir)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r mvccStartupReplayRecord
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, errors.Wrap(err, "decode MVCC startup replay record")
	}
	if !r.validSource(s.dir) || !r.validCandidate() {
		return nil, errors.New("invalid MVCC startup replay record scope")
	}
	return &r, nil
}

func (r mvccStartupReplayRecord) validSource(dir string) bool {
	return r.Version == 1 && r.Stage == filepath.Base(r.Stage) && strings.HasPrefix(r.Stage, startupReplayStagePrefix(dir)) &&
		r.SourceIndex < r.Cut.Activation.Index && validMVCCStartupCut(r.Cut)
}

func (r mvccStartupReplayRecord) validCandidate() bool {
	return r.Format.Format == mvccV2Comparer.Name && r.Format.ReplayGeneration == r.Stage &&
		r.Format.ReplayActivation == r.Cut.Activation.Index && r.Format.Cut.AppliedIndex == r.Cut.Commit &&
		r.Format.Cut.RaftDigest == hex.EncodeToString(r.Cut.WALDigest[:])
}

func (s *pebbleStore) writeStartupReplayRecord(r mvccStartupReplayRecord) error {
	body, err := json.Marshal(r)
	if err != nil {
		return errors.WithStack(err)
	}
	parent := filepath.Dir(s.dir)
	name := startupReplayRecordName(s.dir)
	tmp := filepath.Join(parent, name+".tmp")
	if err := atomicdir.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(err)
	}
	if err := writeMigrationFile(parent, filepath.Base(tmp), body); err != nil {
		return err
	}
	if err := atomicdir.RenameSibling(tmp, filepath.Join(parent, name)); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(parent)
}

func (r mvccStartupReplayRecord) stagePath(dir string) string {
	return filepath.Join(filepath.Dir(dir), r.Stage)
}

func (r mvccStartupReplayRecord) candidatePath(dir string) string {
	return filepath.Join(r.stagePath(dir), "candidate")
}

// Pending recovery checks the exact generation before the owner can select a
// snapshot or apply anything. The old directory remains named by the record.
func (s *pebbleStore) CheckMVCCStartupReplay(ctx context.Context, cut MVCCStartupCut) error {
	r, err := s.readStartupReplayRecord()
	if err != nil || r == nil {
		return err
	}
	if !r.matchesAuthenticatedCut(cut) {
		return errors.New("MVCC startup replay record differs from the authenticated Raft cut")
	}
	if r.Committed {
		return s.verifyCommittedStartupReplayRange(r.Cut.Commit, cut.Commit)
	}
	return s.verifyPendingStartupReplayBase(ctx, *r)
}

func (r mvccStartupReplayRecord) matchesAuthenticatedCut(cut MVCCStartupCut) bool {
	activation := r.Cut.Activation
	// The WAL receipt authenticates the entry identity. Its configuration
	// index becomes available once the owner has recovered the full cut.
	activation.ConfigurationIndex = 0
	return activation == cut.Activation && cut.Commit >= r.Cut.Commit &&
		(r.Committed || (cut.Commit == r.Cut.Commit && cut.WALDigest == r.Cut.WALDigest))
}

func (s *pebbleStore) verifyCommittedStartupReplayRange(minimum, maximum uint64) error {
	if s.keys != pebbleMemComparableKeys {
		return errors.New("committed MVCC startup replay lost its canonical v2 generation")
	}
	have, present, err := s.LastAppliedIndex()
	if err != nil || !present || have < minimum || have > maximum {
		return errors.Join(errors.New("canonical FSM applied index is outside the committed startup range"), err)
	}
	return nil
}

func (s *pebbleStore) verifyPendingStartupReplayBase(ctx context.Context, r mvccStartupReplayRecord) error {
	if s.keys == pebbleMemComparableKeys {
		if err := verifyStartupReplaySource(r.candidatePath(s.dir), r); err != nil {
			return err
		}
		return s.verifyPendingStartupReplay(ctx, s.dir, s.db, r)
	}
	sourceIndex, _, err := s.LastAppliedIndex()
	if err != nil || sourceIndex != r.SourceIndex {
		return errors.Join(errors.New("canonical v1 FSM differs from the prepared startup source"), err)
	}
	if err := r.verifySourceGeneration(s.dir); err != nil {
		return err
	}
	return s.verifyStagedStartupReplay(ctx, r)
}

func verifyStartupReplaySource(path string, r mvccStartupReplayRecord) (err error) {
	info, err := atomicdir.Lstat(path)
	if err != nil || !info.IsDir() {
		return errors.Join(errors.New("prepared MVCC startup source is missing"), err)
	}
	if err := r.verifySourceGeneration(path); err != nil {
		return err
	}
	db, err := openMigrationDB(path, pebbleLegacyKeys.comparer(), true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	index, err := migrationAppliedIndex(db, metaAppliedIndexBytes)
	if r.SourceIndex == 0 && errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil || index != r.SourceIndex {
		return errors.Join(errors.New("prepared MVCC startup source index differs"), err)
	}
	return nil
}

func (s *pebbleStore) verifyStagedStartupReplay(ctx context.Context, r mvccStartupReplayRecord) (err error) {
	dir := r.candidatePath(s.dir)
	db, err := openMigrationDB(dir, mvccV2Comparer, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return s.verifyPendingStartupReplay(ctx, dir, db, r)
}

func (s *pebbleStore) verifyPendingStartupReplay(ctx context.Context, dir string, db *pebble.DB, r mvccStartupReplayRecord) error {
	format, err := readMigrationFormat(dir)
	if err != nil || format != r.Format {
		return errors.Join(errors.New("MVCC startup image differs from the prepared generation"), err)
	}
	if err := r.verifySourceGeneration(dir); err != nil {
		return err
	}
	if err := s.verifyStartupReplaySignature(dir, r); err != nil {
		return err
	}
	if err := digestStartupCandidate(ctx, db, &format); err != nil {
		return err
	}
	if format != r.Format {
		return errors.New("MVCC startup data differs from the prepared generation")
	}
	return nil
}

func (s *pebbleStore) verifyStartupReplaySignature(dir string, record mvccStartupReplayRecord) error {
	if s.protectedMVCC == nil {
		if record.Format.ProtectedEvidence != "" {
			return errors.New("protected MVCC startup replay requires its configured signer scope")
		}
		return nil
	}
	proof, _, err := s.readProtectedMVCCProof(dir, record.Cut)
	if err != nil {
		return err
	}
	if e := proof.Evidence; e.Commit != record.Cut.Commit || e.WALDigest != record.Cut.WALDigest ||
		e.CandidateDigest != record.Format.CandidateDigest || e.SourceDigest != record.Format.SourceDigest {
		return errors.New("signed MVCC startup image differs from the prepared cut")
	}
	return nil
}

// Commit runs after the Raft owner has synced the WAL and published the
// recovered peer inventory. Only the source named by this record is removed.
func (s *pebbleStore) CommitMVCCStartupReplay() error {
	r, err := s.readStartupReplayRecord()
	if err != nil || r == nil {
		return err
	}
	if !s.startupReplayVerified {
		return errors.New("MVCC startup replay publication has no verified canonical generation")
	}
	parent := filepath.Dir(s.dir)
	if !r.Committed {
		r.Committed = true
		if err := s.writeStartupReplayRecord(*r); err != nil {
			return err
		}
	}
	// A prior commit rename may have survived an unsuccessful directory sync.
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	path := r.stagePath(s.dir)
	if _, err := atomicdir.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return errors.WithStack(err)
	}
	if err := atomicdir.RemoveAll(path); err != nil {
		return errors.WithStack(err)
	}
	return syncPebbleDirectory(parent)
}

func matchesRecordedMVCCStartupFormat(format MemComparableMigrationResult, record mvccStartupReplayRecord, commit uint64) bool {
	if format.ReplayGeneration == record.Stage {
		return format.ReplayActivation == record.Cut.Activation.Index && format.Cut == record.Format.Cut
	}
	return record.Committed && format.ReplayGeneration == "" && format.ReplayActivation == 0 && commit > record.Cut.Commit
}

func startupReplaySourceGeneration(dir string) ([32]byte, error) {
	stamp, err := readMigrationSmallFile(filepath.Join(dir, atomicdir.SnapshotGenerationFile))
	if errors.Is(err, os.ErrNotExist) {
		return [32]byte{}, nil
	}
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(stamp), nil
}

func (r mvccStartupReplayRecord) verifySourceGeneration(dir string) error {
	got, err := startupReplaySourceGeneration(dir)
	if err != nil || got != r.SourceGeneration {
		return errors.Join(errors.New("FSM snapshot generation differs from the prepared startup source"), err)
	}
	return nil
}
