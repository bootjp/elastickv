package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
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
	return errors.New("unfinished MVCC migration requires the pinned v1 binary")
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

func matchesRecordedMVCCStartupFormat(format MemComparableMigrationResult, record mvccStartupReplayRecord, commit uint64) bool {
	if format.ReplayGeneration == record.Stage {
		return format.ReplayActivation == record.Cut.Activation.Index && format.Cut == record.Format.Cut
	}
	return record.Committed && format.ReplayGeneration == "" && format.ReplayActivation == 0 && commit > record.Cut.Commit
}
