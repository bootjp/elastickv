package store

import (
	"context"
	"path/filepath"

	"github.com/cockroachdb/errors"
)

const mvccStartupReplayTag = "startup-replay"

func (s *pebbleStore) recoverMVCCStartupReplay(ctx context.Context, cut MVCCStartupCut) error {
	record, err := s.readStartupReplayRecord()
	if err != nil {
		return err
	}
	if record != nil && !record.Committed {
		return errors.New("finish pending migration with the pinned v1 binary")
	}
	if err := s.reopenRecoveredV2(ctx, cut); err != nil {
		return err
	}
	if err := s.verifyStartupReplayFormat(cut, record); err != nil {
		return err
	}

	return nil
}

func (s *pebbleStore) verifyStartupReplayFormat(cut MVCCStartupCut, record *mvccStartupReplayRecord) error {
	format, err := readMigrationFormat(s.dir)
	if err != nil {
		return err
	}
	if record != nil {
		return s.verifyRecordedStartupReplayFormat(cut, format, *record)
	}
	return s.verifyUnrecordedStartupReplayFormat(cut, format)
}

func (s *pebbleStore) verifyRecordedStartupReplayFormat(cut MVCCStartupCut,
	format MemComparableMigrationResult, record mvccStartupReplayRecord,
) error {
	if record.Cut.Activation != cut.Activation || cut.Commit < record.Cut.Commit ||
		!matchesRecordedMVCCStartupFormat(format, record, cut.Commit) {
		return errors.New("canonical MVCC startup generation differs from the replay record")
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

// An interrupted publication must be resolved offline, even when the caller
// has no provisioning configuration and would otherwise skip WAL verification.
func (s *pebbleStore) validateStartupGeneration() error {
	index, err := s.loadMVCCActivationIndex()
	if err != nil {
		return err
	}
	s.mvccActivationIndex.Store(index)

	record, err := s.readStartupReplayRecord()
	if err != nil {
		return err
	}
	if record != nil && !record.Committed {
		return errors.WithStack(errors.Newf("pending MVCC publication at %q, run scripts/mvcc-offline.sh help", s.dir))
	}
	if index != 0 {
		return nil
	}
	format, err := readMigrationFormat(s.dir)
	if err != nil {
		return err
	}
	if record != nil || format.requiresActivation() {
		return errors.WithStack(errors.Newf("migrated v2 FSM at %q has no durable activation", s.dir))
	}
	return nil
}

func (f MemComparableMigrationResult) requiresActivation() bool {
	return f.ReplayActivation != 0 || f.ReplayGeneration != "" || f.ProtectedEvidence != "" || f.Cut.AppliedIndex != 0
}
