package store

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Local rows can contradict the attestation. They cannot establish completeness
// or distinguish successful cleanup from abandonment.
func (s *pebbleStore) checkLocalMigrationDrainEvidence(ctx context.Context, scope *raftEntryScope, jobs []MigrationDrainJob) error {
	if err := checkMigrationDrainHistoryHold(ctx, s); err != nil {
		return err
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	if err := s.checkDrainedImports(jobs); err != nil {
		return err
	}
	return s.checkDrainedControls(ctx, scope)
}

func (s *pebbleStore) checkDrainedImports(jobs []MigrationDrainJob) error {
	acks, err := s.readMigrationImportAcks()
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	for id := range acks {
		if !migrationDrainCoversImport(jobs, id) {
			return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory omits or contradicts a local import")
		}
	}
	// Matching a bracket accounts for its import, but cleanup must also
	// retire the local receipt before the target is drained.
	if len(acks) != 0 {
		return errors.Wrap(ErrMVCCHistoryNotDrained, "legacy target import receipt is still present")
	}
	return nil
}

func (s *pebbleStore) checkDrainedControls(ctx context.Context, scope *raftEntryScope) error {
	if err := s.checkMigrationDrainReadiness(ctx, scope.batch); err != nil {
		return err
	}
	if err := s.checkOnlineMigrationDrain(ctx, scope.batch, "source", closedMigrationDrainSource); err != nil {
		return err
	}
	if err := s.checkOnlineMigrationDrain(ctx, scope.batch, "target", closedMigrationDrainTarget); err != nil {
		return err
	}
	for _, kind := range []string{"frame", "receipt"} {
		if err := s.checkOnlineMigrationDrain(ctx, scope.batch, kind, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *pebbleStore) checkMigrationDrainReadiness(ctx context.Context, reader pebble.Reader) (err error) {
	prefix := s.keys.meta([]byte(migrationReadyPrefix))
	iter, err := reader.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for ok := iter.First(); ok; ok = iter.Next() {
		key := s.keys.rawMetadata(iter.Key())
		if !isTargetReadinessRecordKey(key) {
			continue
		}
		raw, err := iter.ValueAndErr()
		if err != nil {
			return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
		}
		if err := checkDrainedReadiness(key, raw); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	return nil
}

func checkDrainedReadiness(key, raw []byte) error {
	state, valid := decodeTargetStagedReadinessState(raw)
	if !valid || state.JobID != binary.BigEndian.Uint64(key[len(migrationReadyPrefix):]) {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid migration readiness record")
	}
	if state.Armed && (state.TrackWrites || state.SourceWriteFence || state.SourceReadFence) {
		return errors.Wrapf(ErrMVCCHistoryNotDrained, "migration job %d still has an armed source guard", state.JobID)
	}
	return nil
}

// The caller supplies the untouched Raft entry context so the hold is read
// from the same view as the other drain evidence. Release deletes this key.
func checkMigrationDrainHistoryHold(ctx context.Context, s RaftControlMetadataStore) error {
	_, err := s.ReadRaftControlMetadata(ctx, mvccHistoryHoldKey)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	return errors.Wrap(ErrMVCCHistoryNotDrained, "legacy MVCC history hold is still present")
}

func migrationDrainCoversImport(jobs []MigrationDrainJob, id migrationAckID) bool {
	job, found := slices.BinarySearchFunc(jobs, id.jobID, compareDrainJobID)
	if !found {
		return false
	}
	brackets := jobs[job].Brackets
	i, found := slices.BinarySearchFunc(brackets, id.bracketID, func(bracket MigrationDrainBracket, id uint64) int {
		return cmp.Compare(bracket.BracketID, id)
	})
	return found && brackets[i].Outcome != MigrationDrainBracketEmpty
}

func (s *pebbleStore) checkOnlineMigrationDrain(ctx context.Context, reader pebble.Reader, kind string, closed func([]byte, uint64) (bool, error)) (err error) {
	logical := onlineMigrationKey(kind, 0, 0)
	physical, err := raftControlKey(logical)
	if err != nil {
		return err
	}
	key := s.keys.meta(physical)
	prefix := key[:len(key)-onlineMigrationPositionBytes]
	iter, err := reader.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for ok := iter.First(); ok; ok = iter.Next() {
		// Transfer records have no terminal state. Their presence alone
		// contradicts cleanup, even if their manifest is missing.
		if closed == nil {
			return errors.Wrapf(ErrMVCCHistoryNotDrained, "online migration %s is still present", kind)
		}
		if err := s.checkOnlineDrainRow(iter, len(prefix), closed); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	return nil
}

func (s *pebbleStore) checkOnlineDrainRow(iter *pebble.Iterator, prefixLen int, closed func([]byte, uint64) (bool, error)) error {
	key := iter.Key()
	if len(key) != prefixLen+onlineMigrationPositionBytes || binary.BigEndian.Uint64(key[len(key)-onlineSequenceKeyBytes:]) != 0 {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid online migration manifest key")
	}
	raw, err := iter.ValueAndErr()
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	body, err := s.decodeRaftControlValue(key, raw)
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	job := binary.BigEndian.Uint64(key[prefixLen:])
	done, err := closed(body, job)
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if !done {
		return errors.Wrapf(ErrMVCCHistoryNotDrained, "online migration job %d is still open", job)
	}
	return nil
}

func closedMigrationDrainSource(body []byte, job uint64) (bool, error) {
	var session OnlineMigrationSession
	if err := decodeOnlineTransfer(body, &session); err != nil {
		return false, err
	}
	if !validOnlineSessionHeader(session, job) {
		return false, errors.WithStack(ErrMigrationCaptureCorrupt)
	}
	return session.Closed && session.CleanupSequence == session.Sequence, nil
}

func closedMigrationDrainTarget(body []byte, job uint64) (bool, error) {
	var target OnlineMigrationTarget
	if err := decodeOnlineTransfer(body, &target); err != nil {
		return false, err
	}
	if !validOnlineMigrationTarget(target, job) {
		return false, errors.WithStack(ErrMigrationCaptureCorrupt)
	}
	return target.Closed && target.CleanupSequence == target.Sequence, nil
}
