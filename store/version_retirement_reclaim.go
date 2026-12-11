package store

import (
	"bytes"
	"context"
	"encoding/json"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const retirementReclaimPageVersions = 256
const retirementReclaimPageBytes = 4 << 20

type versionRetirementReclamation struct {
	epoch   uint64
	current uint64
}

func (r *versionRetirementReclamation) retain(epoch uint64) (bool, error) {
	if r == nil {
		return false, nil
	}
	if epoch > r.current {
		return false, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return epoch > r.epoch, nil
}

func (opts ExportVersionsOptions) retiredOrReclaimed(version MVCCVersion) (bool, error) {
	retain, err := opts.reclamation.retain(version.adoptionEpoch)
	if err != nil || retain {
		return retain, err
	}
	if opts.retirement == nil {
		return false, nil
	}
	return opts.retirement.retired(version.Key, version.Value, version.CommitTS, version.adoptionEpoch)
}

// A nil page means the committed record requires no further physical work.
func (state versionRetirementState) reclamationOptions(jobID uint64, id string) (*ExportVersionsOptions, error) {
	for _, entry := range state.records {
		record := entry.record
		if record.ID != id || record.JobID != jobID {
			continue
		}
		if entry.match == nil || record.Epoch > state.adoptionEpoch {
			return nil, errors.WithStack(ErrVersionRetirementUnavailable)
		}
		// Use the same bounds for the identity check and for the whole page.
		record.StartKey, record.EndKey = bytes.Clone(record.StartKey), bytes.Clone(record.EndKey)
		encoded, err := json.Marshal(record)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if !bytes.Equal(encoded, entry.encoded) {
			return nil, errors.WithStack(ErrVersionRetirementConflict)
		}
		if record.NoReclaim || state.reclamation[id].Done {
			return nil, nil
		}
		return &ExportVersionsOptions{
			StartKey: record.StartKey, EndKey: record.EndKey,
			MaxCommitTSInclusive: record.CommitCeiling, ReadTS: math.MaxUint64,
			ExcludeLegacyAliases: true, AcceptVersion: entry.match, includeRetired: true,
			reclamation: &versionRetirementReclamation{epoch: record.Epoch, current: state.adoptionEpoch},
			MaxVersions: retirementReclaimPageVersions, MaxBytes: retirementReclaimPageBytes,
			MaxScannedBytes: retirementReclaimPageBytes,
			Cursor:          bytes.Clone(state.reclamation[id].NextCursor),
		}, nil
	}
	return nil, errors.WithStack(ErrVersionRetirementUnavailable)
}

func (state *versionRetirementState) recordReclamation(id string, result CleanupVersionsResult) {
	if state.reclamation == nil {
		state.reclamation = make(map[string]CleanupVersionsResult)
	}
	result.NextCursor = bytes.Clone(result.NextCursor)
	state.reclamation[id] = result
}

// ReclaimVersionRetirement is local physical GC, not a Raft operation. Its only
// authority is an already committed, immutable retirement. All writers reject
// retired versions. New ownership may adopt a row with a newer epoch, which
// this reclamation must preserve. Reaching the end is monotonic until a restore
// (which discards this disposable progress). Applied indexes are untouched.
func (s *pebbleStore) ReclaimVersionRetirement(ctx context.Context, jobID uint64, id string) (CleanupVersionsResult, error) {
	if s.raftEntryScopeFrom(ctx) != nil {
		return CleanupVersionsResult{}, errors.WithStack(ErrRaftControlScopeRequired)
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if s.db == nil {
		return CleanupVersionsResult{}, s.unavailableDBError()
	}
	opts, err := s.versionRetirement.reclamationOptions(jobID, id)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if opts == nil {
		return CleanupVersionsResult{Done: true}, nil
	}
	if err := s.checkMVCCHistoryUnheldLocked(); err != nil {
		return CleanupVersionsResult{}, err
	}
	exported, err := s.exportVersionsFromLocked(ctx, s.db, *opts, true)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.keys.stageCleanupVersionDeletes(batch, exported.Versions); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return CleanupVersionsResult{}, errors.WithStack(err)
	}
	result := cleanupResult(exported)
	s.versionRetirement.recordReclamation(id, result)
	return result, nil
}

func (s *mvccStore) ReclaimVersionRetirement(ctx context.Context, jobID uint64, id string) (CleanupVersionsResult, error) {
	if s.memoryEntryScope(ctx) != nil {
		return CleanupVersionsResult{}, errors.WithStack(ErrRaftControlScopeRequired)
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()
	page, err := s.versionRetirement.reclamationOptions(jobID, id)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if page == nil {
		return CleanupVersionsResult{Done: true}, nil
	}
	if _, held := s.raftControl[string(mvccHistoryHoldKey)]; held {
		return CleanupVersionsResult{}, errors.WithStack(ErrMVCCHistoryHeld)
	}
	opts := normalizeExportVersionsOptions(*page)
	pos, err := decodeExportCursorForOptions(opts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	exported, err := s.exportVersionsLocked(ctx, opts, pos)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	for _, version := range exported.Versions {
		s.removeVersionLocked(version.Key, version.CommitTS)
	}
	result := cleanupResult(exported)
	s.versionRetirement.recordReclamation(id, result)
	return result, nil
}
