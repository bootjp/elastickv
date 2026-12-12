package store

import (
	"bytes"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func unadoptedImportVersions(versions []MVCCVersion) []MVCCVersion {
	for _, version := range versions {
		if version.adoptionEpoch != 0 {
			versions = append([]MVCCVersion(nil), versions...)
			for i := range versions {
				versions[i].adoptionEpoch = 0
			}
			break
		}
	}
	return versions
}

func retirementRecordMatches(entry compiledVersionRetirement, key, value []byte, ts uint64) (bool, error) {
	record := entry.record
	if ts > record.CommitCeiling || bytes.Compare(key, record.StartKey) < 0 ||
		(len(record.EndKey) != 0 && bytes.Compare(key, record.EndKey) >= 0) {
		return false, nil
	}
	if entry.match == nil {
		return false, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return entry.match(key, value), nil
}

func (state versionRetirementState) validateMigrationImport(opts ImportVersionsOptions) error {
	if !opts.AllowRetiredStaging {
		return state.validateImport(opts.Versions, opts.LogicalKey)
	}
	if !state.validRetiredStaging(opts) {
		return errors.WithStack(ErrMigrationRetired)
	}
	for _, version := range opts.Versions {
		key := opts.LogicalKey(version.Key)
		if bytes.Equal(key, version.Key) {
			return errors.WithStack(ErrMigrationRetired)
		}
		for _, record := range state.records {
			matched, err := retirementRecordMatches(record, key, version.Value, version.CommitTS)
			if err != nil {
				return err
			}
			if matched && record.record.JobID == opts.JobID {
				return errors.WithStack(ErrMigrationRetired)
			}
		}
	}
	return nil
}

func (state versionRetirementState) validRetiredStaging(opts ImportVersionsOptions) bool {
	return state.adoptionEpoch != 0 && opts.LogicalKey != nil && opts.JobID != 0
}

func (state versionRetirementState) retainedMigrationLookup(lookup migrationVersionLookup) migrationVersionLookup {
	return func(key []byte, ts uint64) (VersionedValue, bool, error) {
		version, found, err := lookup(key, ts)
		if err != nil || !found {
			return version, found, err
		}
		retired, err := state.retired(key, version.Value, version.TS, version.adoptionEpoch)
		if err != nil || retired {
			return VersionedValue{}, false, err
		}
		return version, true, nil
	}
}

func (state versionRetirementState) authorizeVersionAdoption(opts PromoteVersionsOptions, version MVCCVersion) (bool, error) {
	var adopt bool
	for _, record := range state.records {
		matched, err := retirementRecordMatches(record, version.Key, version.Value, version.CommitTS)
		if err != nil {
			return false, err
		}
		if !matched {
			continue
		}
		if opts.AdoptionAuthority == nil || opts.AppliedIndex == 0 || state.adoptionEpoch == 0 || opts.JobID == record.record.JobID {
			return false, errors.WithStack(ErrMigrationRetired)
		}
		if err := opts.AdoptionAuthority(version, record.record.clone()); err != nil {
			return false, err
		}
		adopt = true
	}
	return adopt, nil
}

func (state versionRetirementState) planVersionAdoptions(opts PromoteVersionsOptions, versions []promotedVersion) ([]promotedVersion, uint64, error) {
	epoch, err := state.promotionEpoch(opts.AppliedIndex)
	if err != nil {
		return nil, 0, err
	}
	if len(state.records) == 0 {
		return versions, epoch, nil
	}
	versions = append([]promotedVersion(nil), versions...)
	for i := range versions {
		adopt, err := state.authorizeVersionAdoption(opts, versions[i].target)
		if err != nil {
			return nil, 0, err
		}
		if adopt {
			versions[i].target.adoptionEpoch = epoch
		}
	}
	return versions, epoch, nil
}

// Count replicated promotion commands, not locally retained rows. Compaction
// may leave different historical rows on otherwise equivalent replicas.
func (state versionRetirementState) promotionEpoch(appliedIndex uint64) (uint64, error) {
	if state.adoptionEpoch == 0 || appliedIndex == 0 {
		return state.adoptionEpoch, nil
	}
	return nextVersionAdoptionEpoch(state.adoptionEpoch)
}

func replayedPromotionResult(state PromotionState) PromoteVersionsResult {
	return PromoteVersionsResult{Done: state.Done, NextCursor: bytes.Clone(state.Cursor),
		TotalPromotedRows: state.PromotedRows, MaxPromotedTS: state.MaxPromotedTS}
}

func (state versionRetirementState) planPromotionWrites(opts PromoteVersionsOptions, exported ExportVersionsResult, versions []promotedVersion, result PromoteVersionsResult, lookup migrationVersionLookup) (migrationPromotionPlan, error) {
	versions, epoch, err := state.planVersionAdoptions(opts, versions)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	if opts.AdoptionAuthority != nil {
		lookup = state.retainedMigrationLookup(lookup)
	}
	writes, err := promotionWrites(versions, opts.AllowLegacyVersionOverwrite, lookup)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	return migrationPromotionPlan{exported: exported, versions: versions, writes: writes, result: result, epoch: epoch}, nil
}

func (s *mvccStore) putMigratedVersionLocked(version MVCCVersion) {
	if version.Tombstone {
		s.deleteVersionLocked(version.Key, version.CommitTS)
	} else {
		s.putVersionLocked(version.Key, version.Value, version.CommitTS, version.ExpireAt)
	}
	existing, _ := s.entryTreeGet(version.Key)
	versions, _ := existing.([]VersionedValue)
	index := findVersionIndex(versions, version.CommitTS)
	versions[index].adoptionEpoch = version.adoptionEpoch
}

func (s *pebbleStore) stageVersionAdoptionEpochBatch(batch *pebble.Batch, epoch uint64) error {
	key, err := raftControlKey([]byte(versionAdoptionMetadataKey))
	if err != nil {
		return err
	}
	key = s.keys.meta(key)
	body, state, err := s.encryptForKey(key, encodeVersionAdoptionEpoch(epoch), 0, false)
	if err != nil {
		return err
	}
	return errors.WithStack(batch.Set(key, encodeValue(body, false, 0, state), nil))
}

func (s *pebbleStore) lockPromotionRetirement() func() {
	s.dbMu.RLock()
	if s.versionRetirement.adoptionEpoch == 0 {
		return s.dbMu.RUnlock
	}
	s.dbMu.RUnlock()
	s.dbMu.Lock()
	return s.dbMu.Unlock
}
