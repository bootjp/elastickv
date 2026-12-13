package store

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	migrationPromotionDoneFlag          byte = 1
	migrationPromotionStateVersion2Flag byte = 1 << 7
)

type promotedVersion struct {
	staged MVCCVersion
	target MVCCVersion
}

type migrationPromotionPlan struct {
	exported ExportVersionsResult
	versions []promotedVersion
	writes   []MVCCVersion
	result   PromoteVersionsResult
	epoch    uint64
}

// CheckMigrationPromotion gates job-scoped promotion at every entry point.
// Every v3 split includes the legacy alias bracket. The ACK map records
// sequence and cursor, but cannot prove a sealed, complete bracket (even an
// empty one). Neither scanning staging nor a cached Done can supply that proof.
// Admitting a job requires an activated v4 identity binding the route and
// complete bracket manifest to the sealed source history, including absences.
func CheckMigrationPromotion(job uint64) error {
	if job != 0 {
		return errors.WithStack(ErrLegacyAliasMigration)
	}
	return nil
}

func validatePromoteVersionsOptions(opts PromoteVersionsOptions) error {
	if opts.TargetKey == nil {
		return errors.New("migration promote target key mapper is required")
	}
	// Promotion deletes the source rows after copying. Reject alias ranges
	// before scanning so pruned history cannot change the verdict.
	if intersectsStagingNamespace(opts.StartKey, opts.EndKey) || MigrationRangeTouchesLegacyAlias(opts.StartKey, opts.EndKey) {
		return errors.WithStack(ErrLegacyAliasMigration)
	}
	return CheckMigrationPromotion(opts.JobID)
}

func promotedVersionsFromStaged(opts PromoteVersionsOptions, versions []MVCCVersion) ([]promotedVersion, PromoteVersionsResult, error) {
	out := make([]promotedVersion, 0, len(versions))
	result := PromoteVersionsResult{PromotedRows: uint64(len(versions))} //nolint:gosec // len is bounded by MaxVersions.
	for _, staged := range versions {
		targetKey, ok := opts.TargetKey(staged.Key)
		if !ok {
			return nil, PromoteVersionsResult{}, errors.WithStack(errors.Newf("migration promote target key rejected staged key %q", string(staged.Key)))
		}
		if ExtractLegacyListUserKeyFromDelta(targetKey) != nil {
			return nil, PromoteVersionsResult{}, errors.WithStack(ErrLegacyAliasMigration)
		}
		target := MVCCVersion{
			Key:       bytes.Clone(targetKey),
			CommitTS:  staged.CommitTS,
			Tombstone: staged.Tombstone,
			Value:     bytes.Clone(staged.Value),
			KeyFamily: staged.KeyFamily,
			ExpireAt:  staged.ExpireAt,
		}
		if err := validateImportVersion(target); err != nil {
			return nil, PromoteVersionsResult{}, err
		}
		result.PromotedBytes += versionExportSize(target.Key, len(target.Value))
		if target.CommitTS > result.MaxPromotedTS {
			result.MaxPromotedTS = target.CommitTS
		}
		out = append(out, promotedVersion{
			staged: staged,
			target: target,
		})
	}
	return out, result, nil
}

func (s *mvccStore) PromoteVersions(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return PromoteVersionsResult{}, err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if _, retired := s.migrationRetired[opts.JobID]; retired {
		return PromoteVersionsResult{}, errors.WithStack(ErrMigrationRetired)
	}
	if err := validatePromoteVersionsOptions(opts); err != nil {
		return PromoteVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return PromoteVersionsResult{Done: true}, nil
	}
	if s.historyHeldLocked() {
		return PromoteVersionsResult{}, errors.WithStack(ErrMVCCHistoryHeld)
	}
	return s.promoteMemoryVersionsLocked(ctx, opts)
}

func (s *mvccStore) promoteMemoryVersionsLocked(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	state, cursor := s.promotionStateAndCursorLocked(opts)
	if s.versionRetirement.promotionReplayed(opts.AppliedIndex, s.controlAppliedIndex) {
		return replayedPromotionResult(state), nil
	}
	if opts.JobID != 0 && state.Done {
		epoch, err := s.versionRetirement.promotionEpoch(opts.AppliedIndex)
		if err != nil {
			return PromoteVersionsResult{}, err
		}
		s.publishMemoryPromotionEpoch(epoch, opts.AppliedIndex)
		return PromoteVersionsResult{Done: true, TotalPromotedRows: state.PromotedRows, MaxPromotedTS: state.MaxPromotedTS}, nil
	}
	plan, err := s.planMemoryPromotionLocked(ctx, opts, cursor)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	s.applyMemoryPromotionLocked(plan.versions, plan.writes)
	s.publishMemoryPromotionEpoch(plan.epoch, opts.AppliedIndex)
	result, updatedState := finishPromotionResult(opts, state, plan.exported, plan.result)
	if result.MaxPromotedTS > s.lastCommitTS {
		s.lastCommitTS = result.MaxPromotedTS
	}
	if updatedState != nil {
		s.migrationPromotions[opts.JobID] = clonePromotionState(*updatedState)
	}
	return result, nil
}

func (s *mvccStore) publishMemoryPromotionEpoch(epoch, index uint64) {
	if epoch > s.versionRetirement.adoptionEpoch {
		s.raftControl[versionAdoptionMetadataKey] = encodeVersionAdoptionEpoch(epoch)
		s.versionRetirement.adoptionEpoch = epoch
	}
	if epoch != 0 && index > s.controlAppliedIndex {
		s.controlAppliedIndex = index
	}
}

func (s *mvccStore) planMemoryPromotionLocked(
	ctx context.Context,
	opts PromoteVersionsOptions,
	cursor []byte,
) (migrationPromotionPlan, error) {
	exportOpts := normalizeExportVersionsOptions(ExportVersionsOptions{
		StartKey:        opts.StartKey,
		EndKey:          opts.EndKey,
		Cursor:          cursor,
		MaxVersions:     opts.MaxVersions,
		MaxBytes:        opts.MaxBytes,
		MaxScannedBytes: opts.MaxScannedBytes,
	})
	pos, err := decodeExportCursorForOptions(exportOpts)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	exported, err := s.exportVersionsLocked(ctx, exportOpts, pos)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	toPromote, promoted, err := promotedVersionsFromStaged(opts, exported.Versions)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	lookup := s.lookupMigrationHead
	if opts.AppliedIndex == 0 {
		lookup = s.lookupMigrationVersion
	}
	return s.versionRetirement.planPromotionWrites(opts, exported, toPromote, promoted, lookup)
}

func (s *mvccStore) applyMemoryPromotionLocked(toPromote []promotedVersion, writes []MVCCVersion) {
	for _, version := range writes {
		s.putMigratedVersionLocked(version)
	}
	for _, version := range toPromote {
		s.removeVersionLocked(version.staged.Key, version.staged.CommitTS)
	}
}

func (s *mvccStore) promotionStateAndCursorLocked(opts PromoteVersionsOptions) (PromotionState, []byte) {
	if opts.JobID == 0 {
		return PromotionState{}, opts.Cursor
	}
	state, ok := s.migrationPromotions[opts.JobID]
	if !ok {
		return PromotionState{}, nil
	}
	state = clonePromotionState(state)
	return state, state.Cursor
}

func (s *mvccStore) MigrationPromotionState(_ context.Context, jobID uint64) (PromotionState, bool, error) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	state, ok := s.migrationPromotions[jobID]
	return clonePromotionState(state), ok, nil
}

func (s *mvccStore) removeVersionLocked(key []byte, commitTS uint64) {
	existing, ok := s.entryTreeGet(key)
	if !ok {
		return
	}
	versions, _ := existing.([]VersionedValue)
	idx := findVersionIndex(versions, commitTS)
	if idx < 0 {
		return
	}
	next := make([]VersionedValue, len(versions)-1)
	copy(next, versions[:idx])
	copy(next[idx:], versions[idx+1:])
	if len(next) == 0 {
		s.entryTreeRemove(key)
		return
	}
	s.entryTreePut(bytes.Clone(key), next)
}

func findVersionIndex(versions []VersionedValue, commitTS uint64) int {
	for i := range versions {
		if versions[i].TS == commitTS {
			return i
		}
	}
	return -1
}

func (s *pebbleStore) PromoteVersions(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	unlock := s.lockPromotionRetirement()
	defer unlock()
	if s.db == nil {
		return PromoteVersionsResult{}, s.unavailableDBError()
	}
	return s.promoteVersionsLocked(ctx, opts)
}

func (s *pebbleStore) promoteVersionsLocked(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return PromoteVersionsResult{}, err
	}
	if err := validatePromoteVersionsOptions(opts); err != nil {
		return PromoteVersionsResult{}, err
	}
	if err := s.checkPhysicalMigrationCleanupLocked(); err != nil {
		return PromoteVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return PromoteVersionsResult{Done: true}, nil
	}
	return s.promotePebblePageLocked(ctx, opts)
}

func (s *pebbleStore) promotePebblePageLocked(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error) {
	state, cursor, replayed, err := s.pebblePromotionProgress(opts)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	if replayed {
		return replayedPromotionResult(state), nil
	}
	writeOpts := s.promotionWriteOpts(opts.AppliedIndex)
	if opts.JobID != 0 && state.Done {
		return s.finishCompletedPebblePromotion(opts, state, writeOpts)
	}
	opts.Cursor = cursor
	plan, err := s.planPebblePromotionLocked(ctx, opts)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	result, stateToWrite := finishPromotionResult(opts, state, plan.exported, plan.result)
	return s.finishPebblePromotion(
		opts.OnlineGuard,
		plan.versions,
		plan.writes,
		opts.JobID,
		stateToWrite,
		result,
		opts.AppliedIndex,
		result.MaxPromotedTS,
		writeOpts,
		plan.epoch,
	)
}

func (s *pebbleStore) finishCompletedPebblePromotion(opts PromoteVersionsOptions, state PromotionState, writeOpts *pebble.WriteOptions) (PromoteVersionsResult, error) {
	result := replayedPromotionResult(state)
	epoch, err := s.versionRetirement.promotionEpoch(opts.AppliedIndex)
	if err != nil {
		return PromoteVersionsResult{}, err
	}
	return s.finishPebblePromotion(opts.OnlineGuard, nil, nil, opts.JobID, nil, result, opts.AppliedIndex, state.MaxPromotedTS, writeOpts, epoch)
}

func (state versionRetirementState) promotionReplayed(index, persisted uint64) bool {
	return state.adoptionEpoch != 0 && index != 0 && index <= persisted
}

func (s *pebbleStore) pebblePromotionProgress(opts PromoteVersionsOptions) (PromotionState, []byte, bool, error) {
	state, cursor, err := s.pebblePromotionStateAndCursor(opts)
	if err != nil {
		return PromotionState{}, nil, false, err
	}
	replayed, err := s.pebblePromotionReplayed(opts.AppliedIndex)
	return state, cursor, replayed, err
}

func (s *pebbleStore) pebblePromotionReplayed(index uint64) (bool, error) {
	if s.versionRetirement.adoptionEpoch == 0 || index == 0 {
		return false, nil
	}
	persisted, present, err := s.readAppliedIndexLocked()
	return present && index <= persisted, err
}

func (s *pebbleStore) promotionWriteOpts(appliedIndex uint64) *pebble.WriteOptions {
	if appliedIndex > 0 {
		return s.raftApplyWriteOpts()
	}
	return s.directApplyWriteOpts()
}

func (s *pebbleStore) finishPebblePromotion(
	guard *OnlineMaintenanceGuard,
	toPromote []promotedVersion,
	targets []MVCCVersion,
	jobID uint64,
	stateToWrite *PromotionState,
	result PromoteVersionsResult,
	appliedIndex uint64,
	maxPromotedTS uint64,
	writeOpts *pebble.WriteOptions,
	adoptionEpoch uint64,
) (PromoteVersionsResult, error) {
	if len(toPromote) == 0 && stateToWrite == nil && appliedIndex == 0 && maxPromotedTS == 0 {
		return result, nil
	}
	if err := s.commitPebblePromoteVersions(
		guard,
		toPromote,
		targets,
		jobID,
		stateToWrite,
		appliedIndex,
		maxPromotedTS,
		writeOpts,
		adoptionEpoch,
	); err != nil {
		return PromoteVersionsResult{}, err
	}
	return result, nil
}

func (s *pebbleStore) planPebblePromotionLocked(
	ctx context.Context,
	opts PromoteVersionsOptions,
) (migrationPromotionPlan, error) {
	exported, err := s.exportVersionsLocked(ctx, ExportVersionsOptions{
		StartKey:        opts.StartKey,
		EndKey:          opts.EndKey,
		Cursor:          opts.Cursor,
		MaxVersions:     opts.MaxVersions,
		MaxBytes:        opts.MaxBytes,
		MaxScannedBytes: opts.MaxScannedBytes,
	})
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	toPromote, promoted, err := promotedVersionsFromStaged(opts, exported.Versions)
	if err != nil {
		return migrationPromotionPlan{}, err
	}
	lookup := s.lookupMigrationHead
	if opts.AppliedIndex == 0 {
		lookup = s.lookupMigrationVersion
	}
	return s.versionRetirement.planPromotionWrites(opts, exported, toPromote, promoted, lookup)
}

func finishPromotionResult(
	opts PromoteVersionsOptions,
	state PromotionState,
	exported ExportVersionsResult,
	promoted PromoteVersionsResult,
) (PromoteVersionsResult, *PromotionState) {
	promoted.NextCursor = exported.NextCursor
	promoted.Done = exported.Done
	promoted.ScannedBytes = exported.ScannedBytes
	promoted.TotalPromotedRows = promoted.PromotedRows
	if opts.JobID == 0 {
		return promoted, nil
	}
	state.Cursor = bytes.Clone(exported.NextCursor)
	state.Done = exported.Done
	state.PromotedRows += promoted.PromotedRows
	if promoted.MaxPromotedTS > state.MaxPromotedTS {
		state.MaxPromotedTS = promoted.MaxPromotedTS
	}
	state.LastError = ""
	promoted.TotalPromotedRows = state.PromotedRows
	promoted.MaxPromotedTS = state.MaxPromotedTS
	return promoted, &state
}

// Caller must check job admission before reading promotion progress.
func (s *pebbleStore) pebblePromotionStateAndCursor(opts PromoteVersionsOptions) (PromotionState, []byte, error) {
	if opts.JobID == 0 {
		return PromotionState{}, opts.Cursor, nil
	}
	state, ok, err := s.readPebblePromotionState(opts.JobID)
	if err != nil {
		return PromotionState{}, nil, err
	}
	if !ok {
		return PromotionState{}, nil, nil
	}
	return state, state.Cursor, nil
}

func (s *pebbleStore) MigrationPromotionState(_ context.Context, jobID uint64) (PromotionState, bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return PromotionState{}, false, err
	}
	defer s.dbMu.RUnlock()
	return s.readPebblePromotionState(jobID)
}

func (s *pebbleStore) readPebblePromotionState(jobID uint64) (PromotionState, bool, error) {
	states, err := s.readPebblePromotionStates()
	if err != nil {
		return PromotionState{}, false, err
	}
	state, ok := states[jobID]
	return clonePromotionState(state), ok, nil
}

func (s *pebbleStore) readPebblePromotionStates() (map[uint64]PromotionState, error) {
	val, closer, err := s.db.Get(s.keys.meta(migrationPromoteMetaKeyBytes))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return make(map[uint64]PromotionState), nil
		}
		return nil, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	states, ok := decodeMigrationPromotionStates(val)
	if !ok {
		return nil, errors.New("corrupt migration promotion state metadata")
	}
	return states, nil
}

func (s *pebbleStore) stagePebblePromotionState(batch *pebble.Batch, jobID uint64, state PromotionState) error {
	states, err := s.readPebblePromotionStates()
	if err != nil {
		return err
	}
	states[jobID] = clonePromotionState(state)
	return errors.WithStack(batch.Set(s.keys.meta(migrationPromoteMetaKeyBytes), encodeMigrationPromotionStates(states), nil))
}

func (s *pebbleStore) commitPebblePromoteVersions(
	guard *OnlineMaintenanceGuard,
	versions []promotedVersion,
	targets []MVCCVersion,
	jobID uint64,
	state *PromotionState,
	appliedIndex uint64,
	maxPromotedTS uint64,
	writeOpts *pebble.WriteOptions,
	adoptionEpoch uint64,
) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.stageOnlineMaintenanceGuard(batch, guard, targets); err != nil {
		return err
	}
	// Promotion is replayed from the Raft FSM, so it must not fail closed on
	// this node's local writer-registration state.
	if err := s.applyImportVersionsBatch(batch, targets, false); err != nil {
		return err
	}
	for _, version := range versions {
		if err := batch.Delete(s.keys.point(version.staged.Key, version.staged.CommitTS), nil); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := s.stagePromotionMetadata(batch, jobID, appliedIndex, adoptionEpoch, state); err != nil {
		return err
	}
	writeOpts = s.promotionEpochWriteOpts(writeOpts, adoptionEpoch)
	if err := s.commitPebblePromotionBatch(batch, maxPromotedTS, writeOpts); err != nil {
		return err
	}
	if adoptionEpoch > s.versionRetirement.adoptionEpoch {
		s.versionRetirement.adoptionEpoch = adoptionEpoch
	}
	return nil
}

func (s *pebbleStore) stagePromotionMetadata(batch *pebble.Batch, jobID, index, epoch uint64, state *PromotionState) error {
	if state != nil {
		if err := s.stagePebblePromotionState(batch, jobID, *state); err != nil {
			return err
		}
	}
	if err := s.keys.stageAppliedIndex(batch, index); err != nil {
		return err
	}
	if epoch > s.versionRetirement.adoptionEpoch {
		return s.stageVersionAdoptionEpochBatch(batch, epoch)
	}
	return nil
}

func (s *pebbleStore) promotionEpochWriteOpts(opts *pebble.WriteOptions, epoch uint64) *pebble.WriteOptions {
	if epoch > s.versionRetirement.adoptionEpoch {
		return pebble.Sync
	}
	return opts
}

func promotionWrites(versions []promotedVersion, allowLegacyOverwrite bool, lookup migrationVersionLookup) ([]MVCCVersion, error) {
	targets := make([]MVCCVersion, 0, len(versions))
	for _, version := range versions {
		targets = append(targets, version.target)
	}
	if allowLegacyOverwrite {
		return targets, nil
	}
	return immutableMigrationWrites(targets, nil, lookup)
}

func (s *pebbleStore) commitPebblePromotionBatch(
	batch *pebble.Batch,
	maxPromotedTS uint64,
	writeOpts *pebble.WriteOptions,
) error {
	if maxPromotedTS > 0 {
		s.mtx.Lock()
		defer s.mtx.Unlock()
		newLastTS := s.lastCommitTS
		if maxPromotedTS > newLastTS {
			newLastTS = maxPromotedTS
		}
		if err := setPebbleUint64InBatch(batch, s.keys.meta(metaLastCommitTSBytes), newLastTS); err != nil {
			return err
		}
		if err := batch.Commit(writeOpts); err != nil {
			return errors.WithStack(err)
		}
		s.updateLastCommitTS(newLastTS)
		return nil
	}
	if err := batch.Commit(writeOpts); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func encodePromotionState(state PromotionState) []byte {
	buf := make([]byte, 0, 1+2*migrationUint64Bytes+binary.MaxVarintLen64*2+len(state.Cursor)+len(state.LastError))
	flags := migrationPromotionStateVersion2Flag
	if state.Done {
		flags |= migrationPromotionDoneFlag
	}
	buf = append(buf, flags)
	buf = binary.BigEndian.AppendUint64(buf, state.PromotedRows)
	buf = binary.BigEndian.AppendUint64(buf, state.MaxPromotedTS)
	buf = binary.AppendUvarint(buf, lenAsUint64(len(state.Cursor)))
	buf = append(buf, state.Cursor...)
	buf = binary.AppendUvarint(buf, lenAsUint64(len(state.LastError)))
	buf = append(buf, state.LastError...)
	return buf
}

func decodePromotionState(data []byte) (PromotionState, bool) {
	if len(data) < 1+migrationUint64Bytes {
		return PromotionState{}, false
	}
	flags := data[0]
	state := PromotionState{
		Done:         flags&migrationPromotionDoneFlag != 0,
		PromotedRows: binary.BigEndian.Uint64(data[1 : 1+migrationUint64Bytes]),
	}
	rest := data[1+migrationUint64Bytes:]
	if flags&migrationPromotionStateVersion2Flag != 0 {
		if len(rest) < migrationUint64Bytes {
			return PromotionState{}, false
		}
		state.MaxPromotedTS = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
		rest = rest[migrationUint64Bytes:]
	}
	cursorLen, n := binary.Uvarint(rest)
	if n <= 0 || cursorLen > lenAsUint64(len(rest[n:])) {
		return PromotionState{}, false
	}
	rest = rest[n:]
	cursorEnd := int(cursorLen) //nolint:gosec // bounded by len(rest) above.
	state.Cursor = bytes.Clone(rest[:cursorEnd])
	rest = rest[cursorEnd:]
	errLen, n := binary.Uvarint(rest)
	if n <= 0 || errLen != lenAsUint64(len(rest[n:])) {
		return PromotionState{}, false
	}
	state.LastError = string(rest[n:])
	return state, true
}

func clonePromotionState(state PromotionState) PromotionState {
	state.Cursor = bytes.Clone(state.Cursor)
	return state
}

var _ MigrationPromoter = (*mvccStore)(nil)
var _ MigrationPromoter = (*pebbleStore)(nil)
var _ MigrationPromotionStateReader = (*mvccStore)(nil)
var _ MigrationPromotionStateReader = (*pebbleStore)(nil)
