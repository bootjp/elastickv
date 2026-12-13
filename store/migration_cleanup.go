package store

import (
	"bytes"
	"context"
	"math"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// MigrationRangeTouchesLegacyAlias tests physical bounds before inspecting a page.
func MigrationRangeTouchesLegacyAlias(start, end []byte) bool {
	prefix := []byte(LegacyListMetaDeltaPrefix)
	return bytes.Compare(start, PrefixScanEnd(prefix)) < 0 && (len(end) == 0 || bytes.Compare(prefix, end) < 0)
}

func (state versionRetirementState) bindCleanup(opts *CleanupVersionsOptions) error {
	record := opts.Retirement
	protected := MigrationRangeTouchesLegacyAlias(opts.StartKey, opts.EndKey)
	if record == nil {
		if protected {
			return errors.WithStack(ErrVersionRetirementUnavailable)
		}
		return nil
	}
	if !cleanupMatchesRecord(opts, record) {
		return errors.WithStack(ErrVersionRetirementConflict)
	}
	selector, err := compileVersionRetirement(state.compiler, record.Selector)
	if err != nil {
		return err
	}
	if selector.Match == nil || (protected && !opts.ExcludeLegacyAliases && !selector.NoReclaim) {
		return errors.WithStack(ErrVersionRetirementUnavailable)
	}
	bound := *record
	bound.NoReclaim = selector.NoReclaim || record.NoReclaim
	opts.Retirement = &bound
	opts.AcceptVersion = intersectCleanupFilters(selector.Match, opts.AcceptVersion)
	return nil
}

func intersectCleanupFilters(canonical, narrow func([]byte, []byte) bool) func([]byte, []byte) bool {
	if narrow == nil {
		return canonical
	}
	return func(k, v []byte) bool { return canonical(k, v) && narrow(k, v) }
}

func cleanupMatchesRecord(opts *CleanupVersionsOptions, record *VersionRetirement) bool {
	return validVersionRetirement(*record) && opts.JobID == record.JobID && opts.MaxCommitTS == record.CommitCeiling &&
		bytes.Equal(opts.StartKey, record.StartKey) && bytes.Equal(opts.EndKey, record.EndKey)
}

func cleanupExportOptions(opts CleanupVersionsOptions) ExportVersionsOptions {
	return ExportVersionsOptions{
		ExcludeLegacyAliases: opts.ExcludeLegacyAliases,
		StartKey:             opts.StartKey,
		EndKey:               opts.EndKey,
		Cursor:               opts.Cursor,
		MaxCommitTSInclusive: opts.MaxCommitTS,
		MaxVersions:          opts.MaxVersions,
		MaxBytes:             opts.MaxBytes,
		MaxScannedBytes:      opts.MaxScannedBytes,
		KeyFamily:            opts.KeyFamily,
		AcceptVersion:        opts.AcceptVersion,
		includeRetired:       true,
	}
}

func (state versionRetirementState) cleanupExportOptions(opts *CleanupVersionsOptions) (ExportVersionsOptions, error) {
	if err := state.bindCleanup(opts); err != nil {
		return ExportVersionsOptions{}, err
	}
	export := cleanupExportOptions(*opts)
	epoch := uint64(0)
	if opts.Retirement != nil {
		updated, record, err := prepareVersionRetirementEpoch(state, *opts.Retirement)
		if err != nil {
			return ExportVersionsOptions{}, err
		}
		if _, err := updated.append(record); err != nil {
			return ExportVersionsOptions{}, err
		}
		epoch = record.Epoch
	}
	if state.adoptionEpoch != 0 {
		export.reclamation = &versionRetirementReclamation{epoch: epoch, current: state.adoptionEpoch}
	}
	return export, nil
}

func cleanupResult(exported ExportVersionsResult) CleanupVersionsResult {
	var deletedBytes uint64
	for _, version := range exported.Versions {
		deletedBytes += versionExportSize(version.Key, len(version.Value))
	}
	return CleanupVersionsResult{
		NextCursor:   bytes.Clone(exported.NextCursor),
		Done:         exported.Done,
		DeletedRows:  uint64(len(exported.Versions)), //nolint:gosec // bounded by MaxVersions.
		DeletedBytes: deletedBytes,
		ScannedBytes: exported.ScannedBytes,
	}
}

// With value-dependent routing, removing a retired head could expose a
// differently routed predecessor. Keep the page's rows as visibility anchors,
// but still report its scan progress and validate its cursor as usual.
func cleanupDeletionPage(opts CleanupVersionsOptions, page ExportVersionsResult) ExportVersionsResult {
	if opts.Retirement != nil && opts.Retirement.NoReclaim {
		page.Versions = nil
	}
	return page
}

func (s *mvccStore) CleanupVersions(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return CleanupVersionsResult{}, err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	return s.cleanupMemoryVersionsLocked(ctx, opts)
}

// ReplayCommittedMigrationCleanup applies the physical page encoded by a
// predecessor leader. New proposals are fenced at RPC and native admission.
// Logical retirement requires a distinct replicated opcode.
func ReplayCommittedMigrationCleanup(ctx context.Context, cleaner MigrationCleaner, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if replay, ok := cleaner.(interface {
		replayPhysicalCleanup(context.Context, CleanupVersionsOptions) (CleanupVersionsResult, error)
	}); ok {
		return replay.replayPhysicalCleanup(ctx, opts)
	}
	page, err := cleaner.CleanupVersions(ctx, opts)
	return page, errors.WithStack(err)
}

func (s *mvccStore) replayPhysicalCleanup(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return CleanupVersionsResult{}, err
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, retired := s.migrationRetired[opts.JobID]; retired {
		return CleanupVersionsResult{}, errors.WithStack(ErrMigrationRetired)
	}
	return s.deleteMemoryCleanupPage(ctx, opts, cleanupExportOptions(opts))
}

func (s *pebbleStore) replayPhysicalCleanup(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return CleanupVersionsResult{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.checkPhysicalMigrationCleanupLocked(); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return CleanupVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return CleanupVersionsResult{Done: true}, nil
	}
	page, err := s.exportVersionsLocked(ctx, cleanupExportOptions(opts))
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	return s.commitLegacyCleanup(opts, page)
}

// ErrMigrationCleanupCutover fences new cleanup until replicated job authority is available.
var ErrMigrationCleanupCutover = raftbootstrap.ErrMigrationCleanupCutover

const stagingNamespace = "!dist|migstage|"

func intersectsStagingNamespace(start, end []byte) bool {
	namespace := []byte(stagingNamespace)
	return bytes.Compare(start, PrefixScanEnd(namespace)) < 0 && (len(end) == 0 || bytes.Compare(namespace, end) < 0)
}

// V3 has no target-local catalog abandonment evidence. A NONOWNER clear
// retires a job but cannot authorize deleting private staging. Retired jobs
// retain the pre-v4 replay verdict before any cursor or page is inspected.
func (state versionRetirementState) authorizeCleanup(opts CleanupVersionsOptions, view MigrationServingState, configuration uint64) error {
	if intersectsStagingNamespace(opts.StartKey, opts.EndKey) {
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	if len(view.Ownership) != 0 || len(view.Partitions.Partitions) != 0 {
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	if opts.Retirement == nil {
		if MigrationRangeTouchesLegacyAlias(opts.StartKey, opts.EndKey) {
			return errors.WithStack(ErrVersionRetirementUnavailable)
		}
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	selector, err := compileVersionRetirement(state.compiler, opts.Retirement.Selector)
	if err != nil {
		return err
	}
	if selector.AuthorizeCutover == nil {
		return errors.WithStack(ErrMigrationCleanupCutover)
	}
	return selector.AuthorizeCutover(view, configuration, *opts.Retirement)
}

func (s *pebbleStore) checkCleanupJobLocked(ctx context.Context, opts CleanupVersionsOptions) error {
	if err := s.checkMigrationNotRetiredLocked(opts.JobID); err != nil {
		return err
	}
	view, err := s.MigrationServingAdmissionState(ctx)
	if err != nil {
		return err
	}
	configuration, err := s.partitionConfigurationLocked(ctx)
	if err != nil {
		return err
	}
	return s.versionRetirementFor(ctx).authorizeCleanup(opts, view, configuration)
}

func (s *mvccStore) checkCleanupJobLocked(opts CleanupVersionsOptions) error {
	if _, retired := s.migrationRetired[opts.JobID]; retired {
		return errors.WithStack(ErrMigrationRetired)
	}
	view := s.migrationAdmission.state
	view.Readiness = mergedEntryReadiness(s.migrationReadinessCache, s.readinessOverlay)
	configuration, err := s.partitionConfigurationLocked()
	if err != nil {
		return err
	}
	return s.versionRetirement.authorizeCleanup(opts, view, configuration)
}

func (s *mvccStore) cleanupMemoryVersionsLocked(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if err := s.checkCleanupJobLocked(opts); err != nil {
		return CleanupVersionsResult{}, err
	}
	exportOpts, err := s.versionRetirement.cleanupExportOptions(&opts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	return s.deleteMemoryCleanupPage(ctx, opts, exportOpts)
}

func (s *mvccStore) deleteMemoryCleanupPage(ctx context.Context, opts CleanupVersionsOptions, exportOpts ExportVersionsOptions) (CleanupVersionsResult, error) {
	if opts.MaxVersions <= 0 {
		return CleanupVersionsResult{Done: true}, nil
	}
	if s.historyHeldLocked() {
		return CleanupVersionsResult{}, errors.WithStack(ErrMVCCHistoryHeld)
	}
	exportOpts = normalizeExportVersionsOptions(exportOpts)
	pos, err := decodeExportCursorForOptions(exportOpts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	exported, err := s.exportVersionsLocked(ctx, exportOpts, pos)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	exported = cleanupDeletionPage(opts, exported)
	for _, version := range exported.Versions {
		s.removeVersionLocked(version.Key, version.CommitTS)
	}
	return cleanupResult(exported), nil
}

// StageRaftEntryMigrationCleanup removes a bounded page in the caller's data
// scope. The caller stages progress and authorizes the complete range first.
func StageRaftEntryMigrationCleanup(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc != nil {
		return sc.stageMigrationCleanup(ctx, opts)
	}
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc != nil {
		if err := sc.allowData(); err != nil {
			return CleanupVersionsResult{}, err
		}
		if err := sc.owner.memoryEntryIndex(ctx, opts.AppliedIndex); err != nil {
			return CleanupVersionsResult{}, err
		}
		return sc.staged.cleanupMemoryVersionsLocked(ctx, opts)
	}
	return CleanupVersionsResult{}, errors.WithStack(ErrRaftControlScopeRequired)
}

func (sc *raftEntryScope) stageMigrationCleanup(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	if err := sc.checkDataIndex(opts.AppliedIndex); err != nil {
		return CleanupVersionsResult{}, err
	}
	s := sc.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != sc.db {
		return CleanupVersionsResult{}, sc.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	if err := s.checkCleanupJobLocked(ctx, opts); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := s.checkPhysicalMigrationCleanupLocked(); err != nil {
		return CleanupVersionsResult{}, err
	}
	exportOpts, err := s.versionRetirementFor(ctx).cleanupExportOptions(&opts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return CleanupVersionsResult{Done: true}, nil
	}
	// Physical cleanup scans whatever remains. MaxCommitTS is a selection
	// bound, not a historical read that requires complete retained history.
	exportOpts.ReadTS = math.MaxUint64
	exported, err := s.exportVersionsFromLocked(ctx, sc.batch, exportOpts, true)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	exported = cleanupDeletionPage(opts, exported)
	if err := s.keys.stageCleanupVersionDeletes(sc.batch, exported.Versions); err != nil {
		return CleanupVersionsResult{}, sc.fail(err)
	}
	sc.touched = true
	return cleanupResult(exported), nil
}

func (s *mvccStore) ClearMigrationState(ctx context.Context, jobID, _ uint64) error {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return err
	}
	if jobID == 0 {
		return errors.New("migration cleanup job id is required")
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	s.clearMigrationStateLocked(jobID)
	return nil
}

func (s *mvccStore) clearMigrationStateLocked(jobID uint64) {
	for id := range s.migrationAcks {
		if id.jobID == jobID {
			delete(s.migrationAcks, id)
		}
	}
	delete(s.migrationHLCFloors, jobID)
	delete(s.migrationPromotions, jobID)
	delete(s.migrationReadiness, jobID)
	s.migrationReadinessCache = upsertReadinessCacheWithoutJob(s.migrationReadinessCache, jobID)
	if s.migrationRetired == nil {
		s.migrationRetired = make(map[uint64]struct{})
	}
	s.migrationRetired[jobID] = struct{}{}
}

func upsertReadinessCacheWithoutJob(states []TargetStagedReadinessState, jobID uint64) []TargetStagedReadinessState {
	out := states[:0]
	for _, state := range states {
		if state.JobID != jobID {
			out = append(out, state)
		}
	}
	return out
}

func (s *pebbleStore) CleanupVersions(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return CleanupVersionsResult{}, err
	}
	defer s.dbMu.RUnlock()
	if err := s.checkCleanupJobLocked(ctx, opts); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := s.checkPhysicalMigrationCleanupLocked(); err != nil {
		return CleanupVersionsResult{}, err
	}
	exportOpts, err := s.versionRetirement.cleanupExportOptions(&opts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return CleanupVersionsResult{Done: true}, nil
	}
	exported, err := s.exportVersionsLocked(ctx, exportOpts)
	if err != nil {
		return CleanupVersionsResult{}, err
	}
	return s.commitLegacyCleanup(opts, exported)
}

func (s *pebbleStore) commitLegacyCleanup(opts CleanupVersionsOptions, exported ExportVersionsResult) (CleanupVersionsResult, error) {
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := s.stageOnlineMaintenanceGuard(batch, opts.OnlineGuard, exported.Versions); err != nil {
		return CleanupVersionsResult{}, err
	}
	exported = cleanupDeletionPage(opts, exported)
	if err := s.keys.stageCleanupVersionDeletes(batch, exported.Versions); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := s.keys.stageAppliedIndex(batch, opts.AppliedIndex); err != nil {
		return CleanupVersionsResult{}, err
	}
	if err := batch.Commit(s.cleanupWriteOpts(opts.AppliedIndex)); err != nil {
		return CleanupVersionsResult{}, errors.WithStack(err)
	}
	return cleanupResult(exported), nil
}

func (f pebbleKeyFormat) stageCleanupVersionDeletes(batch *pebble.Batch, versions []MVCCVersion) error {
	for _, version := range versions {
		if err := batch.Delete(f.point(version.Key, version.CommitTS), nil); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func (s *pebbleStore) ClearMigrationState(_ context.Context, jobID, appliedIndex uint64) error {
	if jobID == 0 {
		return errors.New("migration cleanup job id is required")
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()

	metadata, err := s.migrationMetadataWithoutJob(jobID)
	if err != nil {
		return err
	}

	batch := s.db.NewBatch()
	defer batch.Close()
	onlineCleanup, err := s.stageOnlineMigrationCleanup(batch, jobID, appliedIndex)
	if err != nil {
		return err
	}
	if err := s.keys.stageMigrationMetadataCleanup(batch, jobID, appliedIndex, metadata); err != nil {
		return err
	}
	writeOpts := s.cleanupWriteOpts(appliedIndex)
	if onlineCleanup {
		writeOpts = pebble.Sync
	}
	if err := batch.Commit(writeOpts); err != nil {
		return errors.WithStack(err)
	}
	s.mtx.Lock()
	s.migrationReadinessCache = upsertReadinessCacheWithoutJob(s.migrationReadinessCache, jobID)
	s.mtx.Unlock()
	return nil
}

type migrationMetadataState struct {
	acks       map[migrationAckID]migrationImportAck
	floors     map[uint64]uint64
	promotions map[uint64]PromotionState
	retired    map[uint64]struct{}
}

func (s *pebbleStore) migrationMetadataWithoutJob(jobID uint64) (migrationMetadataState, error) {
	acks, err := s.readMigrationImportAcks()
	if err != nil {
		return migrationMetadataState{}, err
	}
	for id := range acks {
		if id.jobID == jobID {
			delete(acks, id)
		}
	}
	floors, err := s.readMigrationHLCFloors()
	if err != nil {
		return migrationMetadataState{}, err
	}
	delete(floors, jobID)
	promotions, err := s.readPebblePromotionStates()
	if err != nil {
		return migrationMetadataState{}, err
	}
	delete(promotions, jobID)
	retired, err := s.readMigrationRetiredJobs()
	if err != nil {
		return migrationMetadataState{}, err
	}
	retired[jobID] = struct{}{}
	return migrationMetadataState{acks: acks, floors: floors, promotions: promotions, retired: retired}, nil
}

func (f pebbleKeyFormat) stageMigrationMetadataCleanup(batch *pebble.Batch, jobID, appliedIndex uint64, metadata migrationMetadataState) error {
	if err := batch.Set(f.meta(migrationAckMetaKeyBytes), encodeMigrationImportAcks(metadata.acks), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(f.meta(migrationHLCFloorMetaKeyBytes), encodeMigrationHLCFloors(metadata.floors), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(f.meta(migrationPromoteMetaKeyBytes), encodeMigrationPromotionStates(metadata.promotions), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Delete(f.meta(migrationReadyKey(jobID)), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(f.meta(migrationRetiredMetaKeyBytes), encodeMigrationRetiredJobs(metadata.retired), nil); err != nil {
		return errors.WithStack(err)
	}
	if appliedIndex == 0 {
		return nil
	}
	return setPebbleUint64InBatch(batch, f.meta(metaAppliedIndexBytes), appliedIndex)
}

func (s *pebbleStore) cleanupWriteOpts(appliedIndex uint64) *pebble.WriteOptions {
	if appliedIndex > 0 {
		return s.raftApplyWriteOpts()
	}
	return s.directApplyWriteOpts()
}

var _ MigrationCleaner = (*mvccStore)(nil)
var _ MigrationCleaner = (*pebbleStore)(nil)
