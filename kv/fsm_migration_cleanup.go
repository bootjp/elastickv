package kv

import (
	"bytes"
	"context"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// ErrMigrationCleanupApply marks a replica-local cleanup failure. Import,
// promote and retire already halt on their equivalents; cleanup returning an
// ordinary error let the Raft engine advance the applied index past a committed
// entry that this voter never performed, so it would silently keep versions the
// rest of the cluster deleted.
var ErrMigrationCleanupApply = errors.New("migration cleanup: FSM apply failed; halting apply")

// MarshalMigrationCleanupCommand encodes a bounded cleanup operation for Raft.
func MarshalMigrationCleanupCommand(req *pb.CleanupMigrationRequest) ([]byte, error) {
	if req == nil {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	b, err := proto.Marshal(req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS {
		b = appendCurrentCleanupWireMarker(b)
	}
	if len(b) >= maxMarshaledCommandSize {
		return nil, errors.New("marshaled migration cleanup request too large")
	}
	return prependByte(raftEncodeMigrationCleanup, b), nil
}

func (f *kvFSM) applyMigrationCleanup(ctx context.Context, data []byte) any {
	req := &pb.CleanupMigrationRequest{}
	if err := proto.Unmarshal(data, req); err != nil {
		protected, markerErr := MigrationVersionIdentityEnabled(ctx, f.store)
		if protected || markerErr != nil {
			return haltErr(errors.Wrap(errors.Mark(errors.Join(err, markerErr), ErrMigrationCleanupApply), "kv/fsm: decode migration cleanup"))
		}
		return errors.WithStack(err)
	}
	if req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_NAMESPACE_ADMISSION {
		if !req.GetRequireConfigurationIndex() || req.GetExpectedConfigurationIndex() != f.AppliedConfigurationIndex() {
			return errors.WithStack(ErrMigrationNamespaceProtocol)
		}
		return f.applyNamespaceAdmission(ctx, req.GetNamespaceAdmission())
	}
	if req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_OWNERSHIP_PARTITION {
		return f.applyMigrationPartitionControl(ctx, req)
	}
	return f.applyMigrationCleanupRequest(ctx, req, data)
}

func (f *kvFSM) applyMigrationCleanupRequest(ctx context.Context, req *pb.CleanupMigrationRequest, data []byte) any {
	if migrationOwnershipControlMode(req.GetMode()) || req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA {
		return f.applyLegacyMigrationCleanupRequest(ctx, req)
	}
	protected, err := MigrationVersionIdentityEnabled(ctx, f.store)
	if err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: load migration version identity"))
	}
	if protected {
		return f.applyVersionIdentityCleanup(ctx, req, data)
	}
	return f.applyLegacyMigrationCleanupRequest(ctx, req)
}

func (f *kvFSM) applyLegacyMigrationCleanupRequest(ctx context.Context, req *pb.CleanupMigrationRequest) any {
	if err := f.verifyMigrationCleanupConfiguration(ctx, req); err != nil {
		if errors.Is(err, ErrMigrationConfigurationChanged) {
			return err
		}
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: inspect cleanup configuration"))
	}
	if migrationOwnershipControlMode(req.GetMode()) {
		return f.applyMigrationOwnershipControl(ctx, req)
	}
	cleaner, ok := f.store.(store.MigrationCleaner)
	if !ok {
		return haltErr(errors.Wrap(errors.Mark(store.ErrNotSupported, ErrMigrationCleanupApply), "kv/fsm: migration cleanup store"))
	}
	if req.GetMode() == pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA {
		return f.applyLegacyMigrationMetadataClear(ctx, cleaner, req.GetJobId())
	}
	return f.applyLegacyMigrationVersionCleanup(ctx, cleaner, req)
}

func (f *kvFSM) applyLegacyMigrationVersionCleanup(ctx context.Context, cleaner store.MigrationCleaner, req *pb.CleanupMigrationRequest) any {
	if err := checkCommittedCleanupSelector(req); err != nil {
		if errors.Is(err, store.ErrLegacyAliasMigration) {
			return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
		}
		return err
	}
	opts := migrationCleanupOptionsFromProto(req, f.pendingApplyIdx)
	if !privateMigrationRetirement(req) {
		_, record, err := f.prepareMigrationVersionRetirement(ctx, req)
		if err != nil {
			return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
		}
		opts.Retirement = record
	}
	guard, err := f.onlineMaintenanceGuard(ctx, req)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	opts.OnlineGuard = guard
	result, err := cleaner.CleanupVersions(ctx, opts)
	if err != nil {
		if isMigrationCleanupOrdinaryApplyError(err) {
			return errors.Wrap(err, "kv/fsm: apply migration cleanup")
		}
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: apply migration cleanup"))
	}
	return result
}

func (f *kvFSM) applyVersionIdentityCleanup(ctx context.Context, req *pb.CleanupMigrationRequest, data []byte) any {
	version, err := migrationVersionIdentityVersion(ctx, f.store)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return haltErr(errors.Mark(store.ErrRaftControlScopeRequired, ErrMigrationCleanupApply))
	}
	var response any
	err = applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		replayed, err := store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
		if err != nil || replayed {
			return errors.WithStack(err)
		}
		response, err = f.applyCommittedVersionCleanup(ctx, req, data, version)
		return err
	})
	if err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: apply version identity cleanup"))
	}
	return response
}

func (f *kvFSM) applyCommittedVersionCleanup(ctx context.Context, req *pb.CleanupMigrationRequest, data []byte, version byte) (any, error) {
	if version < migrationIdentityRetirementVersion {
		return errors.WithStack(store.ErrVersionRetirementUnavailable), nil
	}
	if err := f.verifyMigrationCleanupConfiguration(ctx, req); err != nil {
		if errors.Is(err, ErrMigrationConfigurationChanged) {
			return err, nil
		}
		return nil, err
	}
	ctx, req, err := f.committedVersionCleanupRequest(ctx, req, data, version)
	if err != nil {
		return nil, err
	}

	result, err := f.stageVersionIdentityCleanup(ctx, req)
	if err == nil {
		return result, nil
	}
	if isVersionIdentityCleanupVerdict(err) {
		return err, nil
	}
	return nil, err
}

func (f *kvFSM) committedVersionCleanupRequest(ctx context.Context, req *pb.CleanupMigrationRequest, data []byte, version byte) (context.Context, *pb.CleanupMigrationRequest, error) {
	if version != migrationIdentityRetirementVersion && !hasHistoricalCleanupSourceGroup(data) {
		return ctx, req, nil
	}
	old, err := decodeHistoricalCleanup(data)
	if err != nil {
		return ctx, nil, err
	}
	if version == migrationIdentityRetirementVersion && old.GetExpectedSourceGroupId() != 0 && old.GetExpectedSourceGroupId() != f.shardGroupID {
		return ctx, nil, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	return context.WithValue(ctx, versionTwoCleanupKey{}, versionTwoCleanupAuthority{request: old, groupID: f.shardGroupID}), old, nil
}

func isVersionIdentityCleanupVerdict(err error) bool {
	if errors.Is(err, store.ErrLegacyAliasMigration) || errors.Is(err, store.ErrMigrationCleanupCutover) {
		return false
	}
	return errors.Is(err, ErrMigrationConfigurationChanged) || errors.Is(err, store.ErrMigrationOwnership) ||
		errors.Is(err, store.ErrMigrationRetired) || errors.Is(err, store.ErrInvalidExportCursor) ||
		errors.Is(err, store.ErrVersionRetirementUnavailable) || errors.Is(err, store.ErrVersionRetirementConflict) ||
		errors.Is(err, store.ErrValueTooLarge)
}

// A committed alias frame may have come from an older leader. Recording an
// ordinary rejection at its index would let mixed voters serve different reads.
func checkCommittedCleanupSelector(req *pb.CleanupMigrationRequest) error {
	// Older leaders accepted additional families on ordinary user keys.
	// On a direct, route-bound interval their matcher cannot reach an alias,
	// private staging, or another internal family.
	if !cleanupTouchesPrefix(req.GetRangeStart(), req.GetRangeEnd(), distribution.MigrationStagedDataScanPrefix()) &&
		!store.MigrationRangeTouchesLegacyAlias(req.GetRangeStart(), req.GetRangeEnd()) && validateDirectCleanupRange(req) == nil {
		return nil
	}
	err := ValidateMigrationCleanupSelector(req)
	if err != nil && store.MigrationRangeTouchesLegacyAlias(req.GetRangeStart(), req.GetRangeEnd()) {
		return errors.Join(store.ErrLegacyAliasMigration, err)
	}
	return err
}

func (f *kvFSM) stageVersionIdentityCleanup(ctx context.Context, req *pb.CleanupMigrationRequest) (store.CleanupVersionsResult, error) {
	replay, _ := ctx.Value(versionTwoCleanupKey{}).(versionTwoCleanupAuthority)
	if replay.request != req {
		if err := checkCommittedCleanupSelector(req); err != nil {
			return store.CleanupVersionsResult{}, err
		}
	}
	if err := verifyMigrationVersionCleanupCoverage(ctx, f.store, req); err != nil {
		return store.CleanupVersionsResult{}, err
	}
	retirement, record, err := f.prepareMigrationVersionRetirement(ctx, req)
	if err != nil {
		return store.CleanupVersionsResult{}, err
	}
	if record != nil {
		if err := retirement.ValidateVersionRetirement(ctx, *record); err != nil {
			return store.CleanupVersionsResult{}, errors.WithStack(err)
		}
	}
	return f.stageVersionCleanupAndRetirement(ctx, req, retirement, record)
}

func (f *kvFSM) stageVersionCleanupAndRetirement(ctx context.Context, req *pb.CleanupMigrationRequest, retirement store.VersionRetirementStore, record *store.VersionRetirement) (store.CleanupVersionsResult, error) {
	opts := migrationCleanupOptionsFromProto(req, f.pendingApplyIdx)
	opts.Retirement = record
	result, err := store.StageRaftEntryMigrationCleanup(ctx, opts)
	if err != nil {
		return result, errors.WithStack(err)
	}
	if record != nil {
		// Neither staged physical deletes nor this logical decision is visible
		// until the same synced batch publishes both with the applied index.
		if err := retirement.StageVersionRetirement(ctx, *record); err != nil {
			return store.CleanupVersionsResult{}, errors.WithStack(err)
		}
		result.RetirementID = record.ID
	}
	return result, nil
}

func (f *kvFSM) applyLegacyMigrationMetadataClear(ctx context.Context, cleaner store.MigrationCleaner, jobID uint64) any {
	if err := f.verifyLegacyMigrationMetadataClear(ctx, jobID); err != nil {
		if errors.Is(err, store.ErrMigrationOwnership) || errors.Is(err, store.ErrNotSupported) {
			return err
		}
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: inspect legacy metadata clear"))
	}
	if err := f.checkMigrationHistoryBeforeRetirement(ctx, jobID); err != nil {
		if errors.Is(err, store.ErrMVCCHistoryHeld) {
			return err
		}
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	if err := cleaner.ClearMigrationState(ctx, jobID, f.pendingApplyIdx); err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: clear migration state"))
	}
	return nil
}

// isMigrationCleanupOrdinaryApplyError separates deterministic verdicts on the
// request itself -- every replica reaches them for the same entry, so they are
// safe to return as an ordinary response -- from replica-local store failures
// (Pebble read, decrypt, batch, commit), which must halt rather than let this
// voter skip a committed cleanup.
func isMigrationCleanupOrdinaryApplyError(err error) bool {
	return errors.Is(err, store.ErrOnlineMigrationSealed) || errors.Is(err, store.ErrMigrationRetired) ||
		errors.Is(err, ErrInvalidRequest) ||
		errors.Is(err, store.ErrInvalidImportVersion) ||
		// A malformed or out-of-range cursor is decided from the request alone,
		// so every replica rejects it identically.
		errors.Is(err, store.ErrInvalidExportCursor) || errors.Is(err, store.ErrLogicalHistoryCommandRequired) ||
		errors.Is(err, store.ErrInvalidExportBudget) ||
		errors.Is(err, store.ErrValueTooLarge) ||
		errors.Is(err, store.ErrSnapshotKeyTooLarge)
}

// ValidateMigrationCleanupSelector checks the wire selector against the
// canonical bracket before proposal. V3 cannot authorize a new legacy job.
func ValidateMigrationCleanupSelector(req *pb.CleanupMigrationRequest) error {
	if req.GetKeyFamily() == distribution.MigrationFamilyLegacyListMetaDelta {
		return errors.WithStack(store.ErrLegacyAliasMigration)
	}
	return validateCleanupBracket(req)
}

func withinCleanupBounds(start, end, lower, upper []byte) bool {
	return bytes.Compare(start, lower) >= 0 && (len(upper) == 0 || (len(end) != 0 && bytes.Compare(end, upper) <= 0))
}

func cleanupTouchesPrefix(start, end, prefix []byte) bool {
	return bytes.Compare(start, store.PrefixScanEnd(prefix)) < 0 && (len(end) == 0 || bytes.Compare(prefix, end) < 0)
}

func validateCleanupBracket(req *pb.CleanupMigrationRequest) error {
	start, end := req.GetRangeStart(), req.GetRangeEnd()
	if len(end) != 0 && bytes.Compare(start, end) >= 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if cleanupTouchesPrefix(start, end, distribution.MigrationStagedDataScanPrefix()) {
		prefix := distribution.MigrationStagedDataKeyPrefix(req.GetJobId())
		if req.GetKeyFamily() == distribution.MigrationFamilyUser && withinCleanupBounds(start, end, prefix, store.PrefixScanEnd(prefix)) {
			return nil
		}
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if req.GetKeyFamily() == 0 || (req.GetKeyFamily() == distribution.MigrationFamilyUser && !req.GetExcludeKnownInternal()) {
		return validateDirectCleanupRange(req)
	}
	return validatePlannedCleanupBracket(req)
}

func validatePlannedCleanupBracket(req *pb.CleanupMigrationRequest) error {
	brackets, err := distribution.PlanCleanupBrackets(req.GetRouteStart(), req.GetRouteEnd())
	if err != nil {
		return errors.Wrap(store.ErrMigrationOwnership, "invalid cleanup route")
	}
	for _, b := range brackets {
		if cleanupMatchesBracket(req, b) {
			return nil
		}
	}
	return errors.WithStack(store.ErrMigrationOwnership)
}

// Older direct-key frames omit the family or route flags. Check their
// entire interval before allowing the ordinary ownership coverage check.
func validateDirectCleanupRange(req *pb.CleanupMigrationRequest) error {
	start, end := req.GetRangeStart(), req.GetRangeEnd()
	for _, prefix := range distribution.MigrationKnownInternalPrefixes() {
		if cleanupTouchesPrefix(start, end, prefix) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
	}
	if req.GetRequiresDecodedS3() || (!req.GetRequiresRouteKeyCheck() && !withinCleanupBounds(start, end, req.GetRouteStart(), req.GetRouteEnd())) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func cleanupMatchesBracket(req *pb.CleanupMigrationRequest, b distribution.MigrationBracket) bool {
	return req.GetKeyFamily() == b.Family && withinCleanupBounds(req.GetRangeStart(), req.GetRangeEnd(), b.Start, b.End) &&
		req.GetRequiresRouteKeyCheck() == b.RequiresRouteKeyCheck && req.GetRequiresDecodedS3() == b.RequiresDecodedS3 &&
		req.GetExcludeKnownInternal() == b.ExcludeKnownInternal && slices.EqualFunc(req.GetExcludePrefixes(), b.ExcludePrefixes, bytes.Equal)
}

func migrationCleanupOptionsFromProto(req *pb.CleanupMigrationRequest, appliedIndex uint64) store.CleanupVersionsOptions {
	maxVersions := int(req.GetMaxVersions())
	if maxVersions <= 0 {
		maxVersions = defaultMigrationPromoteMaxVersions
	}
	maxBytes := req.GetMaxBytes()
	if maxBytes == 0 {
		maxBytes = defaultMigrationPromoteMaxBytes
	}
	maxScannedBytes := req.GetMaxScannedBytes()
	if maxScannedBytes == 0 {
		maxScannedBytes = defaultMigrationPromoteMaxScannedBytes
	}
	bracket := distribution.MigrationBracket{
		Family:                req.GetKeyFamily(),
		Start:                 bytes.Clone(req.GetRangeStart()),
		End:                   bytes.Clone(req.GetRangeEnd()),
		ExcludePrefixes:       cloneMigrationByteSlices(req.GetExcludePrefixes()),
		ExcludeKnownInternal:  req.GetExcludeKnownInternal(),
		RequiresRouteKeyCheck: req.GetRequiresRouteKeyCheck(),
		RequiresDecodedS3:     req.GetRequiresDecodedS3(),
	}
	return store.CleanupVersionsOptions{
		ExcludeLegacyAliases: req.GetKeyFamily() == distribution.MigrationFamilyListMeta || req.GetExcludeKnownInternal(),
		JobID:                req.GetJobId(),
		AppliedIndex:         appliedIndex,
		StartKey:             bytes.Clone(req.GetRangeStart()),
		EndKey:               bytes.Clone(req.GetRangeEnd()),
		Cursor:               bytes.Clone(req.GetCursor()),
		MaxCommitTS:          req.GetMaxCommitTs(),
		MaxVersions:          maxVersions,
		MaxBytes:             maxBytes,
		MaxScannedBytes:      maxScannedBytes,
		KeyFamily:            req.GetKeyFamily(),
		AcceptVersion: func(key, value []byte) bool {
			if IsPartitionedSQSKey(key) {
				// routeKey collapses every partitioned SQS row to the single
				// global SQS route key, so a migrated interval covering that
				// key would look like it owns every partition -- including the
				// ones the resolver still routes to this group, whose rows the
				// export never claimed. Deleting those loses messages that are
				// still being served from here. Apply cannot ask the resolver
				// which partitions moved: it is process-local config
				// (--sqsFifoPartitionMap), not replicated, so a per-node answer
				// would make apply diverge across replicas. Catalog route
				// cleanup therefore deletes only catalog-routed data and leaves
				// the resolver-owned keyspace alone; retiring a partition's
				// rows belongs to the resolver's own migration path.
				return false
			}
			return bracket.ContainsRoutedVersion(key, value, req.GetRouteStart(), req.GetRouteEnd(), routeKey)
		},
	}
}

func cloneMigrationByteSlices(in [][]byte) [][]byte {
	out := make([][]byte, len(in))
	for i := range in {
		out[i] = bytes.Clone(in[i])
	}
	return out
}
