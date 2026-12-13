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
	if len(b) >= maxMarshaledCommandSize {
		return nil, errors.New("marshaled migration cleanup request too large")
	}
	return prependByte(raftEncodeMigrationCleanup, b), nil
}

func (f *kvFSM) applyMigrationCleanup(ctx context.Context, data []byte) any {
	req := &pb.CleanupMigrationRequest{}
	if err := proto.Unmarshal(data, req); err != nil {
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
	return f.applyMigrationCleanupRequest(ctx, req)
}

func (f *kvFSM) applyMigrationCleanupRequest(ctx context.Context, req *pb.CleanupMigrationRequest) any {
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
	guard, err := f.onlineMaintenanceGuard(ctx, req)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	opts := migrationCleanupOptionsFromProto(req, f.pendingApplyIdx)
	opts.OnlineGuard = guard
	result, err := store.ReplayCommittedMigrationCleanup(ctx, cleaner, opts)
	if err != nil {
		if isMigrationCleanupOrdinaryApplyError(err) {
			return errors.Wrap(err, "kv/fsm: apply migration cleanup")
		}
		return haltErr(errors.Wrap(errors.Mark(err, ErrMigrationCleanupApply), "kv/fsm: apply migration cleanup"))
	}
	return result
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

// isMigrationCleanupOrdinaryApplyError separates verdicts determined by the
// request and replicated state -- every replica reaches them for the same entry, so they are
// safe to return as an ordinary response -- from replica-local store failures
// (Pebble read, decrypt, batch, commit), which must halt rather than let this
// voter skip a committed cleanup.
func isMigrationCleanupOrdinaryApplyError(err error) bool {
	return errors.Is(err, store.ErrOnlineMigrationSealed) || errors.Is(err, store.ErrMigrationRetired) ||
		errors.Is(err, store.ErrMVCCHistoryHeld) || errors.Is(err, ErrInvalidRequest) ||
		errors.Is(err, store.ErrInvalidImportVersion) ||
		// A malformed or out-of-range cursor is decided from the request alone,
		// so every replica rejects it identically.
		errors.Is(err, store.ErrInvalidExportCursor) || errors.Is(err, store.ErrLogicalHistoryCommandRequired) ||
		errors.Is(err, store.ErrInvalidExportBudget) ||
		errors.Is(err, store.ErrValueTooLarge) ||
		errors.Is(err, store.ErrSnapshotKeyTooLarge)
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
	return store.CleanupVersionsOptions{
		JobID:           req.GetJobId(),
		AppliedIndex:    appliedIndex,
		StartKey:        bytes.Clone(req.GetRangeStart()),
		EndKey:          bytes.Clone(req.GetRangeEnd()),
		Cursor:          bytes.Clone(req.GetCursor()),
		MaxCommitTS:     req.GetMaxCommitTs(),
		MaxVersions:     maxVersions,
		MaxBytes:        maxBytes,
		MaxScannedBytes: maxScannedBytes,
		KeyFamily:       req.GetKeyFamily(),
		AcceptVersion:   cleanupVersionFilter(req, migrationCleanupBracket(req).ContainsPhysicalCleanupVersion),
	}
}

func migrationCleanupBracket(req *pb.CleanupMigrationRequest) distribution.MigrationBracket {
	return distribution.MigrationBracket{
		Family:                req.GetKeyFamily(),
		Start:                 bytes.Clone(req.GetRangeStart()),
		End:                   bytes.Clone(req.GetRangeEnd()),
		ExcludePrefixes:       cloneMigrationByteSlices(req.GetExcludePrefixes()),
		ExcludeKnownInternal:  req.GetExcludeKnownInternal(),
		RequiresRouteKeyCheck: req.GetRequiresRouteKeyCheck(),
		RequiresDecodedS3:     req.GetRequiresDecodedS3(),
	}
}

type migrationVersionMatcher func([]byte, []byte, []byte, []byte, func([]byte) []byte) bool

func cleanupVersionFilter(req *pb.CleanupMigrationRequest, matches migrationVersionMatcher) func(key, value []byte) bool {
	return func(key, value []byte) bool {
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
		return matches(key, value, req.GetRouteStart(), req.GetRouteEnd(), routeKey)
	}
}

func cloneMigrationByteSlices(in [][]byte) [][]byte {
	out := make([][]byte, len(in))
	for i := range in {
		out[i] = bytes.Clone(in[i])
	}
	return out
}
