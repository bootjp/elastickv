package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (i *Internal) migrationPromoteHistoryCommand(ctx context.Context, req *pb.PromoteStagedVersionsRequest) ([]byte, store.MVCCHistoryHold, error) {
	target, err := store.ReadOnlineMigrationTarget(ctx, i.store, req.GetJobId())
	if err != nil || !target.Ready || !target.Source.Sealed || target.Closed {
		return nil, store.MVCCHistoryHold{}, errors.Join(store.ErrStaleMVCCPromotionPlan, err)
	}
	source := target.Source.Identity
	source.SourceGroupID = i.migrationExportGroupID
	prefix := distribution.MigrationStagedDataKeyPrefix(req.GetJobId())
	want := store.MVCCHistoryHold{Source: source, Start: prefix, End: store.PrefixScanEnd(prefix)}
	hold, err := i.acquireMigrationHistoryHold(ctx, want, 0)
	if err != nil {
		return nil, hold, err
	}
	plan, err := kv.PlanMigrationPromotion(ctx, i.store, req, hold)
	if err != nil {
		return nil, hold, errors.WithStack(err)
	}
	cmd, err := kv.MarshalMVCCPromotionPlan(plan)
	return cmd, hold, errors.WithStack(err)
}

// A durable completion can outlive the online target and the hold, including
// promotions completed before activation. A retry only releases the exact
// preparation for that completed promotion if one is still present.
func (i *Internal) completedMigrationHistoryPromotion(ctx context.Context, jobID uint64) (*store.PromoteVersionsResult, error) {
	reader, ok := i.store.(store.MigrationPromotionStateReader)
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	state, exists, err := reader.MigrationPromotionState(ctx, jobID)
	if err != nil || !exists || !state.Done {
		return nil, errors.WithStack(err)
	}
	if err := i.releaseFinishedPromotionHold(ctx, jobID); err != nil {
		return nil, err
	}
	return &store.PromoteVersionsResult{Done: true, TotalPromotedRows: state.PromotedRows, MaxPromotedTS: state.MaxPromotedTS}, nil
}

func (i *Internal) releaseFinishedPromotionHold(ctx context.Context, jobID uint64) error {
	reader, ok := i.store.(store.MVCCHistoryRetainer)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	hold, _, present, err := reader.ReadMVCCHistoryHold(ctx)
	prefix := distribution.MigrationStagedDataKeyPrefix(jobID)
	if err != nil || !present || hold.Source.JobID != jobID ||
		!bytes.Equal(hold.Start, prefix) || !bytes.Equal(hold.End, store.PrefixScanEnd(prefix)) {
		return errors.WithStack(err)
	}
	target, err := store.ReadOnlineMigrationTarget(ctx, i.store, jobID)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	source := target.Source.Identity
	source.SourceGroupID = i.migrationExportGroupID
	if hold.Source != source {
		return nil
	}
	return i.releaseCompletedMigrationHistoryHold(ctx, hold)
}

func (i *Internal) migrationCleanupHistoryCommand(ctx context.Context, req *pb.CleanupMigrationRequest) ([]byte, store.MVCCHistoryHold, error) {
	if req.GetMode() != pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS {
		cmd, err := kv.MarshalMigrationCleanupCommand(req)
		return cmd, store.MVCCHistoryHold{}, errors.WithStack(err)
	}
	activation, active, err := i.readMVCCHistoryMode(ctx)
	if err != nil {
		return nil, store.MVCCHistoryHold{}, err
	}
	if !active || !kv.CleanupRequiresHistoryPlan(ctx, i.store, i.migrationExportGroupID, req) {
		cmd, err := kv.MarshalMigrationCleanupCommand(req)
		return cmd, store.MVCCHistoryHold{}, errors.WithStack(err)
	}
	if err := i.verifyInternalLeaderApplied(ctx); err != nil {
		return nil, store.MVCCHistoryHold{}, err
	}
	return i.planMigrationHistoryCleanup(ctx, req, activation)
}

func (i *Internal) planMigrationHistoryCleanup(ctx context.Context, req *pb.CleanupMigrationRequest, activation store.MVCCActivation) ([]byte, store.MVCCHistoryHold, error) {
	start, end := req.GetRangeStart(), req.GetRangeEnd()
	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, store.MVCCHistoryHold{}, errors.WithStack(kv.ErrInvalidRequest)
	}
	if err := store.ValidateMVCCHistoryCursorForRange(req.GetCursor(), start, end); err != nil {
		if err := store.ValidateExportCursorForRange(req.GetCursor(), start, end); err != nil {
			return nil, store.MVCCHistoryHold{}, errors.WithStack(err)
		}
		// A pre-activation cleanup cursor follows the old physical order.
		// Restart the bracket so a different logical order cannot skip rows.
		req = proto.CloneOf(req)
		req.Cursor = nil
	}
	scope, err := kv.MigrationCleanupHistoryScope(req)
	if err != nil {
		return nil, store.MVCCHistoryHold{}, errors.WithStack(err)
	}
	source, err := i.migrationCleanupHistoryIdentity(ctx, req, activation, scope)
	if err != nil {
		return nil, store.MVCCHistoryHold{}, err
	}
	expected := uint64(0)
	if req.GetRequireConfigurationIndex() {
		expected = req.GetExpectedConfigurationIndex()
		if expected == 0 {
			return nil, store.MVCCHistoryHold{}, errors.WithStack(kv.ErrMigrationConfigurationChanged)
		}
	}
	hold, err := i.acquireMigrationHistoryHold(ctx, store.MVCCHistoryHold{Source: source, Start: start, End: end}, expected)
	if err != nil {
		return nil, hold, err
	}
	cmd, err := kv.PlanMigrationCleanup(ctx, i.store, req, hold)
	return cmd, hold, errors.WithStack(err)
}

func (i *Internal) migrationCleanupHistoryIdentity(ctx context.Context, req *pb.CleanupMigrationRequest,
	activation store.MVCCActivation, scope [32]byte,
) (store.MigrationCaptureIdentity, error) {
	prefix := distribution.MigrationStagedDataKeyPrefix(req.GetJobId())
	var source store.MigrationCaptureIdentity
	var err error
	if bytes.Equal(req.GetRangeStart(), prefix) && bytes.Equal(req.GetRangeEnd(), store.PrefixScanEnd(prefix)) {
		var target store.OnlineMigrationTarget
		target, err = store.ReadOnlineMigrationTarget(ctx, i.store, req.GetJobId())
		source = target.Source.Identity
	} else {
		var session store.OnlineMigrationSession
		session, err = store.ReadOnlineMigrationSession(ctx, i.store, req.GetJobId())
		source = session.Identity
	}
	if errors.Is(err, store.ErrKeyNotFound) {
		// Legacy or direct cleanup may have no online capture manifest.
		source = store.MigrationCaptureIdentity{JobID: req.GetJobId(), Generation: 1,
			Index: activation.Index, Lineage: sha256.Sum256(activation.Lineage[:])}
	} else if err != nil {
		return source, errors.WithStack(err)
	}
	source.SourceGroupID = i.migrationExportGroupID
	// Bind the manifest to this bracket and filter selection. A staged
	// cleanup must never share a preparation with promotion of those keys.
	var binding [64]byte
	copy(binding[:32], source.Lineage[:])
	copy(binding[32:], scope[:])
	source.Lineage = sha256.Sum256(binding[:])
	return source, nil
}

func (i *Internal) readMVCCHistoryMode(ctx context.Context) (store.MVCCActivation, bool, error) {
	reader, ok := i.store.(store.MVCCActivationStore)
	if !ok {
		return store.MVCCActivation{}, false, nil
	}
	activation, active, err := reader.ReadMVCCActivation(ctx)
	if err != nil || active {
		return activation, active, errors.WithStack(err)
	}
	logical, ok := i.store.(store.MVCCHistoryRuleReader)
	if !ok {
		return activation, false, nil
	}
	// A rebased external snapshot has logical history rules but no activation
	// from the new Raft lineage yet. Plan exact-version commands in that state.
	active, err = logical.ReadMVCCHistoryLogicalRules(ctx)
	return activation, active, errors.WithStack(err)
}

func (i *Internal) acquireMigrationHistoryHold(ctx context.Context, want store.MVCCHistoryHold, expected uint64) (store.MVCCHistoryHold, error) {
	reader, ok := i.store.(store.MVCCHistoryRetainer)
	if !ok || i.mvccHistoryProbe == nil {
		return store.MVCCHistoryHold{}, errors.WithStack(store.ErrNotSupported)
	}
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return store.MVCCHistoryHold{}, err
	}
	if expected != 0 && expected != conf.Index {
		return store.MVCCHistoryHold{}, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	if err := i.rebuildMigrationHistoryHold(ctx, reader, want, conf.Index); err != nil {
		return store.MVCCHistoryHold{}, err
	}
	want.ConfigurationIndex = conf.Index
	hold, err := startOrReadMVCCHistoryHold(ctx, reader, MVCCHistoryHoldRequest{Hold: want}, i.proposeMVCCHistoryHold)
	if err != nil {
		return store.MVCCHistoryHold{}, err
	}
	oldest := i.readTracker.OldestForGroup(i.migrationExportGroupID)
	if oldest == 0 {
		oldest = math.MaxUint64
	}
	return i.confirmMVCCHistoryFloor(ctx, conf, hold, oldest)
}

func (i *Internal) rebuildMigrationHistoryHold(ctx context.Context, reader store.MVCCHistoryRetainer, want store.MVCCHistoryHold, configuration uint64) error {
	current, _, present, err := reader.ReadMVCCHistoryHold(ctx)
	if err != nil || !present || current.ConfigurationIndex == configuration {
		return errors.WithStack(err)
	}
	want.ConfigurationIndex = current.ConfigurationIndex
	if !current.SameHistoryJob(want) {
		return errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	// A cleanup bracket's durable cursor belongs to the old preparation.
	// Replanning from its start is safe because exact deletion is monotone.
	return i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{
		Hold: current, Phase: store.MVCCHistoryRelease, ReleaseConfigurationIndex: configuration,
	})
}

func (i *Internal) releaseCompletedMigrationHistoryHold(ctx context.Context, hold store.MVCCHistoryHold) error {
	if hold.PrepareIndex == 0 {
		return nil
	}
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return err
	}
	err = i.proposeMVCCHistoryHold(ctx, kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryRelease, ReleaseConfigurationIndex: conf.Index,
	})
	if hold.Floor != 0 && errors.Is(err, store.ErrStaleMVCCHistoryHold) {
		// This exact confirmed preparation has already been removed. A later
		// retry may have acquired a different one, which must stay untouched.
		return nil
	}
	return err
}

func migrationHistoryRPCError(err error) error {
	switch {
	case errors.Is(err, kv.ErrMigrationConfigurationChanged), errors.Is(err, store.ErrStaleMVCCHistoryHold),
		errors.Is(err, store.ErrLogicalHistoryCommandRequired), errors.Is(err, store.ErrMVCCHistoryHeld),
		errors.Is(err, store.ErrStaleMVCCPromotionPlan), errors.Is(err, store.ErrStaleMVCCCleanupPlan),
		errors.Is(err, store.ErrMigrationOwnership):
		return errors.WithStack(errors.Mark(status.Error(codes.Aborted, err.Error()), err))
	case errors.Is(err, store.ErrInvalidExportCursor), errors.Is(err, kv.ErrInvalidRequest):
		return errors.WithStack(errors.Mark(status.Error(codes.InvalidArgument, err.Error()), err))
	case errors.Is(err, store.ErrMigrationRetired):
		return errors.WithStack(errors.Mark(status.Error(codes.FailedPrecondition, err.Error()), err))
	default:
		return errors.WithStack(err)
	}
}

func (i *Internal) finishMigrationHistoryPage(ctx context.Context, hold store.MVCCHistoryHold, done bool) error {
	if !done {
		return nil
	}
	return i.releaseCompletedMigrationHistoryHold(ctx, hold)
}

// On a definitive input or guard rejection we can drop the exact preparation.
// Retryable and unknown proposal outcomes keep their replicated progress.
func (i *Internal) rejectMigrationHistoryPage(ctx context.Context, hold store.MVCCHistoryHold, err error) error {
	if hold.Floor != 0 && (errors.Is(err, store.ErrOnlineMigrationSealed) ||
		errors.Is(err, store.ErrInvalidExportBudget) || errors.Is(err, store.ErrInvalidImportVersion)) {
		return errors.Join(err, i.releaseCompletedMigrationHistoryHold(ctx, hold))
	}
	return errors.WithStack(err)
}

func (i *Internal) migrationJobHistoryMode(ctx context.Context, job uint64) (store.MVCCActivation, bool, error) {
	a, logical, err := i.readMVCCHistoryMode(ctx)
	if err != nil || !logical {
		return a, false, err
	}
	return a, store.RequiresExactHistoryPlan(ctx, i.store, job), nil
}
