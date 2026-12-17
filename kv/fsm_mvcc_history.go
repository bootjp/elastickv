package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const raftEncodeMVCCHistory = raftengine.MVCCHistoryFrameOpcode

type MVCCHistoryAcknowledgment struct {
	Replica, PrepareIndex uint64
	Watermarks            store.MVCCHistoryWatermarks
}

type MVCCHistoryHoldCommand struct {
	Hold                      store.MVCCHistoryHold
	Phase                     store.MVCCHistoryHoldPhase
	OldestRequiredTS          uint64
	Acknowledgments           []MVCCHistoryAcknowledgment
	ReleaseConfigurationIndex uint64                `json:",omitempty"`
	V4Activation              *store.MVCCActivation `json:",omitempty"`
}

type mvccHistoryCommand struct {
	Hold           *MVCCHistoryHoldCommand
	Cleanup        *store.MVCCCleanupPlan
	Reclaim        *MVCCHistoryReclamationCommand `json:",omitempty"`
	CleanupRequest []byte                         `json:",omitempty"`
}

func MarshalMVCCHistoryHold(command MVCCHistoryHoldCommand) ([]byte, error) {
	return marshalMVCCHistory(mvccHistoryCommand{Hold: &command})
}

func MarshalMVCCCleanupPlan(plan store.MVCCCleanupPlan) ([]byte, error) {
	return marshalMVCCHistory(mvccHistoryCommand{Cleanup: &plan})
}

func marshalMVCCHistory(command mvccHistoryCommand) ([]byte, error) {
	if h := command.Hold; h != nil && h.V4Activation != nil && h.Phase != store.MVCCHistoryConfirm {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	body, err := json.Marshal(command)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) >= maxMarshaledCommandSize {
		return nil, errors.New("MVCC history command exceeds the Raft command size")
	}
	return prependByte(raftEncodeMVCCHistory, body), nil
}

func (f *kvFSM) applyMVCCHistory(ctx context.Context, payload []byte) any {
	if f.mvccActivationAuthorizer == nil {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	command, err := decodeMVCCHistoryCommand(payload)
	if err != nil {
		return err
	}
	if command.Hold != nil {
		return f.applyMVCCHistoryHold(ctx, *command.Hold)
	}
	if command.Cleanup != nil {
		return f.applyMVCCCleanupPlan(ctx, *command.Cleanup, command.CleanupRequest)
	}
	return f.applyMVCCHistoryReclamation(ctx, *command.Reclaim)
}

func decodeMVCCHistoryCommand(payload []byte) (mvccHistoryCommand, error) {
	var command mvccHistoryCommand
	if err := json.Unmarshal(payload, &command); err != nil {
		return command, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := marshalMVCCHistory(command)
	if err != nil || !bytes.Equal(payload, canonical[1:]) || !command.hasOneOperation() || (len(command.CleanupRequest) != 0 && command.Cleanup == nil) {
		return command, errors.Join(ErrInvalidRequest, err)
	}
	return command, nil
}

func (f *kvFSM) applyMVCCHistoryHold(ctx context.Context, command MVCCHistoryHoldCommand) any {
	hold := command.Hold
	configuration := hold
	if command.Phase == store.MVCCHistoryRelease && command.ReleaseConfigurationIndex != 0 {
		configuration.ConfigurationIndex = command.ReleaseConfigurationIndex
	}
	if !f.matchesMVCCHistoryConfiguration(configuration) {
		return errors.WithStack(ErrMigrationConfigurationChanged)
	}
	if err := f.validateMVCCHistoryHoldPhase(command); err != nil {
		return err
	}
	if result := f.prepareMVCCHistoryHold(ctx, &command); result != nil {
		return result
	}
	watermarks, err := f.persistMVCCHistoryHold(ctx, command)
	if isMVCCHistoryHoldVerdict(err) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(errors.Wrap(err, "apply MVCC history hold"))
	}
	return watermarks
}

func (f *kvFSM) persistMVCCHistoryHold(ctx context.Context, command MVCCHistoryHoldCommand) (store.MVCCHistoryWatermarks, error) {
	if command.V4Activation != nil {
		return f.confirmV4HistoryHold(ctx, command.Hold, *command.V4Activation)
	}
	retainer, ok := f.store.(store.MVCCHistoryRetainer)
	if !ok {
		return store.MVCCHistoryWatermarks{}, errors.WithStack(store.ErrNotSupported)
	}
	marks, err := retainer.ApplyMVCCHistoryHold(ctx, f.pendingApplyIdx, command.Hold, command.Phase)
	return marks, errors.WithStack(err)
}

func isMVCCHistoryHoldVerdict(err error) bool {
	return errors.Is(err, store.ErrStaleMVCCHistoryHold) || errors.Is(err, store.ErrMVCCHistoryHeld)
}

func (f *kvFSM) prepareMVCCHistoryHold(ctx context.Context, command *MVCCHistoryHoldCommand) any {
	switch command.Phase {
	case store.MVCCHistoryPrepare:
		if rejection := f.rejectRetiredMVCCHistoryJob(ctx, command.Hold.Source.JobID); rejection != nil {
			return rejection
		}
		command.Hold.PrepareIndex = f.pendingApplyIdx
	case store.MVCCHistoryConfirm:
		limit, err := f.mvccHistoryRetentionLimit(ctx, command.OldestRequiredTS)
		if err != nil {
			return haltErr(errors.Wrap(err, "read MVCC history retention pins"))
		}
		if command.Hold.Floor > limit {
			return errors.WithStack(store.ErrStaleMVCCHistoryHold)
		}
	case store.MVCCHistoryRelease:
		// The store checks the exact preparation being released.
	}
	return nil
}

func (f *kvFSM) validateMVCCHistoryHoldPhase(command MVCCHistoryHoldCommand) error {
	if !command.validActivationPhase() {
		return errors.WithStack(ErrInvalidRequest)
	}
	switch command.Phase {
	case store.MVCCHistoryPrepare:
		if command.Hold.PrepareIndex != 0 || len(command.Acknowledgments) != 0 {
			return errors.WithStack(ErrInvalidRequest)
		}
	case store.MVCCHistoryConfirm:
		if !validMVCCHistoryAcknowledgments(*f.pendingNativeConfiguration, command) {
			return errors.WithStack(store.ErrStaleMVCCHistoryHold)
		}
	case store.MVCCHistoryRelease:
		if len(command.Acknowledgments) != 0 {
			return errors.WithStack(ErrInvalidRequest)
		}
	default:
		return errors.WithStack(ErrInvalidRequest)
	}
	return nil
}

func (c MVCCHistoryHoldCommand) validActivationPhase() bool {
	return c.V4Activation == nil || c.Phase == store.MVCCHistoryConfirm
}

func (f *kvFSM) matchesMVCCHistoryConfiguration(hold store.MVCCHistoryHold) bool {
	conf := f.pendingNativeConfiguration
	return conf != nil && hold.Source.SourceGroupID == f.shardGroupID && conf.Index == hold.ConfigurationIndex &&
		len(conf.Voters) != 0 && !conf.AutoLeave && len(conf.VotersOutgoing) == 0 && len(conf.LearnersNext) == 0
}

func validMVCCHistoryAcknowledgments(conf raftengine.NativeConfiguration, command MVCCHistoryHoldCommand) bool {
	hold := command.Hold
	if hold.Floor == 0 || hold.Floor > command.OldestRequiredTS || hold.PrepareIndex <= conf.Index {
		return false
	}
	replicas := append(slices.Clone(conf.Voters), conf.Learners...)
	slices.Sort(replicas)
	if len(replicas) != len(command.Acknowledgments) {
		return false
	}
	for i, replica := range replicas {
		ack := command.Acknowledgments[i]
		if ack.Replica != replica || ack.PrepareIndex != hold.PrepareIndex ||
			max(ack.Watermarks.Pending, ack.Watermarks.Committed) > hold.Floor {
			return false
		}
	}
	return true
}

func (f *kvFSM) applyMVCCCleanupPlan(ctx context.Context, plan store.MVCCCleanupPlan, request []byte) any {
	if !f.matchesMVCCHistoryConfiguration(plan.Hold) {
		return errors.WithStack(ErrMigrationConfigurationChanged)
	}
	cleaner, ok := f.store.(store.ExactMVCCCleaner)
	if !ok {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	opts, req, err := mvccCleanupApplyOptions(plan, request, f.pendingApplyIdx)
	if err != nil {
		return err
	}
	if rejection := f.verifyMVCCHistoryCleanupConfiguration(ctx, req); rejection != nil {
		return rejection
	}
	guard, err := f.onlineMaintenanceGuard(ctx, req)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	opts.OnlineGuard = guard
	result, err := cleaner.ApplyMVCCCleanupPlan(ctx, opts, plan)
	if errors.Is(err, store.ErrStaleMVCCCleanupPlan) || isMigrationCleanupOrdinaryApplyError(err) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	return result
}

func (f *kvFSM) verifyMVCCHistoryCleanupConfiguration(ctx context.Context, req *pb.CleanupMigrationRequest) any {
	if req == nil {
		return nil
	}
	err := f.verifyMigrationCleanupConfiguration(ctx, req)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrMigrationConfigurationChanged) {
		return err
	}
	return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
}

// PlanMigrationCleanup binds the exact version list to the request's filters
// and carries the ownership proof for the ordered FSM guard.
func PlanMigrationCleanup(ctx context.Context, st store.MVCCStore, req *pb.CleanupMigrationRequest, hold store.MVCCHistoryHold) ([]byte, error) {
	planner, ok := st.(store.MVCCCleanupPlanner)
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	if err := validateMVCCHistoryCleanupRequest(req, hold); err != nil {
		return nil, err
	}
	scope, err := MigrationCleanupHistoryScope(req)
	if err != nil {
		return nil, err
	}
	plan, err := planner.PlanMVCCCleanup(ctx, mvccCleanupOptions(req, 0), hold, scope[:])
	if err != nil {
		return nil, errors.WithStack(err)
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return marshalMVCCHistory(mvccHistoryCommand{Cleanup: &plan, CleanupRequest: raw})
}

func mvccCleanupOptions(req *pb.CleanupMigrationRequest, index uint64) store.CleanupVersionsOptions {
	opts := migrationCleanupOptionsFromProto(req, index)
	opts.MaxVersions = min(opts.MaxVersions, maxMigrationPromoteMaxVersions)
	opts.MaxBytes = min(opts.MaxBytes, maxMigrationPromoteMaxBytes)
	opts.MaxScannedBytes = min(opts.MaxScannedBytes, maxMigrationPromoteMaxScannedBytes)
	return opts
}

func validateMVCCHistoryCleanupRequest(req *pb.CleanupMigrationRequest, hold store.MVCCHistoryHold) error {
	if req.GetMode() != pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS || req.GetKeyFamily() == 0 ||
		req.GetJobId() != hold.Source.JobID || len(req.GetMvccHistoryHold()) != 0 ||
		(req.GetRequireConfigurationIndex() && req.GetExpectedConfigurationIndex() != hold.ConfigurationIndex) {
		return errors.WithStack(store.ErrStaleMVCCCleanupPlan)
	}
	return nil
}

// MigrationCleanupHistoryScope identifies a cleanup selection across pages and configurations.
func MigrationCleanupHistoryScope(req *pb.CleanupMigrationRequest) ([32]byte, error) {
	selection := proto.CloneOf(req)
	selection.Cursor = nil
	selection.MaxVersions, selection.MaxBytes, selection.MaxScannedBytes = 0, 0, 0
	selection.Ownership = nil
	selection.RequireConfigurationIndex, selection.ExpectedConfigurationIndex = false, 0
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(selection)
	return sha256.Sum256(raw), errors.WithStack(err)
}

func mvccCleanupApplyOptions(plan store.MVCCCleanupPlan, request []byte, index uint64) (store.CleanupVersionsOptions, *pb.CleanupMigrationRequest, error) {
	if len(request) == 0 && len(plan.Scope) == 0 {
		// Previously encoded exact plans retain their original apply limits.
		return store.CleanupVersionsOptions{JobID: plan.Hold.Source.JobID, AppliedIndex: index,
			MaxVersions: defaultMigrationPromoteMaxVersions, MaxBytes: defaultMigrationPromoteMaxBytes}, nil, nil
	}
	req := &pb.CleanupMigrationRequest{}
	if err := decodePhysicalCleanupSelection(request, req); err != nil {
		return store.CleanupVersionsOptions{}, nil, errors.Join(store.ErrStaleMVCCCleanupPlan, err)
	}
	if err := validateMVCCHistoryCleanupRequest(req, plan.Hold); err != nil {
		return store.CleanupVersionsOptions{}, nil, err
	}
	scope, err := MigrationCleanupHistoryScope(req)
	if err != nil || !bytes.Equal(scope[:], plan.Scope) {
		return store.CleanupVersionsOptions{}, nil, errors.Join(store.ErrStaleMVCCCleanupPlan, err)
	}
	return mvccCleanupOptions(req, index), req, nil
}

// #1636 hashed the deterministic encoding of fields 1–22 followed by its
// unknown fields in wire order. Preserve even fields later added to this RPC.
func decodePhysicalCleanupSelection(raw []byte, req *pb.CleanupMigrationRequest) error {
	const lastPhysicalCleanupField = 22 // mvcc_history_hold
	decoder := proto.UnmarshalOptions{Merge: true}
	for len(raw) > 0 {
		field, _, n := protowire.ConsumeField(raw)
		if n < 0 {
			return errors.WithStack(protowire.ParseError(n))
		}
		if field <= lastPhysicalCleanupField {
			if err := decoder.Unmarshal(raw[:n], req); err != nil {
				return errors.WithStack(err)
			}
		} else {
			msg := req.ProtoReflect()
			msg.SetUnknown(append(msg.GetUnknown(), raw[:n]...))
		}
		raw = raw[n:]
	}
	return nil
}

func (f *kvFSM) mvccHistoryRetentionLimit(ctx context.Context, limit uint64) (uint64, error) {
	limit, err := migrationRetentionMinTS(ctx, f.store, limit)
	if err != nil || f.replicatedPins == nil {
		return limit, errors.WithStack(err)
	}
	if oldest := f.replicatedPins.snapshot().Pins.oldest(); oldest != 0 {
		limit = min(limit, oldest)
	}
	return limit, nil
}

func (f *kvFSM) rejectRetiredMVCCHistoryJob(ctx context.Context, job uint64) any {
	reader, ok := f.store.(store.MigrationRetirementReader)
	if !ok {
		return nil
	}
	retired, err := reader.MigrationRetired(ctx, job)
	if err != nil {
		return haltErr(errors.Wrap(err, "read MVCC history job retirement"))
	}
	if retired {
		return errors.WithStack(store.ErrMigrationRetired)
	}
	return nil
}

func (f *kvFSM) checkMigrationHistoryBeforeRetirement(ctx context.Context, job uint64) error {
	reader, ok := f.store.(store.MVCCHistoryRetainer)
	if !ok {
		return nil
	}
	hold, _, present, err := reader.ReadMVCCHistoryHold(ctx)
	if err == nil && present && hold.Source.JobID == job {
		return errors.WithStack(store.ErrMVCCHistoryHeld)
	}
	return errors.WithStack(err)
}
