package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeMVCCHistory byte = 0x60

type MVCCHistoryAcknowledgment struct {
	Replica, PrepareIndex uint64
	Watermarks            store.MVCCHistoryWatermarks
}

type MVCCHistoryHoldCommand struct {
	Hold                      store.MVCCHistoryHold
	Phase                     store.MVCCHistoryHoldPhase
	OldestRequiredTS          uint64
	Acknowledgments           []MVCCHistoryAcknowledgment
	ReleaseConfigurationIndex uint64 `json:",omitempty"`
}

type mvccHistoryCommand struct {
	Hold    *MVCCHistoryHoldCommand
	Cleanup *store.MVCCCleanupPlan
	Reclaim *MVCCHistoryReclamationCommand `json:",omitempty"`
}

func MarshalMVCCHistoryHold(command MVCCHistoryHoldCommand) ([]byte, error) {
	return marshalMVCCHistory(mvccHistoryCommand{Hold: &command})
}

func MarshalMVCCCleanupPlan(plan store.MVCCCleanupPlan) ([]byte, error) {
	return marshalMVCCHistory(mvccHistoryCommand{Cleanup: &plan})
}

func marshalMVCCHistory(command mvccHistoryCommand) ([]byte, error) {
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
	var command mvccHistoryCommand
	if err := json.Unmarshal(payload, &command); err != nil {
		return errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := marshalMVCCHistory(command)
	if err != nil || !bytes.Equal(payload, canonical[1:]) || !command.hasOneOperation() {
		return errors.Join(ErrInvalidRequest, err)
	}
	if command.Hold != nil {
		return f.applyMVCCHistoryHold(ctx, *command.Hold)
	}
	if command.Cleanup != nil {
		return f.applyMVCCCleanupPlan(ctx, *command.Cleanup)
	}
	return f.applyMVCCHistoryReclamation(ctx, *command.Reclaim)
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
	if command.Phase == store.MVCCHistoryPrepare {
		hold.PrepareIndex = f.pendingApplyIdx
	}
	retainer, ok := f.store.(store.MVCCHistoryRetainer)
	if !ok {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	watermarks, err := retainer.ApplyMVCCHistoryHold(ctx, f.pendingApplyIdx, hold, command.Phase)
	if errors.Is(err, store.ErrStaleMVCCHistoryHold) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(errors.Wrap(err, "apply MVCC history hold"))
	}
	return watermarks
}

func (f *kvFSM) validateMVCCHistoryHoldPhase(command MVCCHistoryHoldCommand) error {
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

func (f *kvFSM) applyMVCCCleanupPlan(ctx context.Context, plan store.MVCCCleanupPlan) any {
	if !f.matchesMVCCHistoryConfiguration(plan.Hold) {
		return errors.WithStack(ErrMigrationConfigurationChanged)
	}
	cleaner, ok := f.store.(store.ExactMVCCCleaner)
	if !ok {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	guard, err := f.onlineMaintenanceGuard(ctx, nil)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	opts := store.CleanupVersionsOptions{JobID: plan.Hold.Source.JobID, AppliedIndex: f.pendingApplyIdx,
		MaxVersions: defaultMigrationPromoteMaxVersions, MaxBytes: defaultMigrationPromoteMaxBytes, OnlineGuard: guard}
	result, err := cleaner.ApplyMVCCCleanupPlan(ctx, opts, plan)
	if errors.Is(err, store.ErrStaleMVCCCleanupPlan) || isMigrationCleanupOrdinaryApplyError(err) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationCleanupApply))
	}
	return result
}
