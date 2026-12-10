package kv

import (
	"bytes"
	"encoding/json"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// MigrationHistoryPayloadScope recognizes the hold and hold-bound plans used
// by migration RPCs and returns the local group named by the complete payload.
func MigrationHistoryPayloadScope(payload []byte) (group uint64, matched bool, err error) {
	if len(payload) == 0 {
		return 0, false, nil
	}
	switch payload[0] {
	case raftEncodeMVCCPromotion:
		group, err = migrationPromotionPayloadScope(payload)
	case raftEncodeMVCCHistory:
		group, err = migrationHistoryPayloadScope(payload)
	default:
		return 0, false, nil
	}
	return group, true, err
}

func migrationPromotionPayloadScope(payload []byte) (uint64, error) {
	var plan store.MVCCPromotionPlan
	if err := json.Unmarshal(payload[1:], &plan); err != nil {
		return 0, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalMVCCPromotionPlan(plan)
	if err != nil || !bytes.Equal(payload, canonical) || plan.Hold == nil {
		return 0, errors.Join(ErrInvalidRequest, err)
	}
	hold := *plan.Hold
	source := plan.Source
	source.SourceGroupID = hold.Source.SourceGroupID
	if source != hold.Source || !validMigrationHistoryPayloadHold(hold, true) {
		return 0, errors.WithStack(ErrInvalidRequest)
	}
	return hold.Source.SourceGroupID, nil
}

func migrationHistoryPayloadScope(payload []byte) (uint64, error) {
	command, err := decodeMVCCHistoryCommand(payload[1:])
	if err != nil {
		return 0, err
	}
	switch {
	case command.Hold != nil:
		return migrationHistoryHoldPayloadScope(*command.Hold)
	case command.Cleanup != nil && len(command.CleanupRequest) != 0:
		return migrationHistoryCleanupPayloadScope(*command.Cleanup, command.CleanupRequest)
	default:
		return 0, errors.WithStack(ErrInvalidRequest)
	}
}

func migrationHistoryHoldPayloadScope(command MVCCHistoryHoldCommand) (uint64, error) {
	hold := command.Hold
	if !validMigrationHistoryPayloadHold(hold, command.Phase == store.MVCCHistoryConfirm) ||
		!validMigrationHistoryPhasePayload(command) {
		return 0, errors.WithStack(ErrInvalidRequest)
	}
	return hold.Source.SourceGroupID, nil
}

func validMigrationHistoryPhasePayload(command MVCCHistoryHoldCommand) bool {
	hold := command.Hold
	switch command.Phase {
	case store.MVCCHistoryConfirm:
		return hold.Floor <= command.OldestRequiredTS && len(command.Acknowledgments) != 0 && command.ReleaseConfigurationIndex == 0
	case store.MVCCHistoryPrepare:
		return validMigrationHistoryPreparePayload(command)
	case store.MVCCHistoryRelease:
		return hold.PrepareIndex > hold.ConfigurationIndex && len(command.Acknowledgments) == 0 && command.OldestRequiredTS == 0
	default:
		return false
	}
}

func validMigrationHistoryPreparePayload(command MVCCHistoryHoldCommand) bool {
	return command.Hold.PrepareIndex == 0 && command.Hold.Floor == 0 &&
		len(command.Acknowledgments) == 0 && command.OldestRequiredTS == 0 && command.ReleaseConfigurationIndex == 0
}

func validMigrationHistoryPayloadHold(hold store.MVCCHistoryHold, confirmed bool) bool {
	return hold.ConfigurationIndex != 0 && hold.Source.JobID != 0 && hold.Source.Generation != 0 && hold.Source.Lineage != [32]byte{} &&
		(hold.End == nil || bytes.Compare(hold.Start, hold.End) < 0) &&
		(!confirmed || (hold.PrepareIndex > hold.ConfigurationIndex && hold.Floor != 0))
}

func migrationHistoryCleanupPayloadScope(plan store.MVCCCleanupPlan, request []byte) (uint64, error) {
	if !validMigrationHistoryPayloadHold(plan.Hold, true) {
		return 0, errors.WithStack(ErrInvalidRequest)
	}
	req := &pb.CleanupMigrationRequest{}
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(request, req); err != nil {
		return 0, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil || !bytes.Equal(request, canonical) {
		return 0, errors.Join(ErrInvalidRequest, err)
	}
	if _, _, err := mvccCleanupApplyOptions(plan, request, 0); err != nil {
		return 0, err
	}
	return plan.Hold.Source.SourceGroupID, nil
}
