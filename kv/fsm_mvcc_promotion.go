package kv

import (
	"context"
	"encoding/json"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeMVCCPromotion byte = raftengine.MVCCPromotionFrameOpcode

func MarshalMVCCPromotionPlan(plan store.MVCCPromotionPlan) ([]byte, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(raw) >= maxMarshaledCommandSize {
		return nil, errors.New("MVCC promotion plan exceeds Raft command size")
	}
	return append([]byte{raftEncodeMVCCPromotion}, raw...), nil
}

// PlanMigrationPromotion uses the same staged-key mapping and request bounds
// as the legacy promotion handler.
func PlanMigrationPromotion(ctx context.Context, st store.MVCCStore, req *pb.PromoteStagedVersionsRequest,
	hold store.MVCCHistoryHold,
) (store.MVCCPromotionPlan, error) {
	planner, ok := st.(store.MVCCPromotionPlanner)
	if !ok {
		return store.MVCCPromotionPlan{}, errors.WithStack(store.ErrNotSupported)
	}
	plan, err := planner.PlanMVCCPromotion(ctx, mvccPromotionOptions(req, 0), hold)
	return plan, errors.WithStack(err)
}

func mvccPromotionOptions(req *pb.PromoteStagedVersionsRequest, index uint64) store.PromoteVersionsOptions {
	opts := migrationPromoteOptionsFromProto(req, index)
	mapTarget := opts.TargetKey
	opts.TargetKey = func(key []byte) ([]byte, bool) {
		target, valid := mapTarget(key)
		return target, valid && !isTxnPeerLocalControlKey(target)
	}
	return opts
}

func (f *kvFSM) applyMVCCPromotionPlan(ctx context.Context, data []byte) any {
	var plan store.MVCCPromotionPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return errors.Join(store.ErrStaleMVCCPromotionPlan, err)
	}
	if f.mvccActivationAuthorizer == nil {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	promoter, ok := f.store.(store.ExactMVCCPromoter)
	if !ok {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	if plan.Hold != nil && !f.matchesMVCCHistoryConfiguration(*plan.Hold) {
		return errors.WithStack(ErrMigrationConfigurationChanged)
	}
	opts, err := f.exactMVCCPromotionOptions(ctx, plan)
	if err != nil {
		return haltErr(err)
	}
	result, err := promoter.ApplyMVCCPromotionPlan(ctx, opts, plan)
	if errors.Is(err, store.ErrStaleMVCCPromotionPlan) {
		return errors.WithStack(err)
	}
	if err != nil {
		return migrationPromoteFailure(err, false)
	}
	f.observeMVCCPromotion(result.MaxPromotedTS)
	return result
}

func (f *kvFSM) observeMVCCPromotion(ts uint64) {
	if f.hlc != nil && ts > 0 {
		f.hlc.Observe(ts)
	}
}

func (f *kvFSM) exactMVCCPromotionOptions(ctx context.Context, plan store.MVCCPromotionPlan) (store.PromoteVersionsOptions, error) {
	request := &pb.PromoteStagedVersionsRequest{JobId: plan.Source.JobID}
	if plan.Hold != nil {
		request.MaxVersions = maxMigrationPromoteMaxVersions
		request.MaxBytes = maxMigrationPromoteMaxBytes
	}
	opts := mvccPromotionOptions(request, f.pendingApplyIdx)
	guard, err := f.onlineMaintenanceGuard(ctx, nil)
	if err != nil {
		return opts, errors.WithStack(errors.Mark(err, ErrMigrationPromoteApply))
	}
	opts.OnlineGuard = guard
	return opts, nil
}
