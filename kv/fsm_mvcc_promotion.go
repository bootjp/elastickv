package kv

import (
	"context"
	"encoding/json"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeMVCCPromotion byte = 0x5e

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
	opts := migrationPromoteOptionsFromProto(&pb.PromoteStagedVersionsRequest{JobId: plan.Source.JobID}, f.pendingApplyIdx)
	mapTarget := opts.TargetKey
	opts.TargetKey = func(key []byte) ([]byte, bool) {
		target, valid := mapTarget(key)
		return target, valid && !isTxnPeerLocalControlKey(target)
	}
	guard, err := f.onlineMaintenanceGuard(ctx, nil)
	if err != nil {
		return haltErr(errors.Mark(err, ErrMigrationPromoteApply))
	}
	opts.OnlineGuard = guard
	result, err := promoter.ApplyMVCCPromotionPlan(ctx, opts, plan)
	if errors.Is(err, store.ErrStaleMVCCPromotionPlan) {
		return errors.WithStack(err)
	}
	if err != nil {
		return migrationPromoteFailure(err, false)
	}
	if f.hlc != nil && result.MaxPromotedTS > 0 {
		f.hlc.Observe(result.MaxPromotedTS)
	}
	return result
}
