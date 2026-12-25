package kv

import (
	"context"
	"math"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrRedisFenceMigrationFloor = errors.New("migration Redis fence floor missing or invalid")

// The legacy target readiness path normally writes a single store batch.
// A floor-bearing request needs a scoped batch so the receipt, write guard,
// and fence floor reach disk together. The online path already has a scope.
func (f *kvFSM) applyLegacyRedisFenceReadiness(ctx context.Context, req *pb.TargetStagedReadinessRequest) any {
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok {
		return haltErr(errors.Mark(store.ErrNotSupported, ErrRaftEntryApply))
	}
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		return onlineReadinessResponseError(f.applyTargetStagedReadinessRequest(tx, req))
	})
	if err == nil {
		return nil
	}
	if onlineMigrationControlVerdict(err) {
		return errors.WithStack(err)
	}
	return haltErr(errors.Mark(err, ErrRaftEntryApply))
}

func (f *kvFSM) applyRedisFenceMigrationFloor(ctx context.Context, req *pb.TargetStagedReadinessRequest) error {
	switch {
	case req.GetSourceReadFence():
		return f.verifyRedisFenceSourceReadFence(ctx, req)
	case req.GetRedisFenceReadFloor() == 0:
		return nil
	case !isRedisFenceTargetHandoff(req):
		return errors.WithStack(ErrRedisFenceMigrationFloor)
	}
	writer, ok := f.store.(redisFenceFloorWriter)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return errors.WithStack(writer.StageInheritedRedisFenceFloor(ctx, req.GetRedisFenceReadFloor()))
}

func isRedisFenceTargetHandoff(req *pb.TargetStagedReadinessRequest) bool {
	return req.GetArmed() && !req.GetSourceWriteFence() && !req.GetSourceReadFence() && !req.GetTrackWrites() &&
		req.GetJobId() != 0 && req.GetMigrationJobId() == req.GetJobId() && req.GetExpectedCutoverVersion() != 0 &&
		req.GetRedisFenceReadFloor() != math.MaxUint64 &&
		(req.GetOnlineCaptureVersion() == 0 || req.GetOnlineReady())
}

func (f *kvFSM) verifyRedisFenceSourceReadFence(ctx context.Context, req *pb.TargetStagedReadinessRequest) error {
	progress, err := f.redisFenceGCProgress(ctx)
	if err != nil || progress.ReadFloor <= req.GetRedisFenceReadFloor() {
		return err
	}
	return errors.WithStack(ErrRedisFenceMigrationFloor)
}

type redisFenceFloorWriter interface {
	StageInheritedRedisFenceFloor(context.Context, uint64) error
}
