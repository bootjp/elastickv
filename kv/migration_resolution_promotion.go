package kv

import (
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type ordinaryTxnResolutionKey struct{}

func isTxnResolution(req *pb.Request) bool {
	return req.GetIsTxn() && (req.GetPhase() == pb.Phase_COMMIT || req.GetPhase() == pb.Phase_ABORT)
}

// A terminal decision can resolve ordinary artifacts once the staging job's
// cursor is durably complete. Before that boundary the intent and lock can be
// on different sides of promotion, or a planned chunk can still move them.
func (f *kvFSM) withPromotionSafeResolution(ctx context.Context, req *pb.Request, view store.MigrationServingState) (context.Context, error) {
	if !isTxnResolution(req) || f.commitTSFenceVersion.Load() < prefixCommitTSFenceVersion {
		return ctx, nil
	}
	// Terminal read keys can contain obsolete aliases from an unrelated job.
	// Include the ordinary primary when it participates in this group.
	ranges, err := migrationFootprintWithPrimary(req, migrationApplyMutationFootprint(req))
	if err != nil {
		return ctx, err
	}
	for _, mutation := range req.GetMutations() {
		if legacy := store.ExtractLegacyListUserKeyFromDelta(mutation.GetKey()); legacy != nil {
			ranges = append(ranges, migrationApplyRange{legacy, nextScanCursor(legacy)})
		}
	}
	if err := f.requireCompleteStagedPromotion(ctx, view, ranges); err != nil {
		return ctx, err
	}
	// Exact promotion may retain older staged versions below its history
	// floor. Ignoring staged aliases prevents a terminal retry from treating
	// those versions as live transaction artifacts.
	return context.WithValue(ctx, ordinaryTxnResolutionKey{}, true), nil
}

func resolutionReadKeys(ctx context.Context, req *pb.Request) [][]byte {
	if ctx.Value(ordinaryTxnResolutionKey{}) != true {
		return req.GetReadKeys()
	}
	// Terminal requests use their read keys only for staged aliases.
	return nil
}

func (f *kvFSM) requireCompleteStagedPromotion(ctx context.Context, view store.MigrationServingState, ranges []migrationApplyRange) error {
	certificates := migrationAdmissionProofs(view)
	for _, footprint := range ranges {
		if err := f.requireCompleteStagedPromotionForRange(ctx, view, certificates, footprint); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) requireCompleteStagedPromotionForRange(ctx context.Context, view store.MigrationServingState, certificates []migrationAdmissionProof, footprint migrationApplyRange) error {
	for _, guard := range view.Readiness {
		if !isTargetPromotionGuard(guard) || !routeRangeIntersects(footprint.start, footprint.end, guard.RouteStart, guard.RouteEnd) {
			continue
		}
		if !migrationAdmissionGuardProven(view, guard, []migrationApplyRange{footprint}, f.AppliedConfigurationIndex()) {
			return errors.WithStack(ErrRouteCutoverPending)
		}
	}
	for _, certificate := range certificates {
		if certificate.Staged && routeRangeIntersects(footprint.start, footprint.end, certificate.RouteStart, certificate.RouteEnd) {
			return f.requireEffectiveStagedPromotion(ctx, view, footprint)
		}
	}
	return nil
}

func isTargetPromotionGuard(guard store.TargetStagedReadinessState) bool {
	return guard.Armed && !guard.TrackWrites && !guard.SourceWriteFence && !guard.SourceReadFence
}

func (f *kvFSM) requireEffectiveStagedPromotion(ctx context.Context, view store.MigrationServingState, footprint migrationApplyRange) error {
	effective, err := migrationAdmissionRangeProofs(view, footprint)
	if err != nil {
		return err
	}
	for _, proof := range effective {
		if !proof.Staged {
			continue
		}
		if proof.Role != store.MigrationOwner || proof.LocalGroupID != f.shardGroupID || proof.OwnerGroupID != f.shardGroupID {
			return errors.WithStack(ErrRouteCutoverPending)
		}
		if err := f.requireMigrationPromotionDone(ctx, proof.JobID); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) requireMigrationPromotionDone(ctx context.Context, jobID uint64) error {
	reader, ok := f.store.(store.MigrationPromotionStateReader)
	if !ok {
		return errors.WithStack(ErrRouteCutoverPending)
	}
	progress, found, err := reader.MigrationPromotionState(ctx, jobID)
	if err != nil {
		return errors.WithStack(errors.Mark(err, errTargetReadinessUnproven))
	}
	if !found || !progress.Done {
		return errors.WithStack(ErrRouteCutoverPending)
	}
	return nil
}
