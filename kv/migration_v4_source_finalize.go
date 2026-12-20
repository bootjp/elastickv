package kv

import (
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func finalizeV4SourcePrepare(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity, prior V4SourcePreparation,
) (V4SourcePreparation, error) {
	if prior.CutEntry.Index == 0 {
		return prior, errors.WithStack(store.ErrMigrationOwnership)
	}
	plan := c.Plan
	digest, err := v4ExportPlanDigest(plan.TargetBrackets)
	if err != nil || (prior.PrepareEntry.Index != 0 && prior.ExportPlan != digest) {
		return prior, errors.Join(store.ErrMigrationOwnership, err)
	}
	if err := validateV4SourceExportPlan(c.Cut, prior, plan); err != nil {
		return prior, err
	}
	if prior.PrepareEntry.Index != 0 {
		err := store.CheckV4JobCapacity(ctx, st, c.Cut.JobID, digest, plan.SourceCredits, plan.Terminal)
		return prior, errors.WithStack(err)
	}
	prior.PrepareEntry, prior.ExportPlan = entry, digest
	return prior, stageV4SourcePreparationReceipt(ctx, st, c.Cut, prior, plan)
}

func stageV4SourcePreparationReceipt(ctx context.Context, st v4SourcePrepareStore, cut distribution.MigrationCut,
	receipt V4SourcePreparation, plan *V4SourceExportPlan,
) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := checkV4SourceTerminalCapacity(cut, len(raw), plan.Terminal); err != nil {
		return err
	}
	if err := store.StageV4JobCapacity(ctx, st, cut.JobID, receipt.ExportPlan, plan.SourceCredits, plan.Terminal); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(store.StageV4SourcePreparationReceipt(ctx, st, cut.JobID, raw))
}

func v4ExportPlanDigest(brackets []V4TargetBracket) ([32]byte, error) {
	raw, err := json.Marshal(brackets)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

func validateV4SourceExportPlan(cut distribution.MigrationCut, source V4SourcePreparation, plan *V4SourceExportPlan) error {
	cut.FenceTS, cut.TargetWatermark = source.FenceTS, source.TargetWatermark
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil || manifest.Digest() != source.Manifest {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return validateV4SourceBrackets(cut, manifest, plan)
}

func checkV4SourceTerminalCapacity(cut distribution.MigrationCut, receiptBytes int, capacity store.V4ControlCapacity) error {
	commit, abort, err := distribution.V4TerminalDecisionBytes(cut)
	if err != nil {
		return errors.WithStack(err)
	}
	minimum := store.V4TargetTerminalCapacity(cut.JobID, receiptBytes, commit, abort)
	if capacity.Records < minimum.Records || capacity.Bytes < minimum.Bytes {
		return errors.WithStack(store.ErrInvalidExportBudget)
	}
	return nil
}

func validateV4SourceBrackets(cut distribution.MigrationCut, manifest distribution.MigrationV4Manifest, plan *V4SourceExportPlan) error {
	if len(plan.SourceCredits) != len(plan.TargetBrackets) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	var i int
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		if i >= len(plan.TargetBrackets) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
		bracket := plan.TargetBrackets[i]
		var header pb.MigrationV4AuthenticatedHeader
		if err := pb.UnmarshalMigrationV4(bracket.Header, &header); err != nil {
			return errors.Join(store.ErrMigrationOwnership, err)
		}
		if !matchesV4BracketPlan(header.GetHeader(), cut, entry) || !hasV4SourceBracketCredit(plan.SourceCredits, entry.BracketID, bracket.MaxPages) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
		i++
	}
	if i != len(plan.TargetBrackets) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func hasV4SourceBracketCredit(credits []store.V4BracketCapacity, id, pages uint64) bool {
	for _, c := range credits {
		if c.Bracket == id {
			return c.MaxPages == pages
		}
	}
	return false
}
