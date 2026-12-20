package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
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
	if prior.PrepareEntry.Index != 0 {
		err := store.CheckV4JobCapacity(ctx, st, c.Cut.JobID, digest, plan.SourceCredits, plan.Terminal)
		return prior, errors.WithStack(err)
	}
	if err := validateV4SourceExportPlan(c.Cut, c.Witness.Cluster, prior, plan); err != nil {
		return prior, err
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
	if err := store.ReleaseV4SourceAbortReserve(ctx, st, cut.JobID, 0); err != nil {
		return errors.WithStack(err)
	}
	reserve := store.ReplayV4LegacyJobCapacity
	if plan.CheckpointRecords {
		reserve = store.StageV4JobCapacity
	}
	if err := reserve(ctx, st, cut.JobID, receipt.ExportPlan, plan.SourceCredits, plan.Terminal); err != nil {
		return errors.WithStack(err)
	}
	if err := stageV4SourceExportOpenings(ctx, st, cut, plan); err != nil {
		return err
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

func validateV4SourceExportPlan(cut distribution.MigrationCut, cluster raftbootstrap.UUID, source V4SourcePreparation, plan *V4SourceExportPlan) error {
	cut.FenceTS, cut.TargetWatermark = source.FenceTS, source.TargetWatermark
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil || manifest.Digest() != source.Manifest {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return validateV4SourceBrackets(cut, manifest, cluster, source, plan)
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

func validateV4SourceBrackets(cut distribution.MigrationCut, manifest distribution.MigrationV4Manifest, cluster raftbootstrap.UUID,
	source V4SourcePreparation, plan *V4SourceExportPlan,
) error {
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
		if err := validateV4SourceBracketHeader(cut, entry, cluster, source, &header); err != nil {
			return err
		}
		if err := verifyV4SourceBracketCredit(plan, entry.BracketID, bracket); err != nil {
			return err
		}
		i++
	}
	if i != len(plan.TargetBrackets) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func validateV4SourceBracketHeader(cut distribution.MigrationCut, entry distribution.MigrationV4ManifestEntry,
	cluster raftbootstrap.UUID, source V4SourcePreparation, auth *pb.MigrationV4AuthenticatedHeader,
) error {
	h := auth.GetHeader()
	if !matchesV4BracketPlan(h, cut, entry) || !bytes.Equal(h.GetTargetLineage(), cluster[:]) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	header := &v4.JobHeader{
		SourceLineage: h.GetSourceLineage(), SourceConfigurationIndex: h.GetSourceConfigurationIndex(),
		SourceHoldID: h.GetSourceHoldId(), HistoryFloor: h.GetHistoryFloor(),
		OwnershipGeneration: h.GetOwnershipGeneration(), DescriptorDigest: h.GetDescriptorDigest(),
	}
	return source.checkV4SourceHeader(cut, header, auth.GetAuthorityProof(), cluster)
}

func (s V4SourcePreparation) checkV4SourceHeader(cut distribution.MigrationCut, h *v4.JobHeader, proof []byte, cluster raftbootstrap.UUID) error {
	cut.FenceTS, cut.TargetWatermark = s.FenceTS, s.TargetWatermark
	target := (distribution.MigrationDecision{Cut: cut}).Target()
	descriptor, err := distribution.OwnershipPartitionDescriptorHash(target)
	if err != nil {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	hold, err := V4HistoryHoldDigest(s.Hold)
	if err != nil {
		return err
	}
	if h.SourceConfigurationIndex != s.Hold.ConfigurationIndex || h.HistoryFloor != s.Hold.Floor ||
		h.OwnershipGeneration != V4OwnershipGeneration(s.Reservation) || !bytes.Equal(h.SourceLineage, cluster[:]) ||
		!bytes.Equal(h.SourceHoldID, hold[:]) || !bytes.Equal(h.DescriptorDigest, descriptor) ||
		!bytes.Equal(proof, s.CutEntry.Digest[:]) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func verifyV4SourceBracketCredit(plan *V4SourceExportPlan, id uint64, bracket V4TargetBracket) error {
	minimum, err := store.V4SourceCheckpointFloor(len(bracket.Header), bracket.Profile, bracket.MaxPages, plan.CheckpointRecords)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, credit := range plan.SourceCredits {
		if credit.Bracket == id {
			if credit.MaxPages != bracket.MaxPages {
				return errors.WithStack(store.ErrMigrationOwnership)
			}
			if credit.Control.Records < minimum.Records || credit.Control.Bytes < minimum.Bytes {
				return errors.WithStack(store.ErrInvalidExportBudget)
			}
			return nil
		}
	}
	return errors.WithStack(store.ErrMigrationOwnership)
}
