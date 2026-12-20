package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// AdvanceV4SourcePreparation applies the source freeze or one checkpoint.
// The configured controller needs an applied catalog reservation and the
// applied target watermark before it starts fencing the source.
func (i *Internal) AdvanceV4SourcePreparation(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, admission kv.OperationAdmission,
) (progress kv.V4SourcePreparation, err error) {
	return i.submitV4SourcePreparation(ctx, cut, targetWatermark, nil, admission)
}

// PrepareV4MigrationSource records the immutable export plan at the
// already-fenced source. Its source and target allowances must come from
// a bounded planning pass over that cut.
func (i *Internal) PrepareV4MigrationSource(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, plan kv.V4SourceExportPlan, admission kv.OperationAdmission,
) (kv.V4SourcePreparation, error) {
	return i.submitV4SourcePreparation(ctx, cut, targetWatermark, &plan, admission)
}

func (i *Internal) submitV4SourcePreparation(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, plan *kv.V4SourceExportPlan, admission kv.OperationAdmission,
) (progress kv.V4SourcePreparation, err error) {
	st, ok := i.store.(v4HistoryStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	if !ok || !termFenced || admission == nil || cut.Source.GroupID != i.migrationExportGroupID {
		return progress, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, cut.Source.GroupID, kv.AdmissionMaintenance)
	if err != nil {
		return progress, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			err = errors.Join(err, finishErr)
			progress = kv.V4SourcePreparation{}
		}
	}()
	return i.advanceV4SourcePreparation(ctx, st, proposer, cut, targetWatermark, plan)
}

func (i *Internal) advanceV4SourcePreparation(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer,
	cut distribution.MigrationCut, targetWatermark uint64, plan *kv.V4SourceExportPlan,
) (kv.V4SourcePreparation, error) {
	var empty kv.V4SourcePreparation
	term, err := i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return empty, err
	}
	witness, _, err := i.v4LocalHistoryHold(ctx, st, cut)
	if err != nil {
		return empty, err
	}
	cmd := kv.V4SourcePrepareCommand{Cut: cut, Witness: witness, Term: term, TargetWatermark: targetWatermark, Plan: plan}
	progress, err := kv.ReadV4SourcePreparation(ctx, st, cut.JobID)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return empty, errors.WithStack(err)
	}
	if plan == nil && err == nil && progress.CutEntry.Index == 0 {
		cmd.Checkpoint, err = kv.ScanV4SourceDrainCheckpoint(ctx, i.store, progress)
		if err != nil {
			return empty, errors.WithStack(err)
		}
	}
	return proposeV4SourcePreparation(ctx, proposer, cmd)
}

func proposeV4SourcePreparation(ctx context.Context, proposer raftengine.TermFencedProposer,
	cmd kv.V4SourcePrepareCommand,
) (kv.V4SourcePreparation, error) {
	var empty kv.V4SourcePreparation
	payload, err := kv.MarshalV4SourcePrepare(cmd)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	proposed, err := proposer.ProposeIfTerm(ctx, cmd.Term, payload)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	if proposed == nil {
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
	switch response := proposed.Response.(type) {
	case kv.V4SourcePreparation:
		return response, nil
	case error:
		return empty, errors.WithStack(response)
	default:
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
}

func (i *Internal) v4ParticipantReadTerm(ctx context.Context) (uint64, error) {
	before, err := i.v4ParticipantTerm()
	if err != nil {
		return 0, err
	}
	if err := i.verifyInternalLeaderApplied(ctx); err != nil {
		return 0, err
	}
	after, err := i.v4ParticipantTerm()
	if err != nil || before != after {
		return 0, errors.Join(kv.ErrMigrationConfigurationChanged, err)
	}
	return before, nil
}

func (i *Internal) v4ParticipantTerm() (uint64, error) {
	conf, ok := i.leader.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	if !ok {
		return 0, errors.WithStack(store.ErrNotSupported)
	}
	_, term, ready := conf.NativeConfigurationSnapshot()
	if !ready || term == 0 {
		return 0, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return term, nil
}
