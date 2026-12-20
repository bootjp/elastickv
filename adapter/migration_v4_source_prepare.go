package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// AdvanceV4SourcePreparation applies the source freeze or one checkpoint.
// The configured controller needs an applied catalog reservation and the
// applied target watermark before it starts fencing the source.
func (i *Internal) AdvanceV4SourcePreparation(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, admission kv.OperationAdmission,
) (progress kv.V4SourcePreparation, err error) {
	return i.submitV4SourcePreparation(ctx, cut, targetWatermark, nil, nil, admission)
}

// PrepareV4MigrationSource records the immutable export plan at the
// already-fenced source. Its source and target allowances must come from
// a bounded planning pass over that cut.
func (i *Internal) PrepareV4MigrationSource(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, plan kv.V4SourceExportPlan, admission kv.OperationAdmission,
) (kv.V4SourcePreparation, error) {
	plan.CheckpointRecords = true
	return i.submitV4SourcePreparation(ctx, cut, targetWatermark, func(ctx context.Context, command kv.V4SourcePrepareCommand, source kv.V4SourcePreparation) (kv.V4SourceExportPlan, error) {
		if source.PrepareEntry.Index != 0 {
			return plan, nil
		}
		command.Plan = &plan
		return plan, errors.WithStack(kv.CheckV4SourceExportData(ctx, i.store, migrationwire.Codec{}, command, source))
	}, nil, admission)
}

// PrepareV4MigrationSourceWithCapacity uses the fenced source's retained
// data to reserve capacity and commit the source receipt. The returned plan is
// the plan the target must admit in its own Raft group.
func (i *Internal) PrepareV4MigrationSourceWithCapacity(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, target store.MVCCHistoryHold, ceiling kv.V4TargetBracket, admission kv.OperationAdmission,
) (kv.V4SourcePreparation, kv.V4SourceExportPlan, error) {
	var plan kv.V4SourceExportPlan
	receipt, err := i.submitV4SourcePreparation(ctx, cut, targetWatermark, func(ctx context.Context, command kv.V4SourcePrepareCommand,
		source kv.V4SourcePreparation,
	) (kv.V4SourceExportPlan, error) {
		var err error
		plan, err = kv.PlanV4SourceExport(ctx, i.store, migrationwire.Codec{}, command, source, target, ceiling)
		return plan, errors.WithStack(err)
	}, nil, admission)
	if err != nil {
		return receipt, kv.V4SourceExportPlan{}, err
	}
	return receipt, plan, nil
}

type v4SourcePlanner func(context.Context, kv.V4SourcePrepareCommand, kv.V4SourcePreparation) (kv.V4SourceExportPlan, error)

// CommitV4SourceExportCheckpoint returns only data durably applied by the
// source. The immutable page can be resolved again after a lost response.
func (i *Internal) CommitV4SourceExportCheckpoint(ctx context.Context, cut distribution.MigrationCut, targetWatermark,
	bracket, sequence uint64, admission kv.OperationAdmission,
) (kv.V4SourceExportCheckpoint, error) {
	st, ok := i.store.(v4HistoryStore)
	if !ok {
		return kv.V4SourceExportCheckpoint{}, errors.WithStack(store.ErrNotSupported)
	}
	position := kv.V4SourceExportCheckpoint{Bracket: bracket, Sequence: sequence}
	if _, err := i.submitV4SourcePreparation(ctx, cut, targetWatermark, nil, &position, admission); err != nil {
		return kv.V4SourceExportCheckpoint{}, err
	}
	checkpoint, err := kv.ReadV4SourceExportCheckpoint(ctx, st, cut.JobID, bracket, sequence)
	return checkpoint, errors.WithStack(err)
}

func (i *Internal) submitV4SourcePreparation(ctx context.Context, cut distribution.MigrationCut,
	targetWatermark uint64, plan v4SourcePlanner, position *kv.V4SourceExportCheckpoint, admission kv.OperationAdmission,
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
	return i.advanceV4SourcePreparation(ctx, st, proposer, cut, targetWatermark, plan, position)
}

func (i *Internal) advanceV4SourcePreparation(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer,
	cut distribution.MigrationCut, targetWatermark uint64, plan v4SourcePlanner, position *kv.V4SourceExportCheckpoint,
) (kv.V4SourcePreparation, error) {
	var empty kv.V4SourcePreparation
	cmd, err := i.v4SourcePreparationCommand(ctx, st, cut, targetWatermark)
	if err != nil {
		return empty, err
	}
	progress, err := kv.ReadV4SourcePreparation(ctx, st, cut.JobID)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return empty, errors.WithStack(err)
	}
	if position != nil {
		return i.commitV4SourceCheckpoint(ctx, st, proposer, cmd, progress, position)
	}
	if plan != nil {
		export, err := plan(ctx, cmd, progress)
		if err != nil {
			return empty, err
		}
		cmd.Plan = &export
	}
	if err := i.fillV4SourcePreparation(ctx, &cmd, progress, err == nil); err != nil {
		return empty, err
	}
	return proposeV4SourcePreparation(ctx, proposer, cmd)
}

func (i *Internal) fillV4SourcePreparation(ctx context.Context, cmd *kv.V4SourcePrepareCommand,
	progress kv.V4SourcePreparation, present bool,
) error {
	if cmd.Plan == nil && present && progress.CutEntry.Index == 0 {
		checkpoint, err := kv.ScanV4SourceDrainCheckpoint(ctx, i.store, progress)
		if err != nil {
			return errors.WithStack(err)
		}
		cmd.Checkpoint = checkpoint
	}
	return nil
}

func (i *Internal) v4SourcePreparationCommand(ctx context.Context, st v4HistoryStore, cut distribution.MigrationCut,
	targetWatermark uint64,
) (kv.V4SourcePrepareCommand, error) {
	var empty kv.V4SourcePrepareCommand
	term, err := i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return empty, err
	}
	witness, _, err := i.v4LocalHistoryHold(ctx, st, cut)
	if err != nil {
		return empty, err
	}
	return kv.V4SourcePrepareCommand{Cut: cut, Witness: witness, Term: term, TargetWatermark: targetWatermark, ReserveAbort: true}, nil
}

func (i *Internal) commitV4SourceCheckpoint(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer,
	cmd kv.V4SourcePrepareCommand, progress kv.V4SourcePreparation, position *kv.V4SourceExportCheckpoint,
) (kv.V4SourcePreparation, error) {
	if err := kv.CheckV4SourceExportBinding(cmd.Cut, cmd.TargetWatermark, progress); err != nil {
		return kv.V4SourcePreparation{}, errors.WithStack(err)
	}
	_, err := kv.ReadV4SourceExportCheckpoint(ctx, st, cmd.Cut.JobID, position.Bracket, position.Sequence)
	if err == nil {
		return progress, nil
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return kv.V4SourcePreparation{}, errors.WithStack(err)
	}
	checkpoint, err := kv.PlanV4SourceExportCheckpoint(ctx, i.store, migrationwire.Codec{}, cmd.Cut, progress, position.Bracket, position.Sequence)
	if err != nil {
		return kv.V4SourcePreparation{}, errors.WithStack(err)
	}
	cmd.Export = &checkpoint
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
