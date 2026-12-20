package adapter

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// PrepareV4MigrationTarget submits a plan obtained at the protected catalog
// and source barriers. The target leader supplies its own term and witness.
func (i *Internal) PrepareV4MigrationTarget(ctx context.Context, c kv.V4TargetPrepareCommand, admission kv.OperationAdmission) (
	receipt kv.V4TargetPreparation, err error,
) {
	st, ok := i.store.(v4HistoryStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	if !ok || !termFenced || admission == nil || c.Cut.TargetGroup != i.migrationExportGroupID {
		return receipt, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, c.Cut.TargetGroup, kv.AdmissionMaintenance)
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			err = errors.Join(err, finishErr)
			receipt = kv.V4TargetPreparation{}
		}
	}()
	c.Term, err = i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return receipt, err
	}
	c.Witness, _, err = i.v4LocalHistoryHold(ctx, st, c.Cut)
	if err != nil {
		return receipt, err
	}
	return proposeV4TargetPreparation(ctx, proposer, c)
}

func proposeV4TargetPreparation(ctx context.Context, proposer raftengine.TermFencedProposer,
	c kv.V4TargetPrepareCommand,
) (kv.V4TargetPreparation, error) {
	var empty kv.V4TargetPreparation
	raw, err := kv.MarshalV4TargetPrepare(c)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, c.Term, raw)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	if result == nil {
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
	switch response := result.Response.(type) {
	case kv.V4TargetPreparation:
		return response, nil
	case error:
		return empty, errors.WithStack(response)
	default:
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
}
