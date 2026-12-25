package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// PublishV4Ownership applies a decision resolved from the catalog's applied
// barrier. Each participant publishes only its exact local certificate.
func (i *Internal) PublishV4Ownership(ctx context.Context, decision distribution.MigrationDecision,
	admission kv.OperationAdmission,
) (err error) {
	return i.publishV4Decision(ctx, decision.Cut, kv.V4OwnershipCommand{Decision: decision, ReleaseHistory: true}, admission)
}

// PublishV4Abort resolves the terminal decision at the catalog barrier
// before submitting a participant proposal.
func (i *Internal) PublishV4Abort(ctx context.Context, job uint64,
	resolve func(context.Context, uint64) (distribution.MigrationAbort, error), admission kv.OperationAdmission,
) error {
	if resolve == nil || job == 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	abort, err := resolve(ctx, job)
	if err != nil || abort.Cut.JobID != job {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return i.publishV4Decision(ctx, abort.Cut, kv.V4OwnershipCommand{Abort: &abort}, admission)
}

func (i *Internal) publishV4Decision(ctx context.Context, cut distribution.MigrationCut, command kv.V4OwnershipCommand,
	admission kv.OperationAdmission,
) (err error) {
	meta, ok := i.store.(store.RaftControlMetadataStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	group := i.migrationExportGroupID
	if !ok || !termFenced || admission == nil || (group != cut.Source.GroupID && group != cut.TargetGroup) {
		return errors.WithStack(store.ErrNotSupported)
	}
	owned, finish, err := admission(ctx, group, kv.AdmissionMaintenance)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, finish(err)) }()
	return i.proposeV4Ownership(owned, meta, proposer, command)
}

func (i *Internal) proposeV4Ownership(ctx context.Context, meta store.RaftControlMetadataStore, proposer raftengine.TermFencedProposer,
	command kv.V4OwnershipCommand,
) error {
	term, err := i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return err
	}
	policy, _, err := store.ReadRoutePolicy(ctx, meta)
	if err != nil {
		return errors.WithStack(err)
	}
	witness, err := policy.Witness()
	if err != nil {
		return errors.WithStack(err)
	}
	command.Witness, command.Term = witness, term
	if command.Abort == nil && witness.Group == command.Decision.Cut.TargetGroup {
		floor, err := kv.V4TargetCommitRedisFenceFloor(ctx, meta, command.Decision)
		if err != nil {
			return errors.WithStack(err)
		}
		command.InheritRedisFenceFloor = floor != 0
	}
	if command.InheritRedisFenceFloor {
		ctx, err = i.v4RedisFenceFloorProposal(ctx, term, witness.ConfigurationIndex)
		if err != nil {
			return err
		}
	}
	return submitV4Ownership(ctx, proposer, command)
}

func submitV4Ownership(ctx context.Context, proposer raftengine.TermFencedProposer, command kv.V4OwnershipCommand) error {
	term := command.Term
	raw, err := kv.MarshalV4Ownership(command)
	if err != nil {
		return errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, term, raw)
	if err != nil {
		return errors.WithStack(err)
	}
	if result != nil && result.Response == nil {
		return nil
	}
	if result != nil {
		if verdict, ok := result.Response.(error); ok {
			return errors.WithStack(verdict)
		}
	}
	return errors.WithStack(store.ErrMigrationOwnership)
}
