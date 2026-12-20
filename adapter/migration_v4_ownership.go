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
	meta, ok := i.store.(store.RaftControlMetadataStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	group := i.migrationExportGroupID
	if !ok || !termFenced || admission == nil || (group != decision.Cut.Source.GroupID && group != decision.Cut.TargetGroup) {
		return errors.WithStack(store.ErrNotSupported)
	}
	owned, finish, err := admission(ctx, group, kv.AdmissionMaintenance)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, finish(err)) }()
	return i.proposeV4Ownership(owned, meta, proposer, decision)
}

func (i *Internal) proposeV4Ownership(ctx context.Context, meta store.RaftControlMetadataStore, proposer raftengine.TermFencedProposer,
	decision distribution.MigrationDecision,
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
	raw, err := kv.MarshalV4Ownership(kv.V4OwnershipCommand{Decision: decision, Witness: witness, Term: term})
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
