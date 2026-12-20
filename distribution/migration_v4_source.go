package distribution

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type migrationSourceCommitStore interface {
	store.RaftControlMetadataStore
	store.MigrationOwnershipStore
}

// StageSourceNonOwnership is the local publication step of an authenticated
// COMMIT. The protected caller must first verify the catalog decision against
// the source's applied PREPARE receipt. A standalone decision cannot clear a
// source guard or install a new owner.
func (d MigrationDecision) StageSourceNonOwnership(ctx context.Context, st migrationSourceCommitStore, state store.MigrationOwnershipState, index uint64) error {
	if d.CommitVersion <= d.Cut.Version {
		return ErrMigrationDecision
	}
	if err := verifySourceDecisionPolicy(ctx, st, state, index); err != nil {
		return err
	}
	target := d.Target()
	digest, err := OwnershipPartitionDescriptorHash(target)
	if err != nil || !d.matchesSourceNonOwnership(state, target, digest) {
		return errors.Join(ErrMigrationDecision, err)
	}
	raw, err := d.encode()
	if err != nil {
		return err
	}
	if err := store.StageV4SourceMigrationDecision(ctx, st, raw, state); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(st.ClearMigrationStateWithOwnership(ctx, state, index))
}

// StageTargetOwnership publishes a verified, sealed generation. The caller
// has already verified each decision bracket at the target's applied state.
func (d MigrationDecision) StageTargetOwnership(ctx context.Context, st migrationSourceCommitStore, state store.MigrationOwnershipState, index uint64) error {
	if d.CommitVersion <= d.Cut.Version {
		return ErrMigrationDecision
	}
	if err := verifySourceDecisionPolicy(ctx, st, state, index); err != nil {
		return err
	}
	target := d.Target()
	digest, err := OwnershipPartitionDescriptorHash(target)
	if err != nil || !d.matchesTargetOwnership(state, target, digest) {
		return errors.Join(ErrMigrationDecision, err)
	}
	raw, err := d.encode()
	if err != nil {
		return err
	}
	if err := store.StageV4TargetMigrationDecision(ctx, st, raw, state); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(st.ClearMigrationStateWithOwnership(ctx, state, index))
}

func (d MigrationDecision) matchesTargetOwnership(state store.MigrationOwnershipState, target RouteDescriptor, digest []byte) bool {
	return state.JobID == d.Cut.JobID && state.CatalogVersion == d.CommitVersion &&
		state.Role == store.MigrationOwner && !state.Staged &&
		state.LocalGroupID == target.GroupID && state.OwnerGroupID == target.GroupID &&
		sourceNonOwnershipMatchesRoute(state, target, digest)
}

func (d MigrationDecision) matchesSourceNonOwnership(state store.MigrationOwnershipState, target RouteDescriptor, digest []byte) bool {
	return state.JobID == d.Cut.JobID && state.CatalogVersion == d.CommitVersion &&
		state.Role == store.MigrationNonOwner && !state.Staged &&
		state.LocalGroupID == d.Cut.Source.GroupID && state.OwnerGroupID == target.GroupID &&
		sourceNonOwnershipMatchesRoute(state, target, digest)
}

func sourceNonOwnershipMatchesRoute(state store.MigrationOwnershipState, target RouteDescriptor, digest []byte) bool {
	return state.RouteID == target.RouteID && state.ParentRouteID == target.ParentRouteID &&
		state.MinWriteTSExclusive == target.MinWriteTSExclusive && bytes.Equal(state.DescriptorHash, digest) &&
		bytes.Equal(state.RouteStart, target.Start) && bytes.Equal(state.RouteEnd, target.End)
}

func verifySourceDecisionPolicy(ctx context.Context, st store.RaftControlMetadataStore, state store.MigrationOwnershipState, index uint64) error {
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if err != nil || policy.Identity.Group != state.LocalGroupID || policy.Configuration.Index != state.ConfigurationIndex ||
		policy.Reservation != nil || index <= activation {
		return errors.Join(ErrMigrationDecision, err)
	}
	return nil
}
