package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
)

type v4ParticipantOwnershipClear struct {
	job        uint64
	ownership  []MigrationOwnershipState
	partitions MigrationOwnershipPartitionState
}

// StageV4SourceMigrationDecision binds a verified participant decision to the
// exact non-owner certificate its authenticated apply handler will install.
func StageV4SourceMigrationDecision(ctx context.Context, st RaftControlMetadataStore, raw []byte, state MigrationOwnershipState) error {
	return stageV4ParticipantMigrationDecision(ctx, st, raw, state, MigrationNonOwner)
}

// StageV4TargetMigrationDecision grants clearance for an exact target
// certificate after the authenticated caller verifies every sealed generation.
func StageV4TargetMigrationDecision(ctx context.Context, st RaftControlMetadataStore, raw []byte, state MigrationOwnershipState) error {
	return stageV4ParticipantMigrationDecision(ctx, st, raw, state, MigrationOwner)
}

func stageV4ParticipantMigrationDecision(ctx context.Context, st RaftControlMetadataStore, raw []byte,
	state MigrationOwnershipState, role MigrationOwnershipRole,
) error {
	scope, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok {
		return ErrRaftControlScopeRequired
	}
	state.AppliedIndex = scope.appliedIndex
	if scope.v4ParticipantDecision != nil || state.Role != role || !validMigrationOwnership(state) {
		return scope.fail(ErrMigrationOwnership)
	}
	if err := StageParticipantDecision(ctx, st, state.JobID, raw); err != nil {
		return scope.fail(err)
	}
	expected := cloneMigrationOwnership([]MigrationOwnershipState{state})[0]
	scope.v4ParticipantDecision = &expected
	return nil
}

func v4ParticipantDecisionMatches(expected *MigrationOwnershipState, state MigrationOwnershipState) bool {
	return expected != nil && sameMigrationOwnershipDescriptor(*expected, state) &&
		state.CatalogVersion == expected.CatalogVersion && state.ConfigurationIndex == expected.ConfigurationIndex &&
		state.Staged == expected.Staged && bytes.Equal(state.DescriptorHash, expected.DescriptorHash)
}

// The caller stages an authenticated catalog COMMIT in the same entry
// before retiring readiness. The exact certificate controls visibility;
// retirement does not delete either participant's version rows.
func (s *pebbleStore) stageV4ParticipantOwnershipClear(ctx context.Context, scope *raftEntryScope, state MigrationOwnershipState, index uint64) error {
	if !scope.activeV4Scope() || !v4ParticipantDecisionMatches(scope.v4ParticipantDecision, state) ||
		scope.v4ParticipantOwnership != nil || len(scope.readiness) != 0 {
		return scope.fail(ErrMigrationOwnership)
	}
	if err := scope.checkDataIndex(index); err != nil {
		return err
	}
	state.AppliedIndex = index
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	clear, err := s.planV4ParticipantOwnershipClear(ctx, state)
	if err != nil {
		return scope.fail(err)
	}
	if _, err := s.stageOwnershipClearMetadata(scope.batch, clear.job, index, clear.ownership, clear.partitions); err != nil {
		return scope.fail(err)
	}
	scope.v4ParticipantOwnership = &clear
	scope.forceSync = true
	scope.touched = true
	return nil
}

func (s *pebbleStore) planV4ParticipantOwnershipClear(ctx context.Context, state MigrationOwnershipState) (v4ParticipantOwnershipClear, error) {
	old, err := s.readMigrationOwnership()
	if err != nil {
		return v4ParticipantOwnershipClear{}, err
	}
	partitions, err := s.readMigrationOwnershipPartitions()
	if err != nil {
		return v4ParticipantOwnershipClear{}, err
	}
	if err := s.verifyV4ParticipantFence(state, old); err != nil {
		return v4ParticipantOwnershipClear{}, err
	}
	updated, err := replaceMigrationOwnership(old, state, MigrationOwnershipClear)
	if err != nil {
		return v4ParticipantOwnershipClear{}, err
	}
	if !partitionJobReplay(partitions, old, state, MigrationOwnershipClear) {
		partitions, err = s.syncPartitionJobLocked(ctx, partitions, old, updated, state, MigrationOwnershipClear, state.AppliedIndex)
		if err != nil {
			return v4ParticipantOwnershipClear{}, err
		}
	}
	return v4ParticipantOwnershipClear{job: state.JobID, ownership: updated, partitions: partitions}, nil
}

func (s *pebbleStore) verifyV4ParticipantFence(state MigrationOwnershipState, prior []MigrationOwnershipState) error {
	for _, old := range prior {
		if old.JobID == state.JobID && old.Role == state.Role && sameMigrationOwnershipDescriptor(old, state) {
			return nil // Replacement still requires the exact immutable receipt.
		}
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	for _, guard := range s.migrationReadinessCache {
		if ownershipGuardMatchesRange(state, guard) &&
			(ownershipSourceRemovalMatches(state, guard) || ownershipPromotedTargetMatches(state, guard)) {
			return nil
		}
	}
	return ErrMigrationOwnership
}
