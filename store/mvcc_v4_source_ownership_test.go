package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestV4SourceOwnershipCommitsWithParticipantDecision(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := NewPebbleStore(dir)
	require.NoError(t, err)
	st, ok := db.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, st.ApplyRaftEntry(ctx, 8, func(tx context.Context) error {
		budget, err := v4AdmissionBudgetWithCredit(tx, st, true, 0)
		if err != nil {
			return err
		}
		return budget.stage(tx, st)
	}))
	key := []byte("n")
	require.NoError(t, st.PutAt(ctx, key, []byte("history"), 9, 0))
	guard := TargetStagedReadinessState{
		JobID: 7, MigrationJobID: 7, Armed: true, SourceWriteFence: true, SourceReadFence: true,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), ExpectedCutoverVersion: 3,
		MinWriteTSExclusive: 10, RetentionPinTS: 5,
	}
	require.NoError(t, st.ApplyTargetStagedReadinessAt(ctx, guard, 10))
	sibling := guard
	sibling.JobID, sibling.MigrationJobID, sibling.RouteStart, sibling.RouteEnd = 8, 8, []byte("a"), []byte("m")
	require.NoError(t, st.ApplyTargetStagedReadinessAt(ctx, sibling, 11))
	state := MigrationOwnershipState{
		Generation: "0123456789abcdef", JobID: 7, LocalGroupID: 1, OwnerGroupID: 2,
		Role: MigrationNonOwner, CatalogVersion: 3, ConfigurationIndex: 1,
		RouteStart: guard.RouteStart, RouteEnd: guard.RouteEnd, RouteID: 1,
		DescriptorHash: bytes.Repeat([]byte{1}, 32), MinWriteTSExclusive: guard.MinWriteTSExclusive, WriteFloorKnown: true,
	}
	decision := []byte("authenticated catalog COMMIT")
	const applyIndex = 12
	failure := errors.New("failure before the indexed batch commits")
	apply := func(tx context.Context) error {
		if err := StageV4SourceMigrationDecision(tx, st, decision, state); err != nil {
			return err
		}
		return st.ClearMigrationStateWithOwnership(tx, state, applyIndex)
	}
	require.ErrorIs(t, st.ApplyRaftEntry(ctx, applyIndex, func(tx context.Context) error {
		return st.ClearMigrationStateWithOwnership(tx, state, applyIndex)
	}), ErrMigrationOwnership)
	require.ErrorIs(t, st.ApplyRaftEntry(ctx, applyIndex, func(tx context.Context) error {
		require.NoError(t, StageParticipantDecision(tx, st, state.JobID, decision))
		return st.ClearMigrationStateWithOwnership(tx, state, applyIndex)
	}), ErrMigrationOwnership)
	require.ErrorIs(t, st.ApplyRaftEntry(ctx, applyIndex, func(tx context.Context) error {
		require.NoError(t, StageV4SourceMigrationDecision(tx, st, decision, state))
		wrong := state
		wrong.OwnerGroupID++
		return st.ClearMigrationStateWithOwnership(tx, wrong, applyIndex)
	}), ErrMigrationOwnership)
	require.ErrorIs(t, st.ApplyRaftEntry(ctx, applyIndex, func(tx context.Context) error {
		require.NoError(t, apply(tx))
		view, err := st.MigrationServingState(tx)
		require.NoError(t, err)
		require.Len(t, view.Ownership, 1)
		require.Equal(t, []TargetStagedReadinessState{sibling}, view.Readiness)
		admission, err := st.MigrationServingAdmissionState(tx)
		require.NoError(t, err)
		require.Equal(t, view, admission)
		return failure
	}), failure)
	_, err = ParticipantDecision(ctx, st, state.JobID)
	require.ErrorIs(t, err, ErrKeyNotFound)
	view, err := st.MigrationServingState(ctx)
	require.NoError(t, err)
	require.Empty(t, view.Ownership)
	require.Len(t, view.Readiness, 2)

	require.NoError(t, st.ApplyRaftEntry(ctx, applyIndex, apply))
	require.NoError(t, st.ApplyRaftEntry(ctx, applyIndex, apply))
	require.NoError(t, db.Close())
	db, err = NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	st, ok = db.(*pebbleStore)
	require.True(t, ok)
	record, err := ParticipantDecision(ctx, st, state.JobID)
	require.NoError(t, err)
	require.Equal(t, decision, record)
	view, err = st.MigrationServingState(ctx)
	require.NoError(t, err)
	require.Len(t, view.Ownership, 1)
	require.Equal(t, MigrationNonOwner, view.Ownership[0].Role)
	require.Len(t, view.Ownership[0].Receipts, 1)
	require.Equal(t, []TargetStagedReadinessState{sibling}, view.Readiness)
	raw, err := st.GetAt(ctx, key, 10)
	require.NoError(t, err)
	require.Equal(t, []byte("history"), raw)
}
