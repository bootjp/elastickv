package distribution

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4SplitReservesFencedChildAtomically(t *testing.T) {
	ctx := t.Context()
	db, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	catalog := NewCatalogStore(db, WithCatalogRouteDescriptorV2Writes(true))
	parent := RouteDescriptor{RouteID: 1, GroupID: 1, State: RouteStateActive}
	_, err = catalog.Save(ctx, 0, []RouteDescriptor{parent})
	require.NoError(t, err)
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	split := []byte("r")
	ts := before.ReadTS + 1
	cut, ops, err := catalog.BuildMigrationSplitFenceAt(ctx, before.ReadTS, ts, before.Version, 2, parent, split)
	require.NoError(t, err)
	require.Equal(t, uint64(2), cut.TargetGroup)
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, before.ReadTS)
	require.ErrorIs(t, err, ErrMigrationDecision)
	require.NoError(t, db.ApplyMutations(ctx, ops, nil, before.ReadTS, ts))

	fenced, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, cut.Version, fenced.Version)
	require.Len(t, fenced.Routes, 2)
	left, right := fenced.Routes[0], fenced.Routes[1]
	require.Equal(t, parent.RouteID, left.ParentRouteID)
	require.Equal(t, parent.GroupID, left.GroupID)
	require.Equal(t, split, left.End)
	require.Equal(t, ts, left.SplitAtHLC)
	require.Equal(t, RouteStateActive, left.State)
	require.True(t, right.Equal(cut.Source))
	require.Equal(t, RouteStateWriteFenced, right.State)
	require.Equal(t, parent.RouteID, right.ParentRouteID)

	reserved, decision, err := catalog.RecoverMigrationAt(ctx, cut.JobID, ts)
	require.NoError(t, err)
	require.Equal(t, cut, reserved)
	require.Nil(t, decision)
	_, _, err = catalog.BuildMigrationSplitFenceAt(ctx, ts, ts+1, fenced.Version, 2, parent, split)
	require.ErrorIs(t, err, ErrMigrationDecision)

	abort, err := catalog.BuildMigrationAbortAt(ctx, ts, cut)
	require.NoError(t, err)
	require.NoError(t, db.ApplyMutations(ctx, abort, nil, ts, ts+1))
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	right.State = RouteStateActive
	require.Equal(t, []RouteDescriptor{left, right}, after.Routes)
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, after.ReadTS)
	require.ErrorIs(t, err, ErrMigrationAborted)
}
