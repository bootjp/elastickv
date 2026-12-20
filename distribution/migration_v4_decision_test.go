package distribution

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4DecisionReopen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	catalog := NewCatalogStore(db, WithCatalogRouteDescriptorV2Writes(true))
	source := RouteDescriptor{RouteID: 2, GroupID: 1, State: RouteStateActive, Start: []byte("r")}
	_, err = catalog.Save(ctx, 0, []RouteDescriptor{{RouteID: 1, GroupID: 1, End: source.Start}, source})
	require.NoError(t, err)
	snap, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	m, err := PlanMigrationV4Manifest(source.Start, source.End)
	require.NoError(t, err)
	cut, fence, err := catalog.BuildMigrationFenceAt(ctx, snap.ReadTS, snap.Version, 2, source)
	require.NoError(t, err)
	require.NoError(t, db.ApplyMutations(ctx, fence, nil, snap.ReadTS, snap.ReadTS+1))
	snap, err = catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.True(t, cut.Source.Equal(snap.Routes[1]))
	updateOther := func(snap CatalogSnapshot) CatalogSnapshot {
		t.Helper()
		r := snap.Routes[0]
		r.MinWriteTSExclusive++
		ops, err := catalog.migrationRouteBatch(ctx, snap.ReadTS, snap.Version, snap.Routes[0], r)
		require.NoError(t, err)
		require.NoError(t, db.ApplyMutations(ctx, ops, nil, snap.ReadTS, snap.ReadTS+1))
		updated, err := catalog.Snapshot(ctx)
		require.NoError(t, err)
		return updated
	}
	snap = updateOther(snap)
	reserved, pending, err := catalog.RecoverMigrationAt(ctx, cut.JobID, snap.ReadTS)
	require.NoError(t, err)
	require.Nil(t, pending)
	require.Equal(t, cut, reserved)
	cut.FenceTS, cut.TargetWatermark = 50, 60
	cut.SourcePrepare, cut.TargetPrepare = [32]byte{1}, [32]byte{2}
	d := MigrationDecision{Cut: cut, Manifest: m.Digest()}
	for _, b := range m.Entries() {
		if b.Disposition == MigrationV4Export {
			d.Exports = append(d.Exports, MigrationSeal{BracketID: b.BracketID, Header: sha256.Sum256(binary.BigEndian.AppendUint64([]byte("header"), b.BracketID)), Seal: sha256.Sum256(binary.BigEndian.AppendUint64([]byte("seal"), b.BracketID))})
		}
	}
	_, found, err := catalog.MigrationDecisionAt(ctx, cut.JobID, snap.ReadTS)
	require.NoError(t, err)
	require.False(t, found)
	bad := d
	bad.Exports = d.Exports[1:]
	_, err = catalog.BuildMigrationCommitAt(ctx, snap.ReadTS, bad, bad)
	require.ErrorIs(t, err, ErrMigrationDecision)
	bad = d
	bad.Cut.TargetPrepare[0]++
	_, err = catalog.BuildMigrationCommitAt(ctx, snap.ReadTS, d, bad)
	require.ErrorIs(t, err, ErrMigrationDecision)
	bad = d
	bad.Cut.Source.ParentRouteID++
	_, err = catalog.BuildMigrationCommitAt(ctx, snap.ReadTS, bad, bad)
	require.ErrorIs(t, err, ErrMigrationDecision)
	ops, err := catalog.BuildMigrationCommitAt(ctx, snap.ReadTS, d, d)
	require.NoError(t, err)
	require.NoError(t, db.ApplyMutations(ctx, ops, nil, snap.ReadTS, snap.ReadTS+1))
	require.NoError(t, db.Close())
	db, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	catalog = NewCatalogStore(db, WithCatalogRouteDescriptorV2Writes(true))
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, snap.Version+1, after.Version)
	d.CommitVersion = after.Version
	after = updateOther(after)
	require.True(t, d.Target().Equal(after.Routes[1]))
	require.Equal(t, uint64(60), after.Routes[1].MinWriteTSExclusive)
	recovered, found, err := catalog.MigrationDecisionAt(ctx, cut.JobID, after.ReadTS)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, d, recovered)
	_, committed, err := catalog.RecoverMigrationAt(ctx, cut.JobID, after.ReadTS)
	require.NoError(t, err)
	require.Equal(t, &d, committed)
	retry := d
	retry.CommitVersion = 0
	_, err = catalog.BuildMigrationCommitAt(ctx, after.ReadTS, retry, retry)
	require.ErrorIs(t, err, ErrMigrationDecision)
	_, err = catalog.BuildMigrationAbortAt(ctx, after.ReadTS, cut)
	require.ErrorIs(t, err, ErrMigrationDecision)
	_, next, err := catalog.BuildMigrationFenceAt(ctx, after.ReadTS, after.Version, source.GroupID, d.Target())
	require.ErrorIs(t, err, ErrMigrationPromotedSource)
	require.Empty(t, next)
	_, next, err = catalog.BuildMigrationSplitFenceAt(ctx, after.ReadTS, after.ReadTS+1, after.Version, source.GroupID, d.Target(), []byte("s"))
	require.ErrorIs(t, err, ErrMigrationPromotedSource)
	require.Empty(t, next)
	// Model a superseded persisted route from before the promoted-source guard.
	superseded := d.Target()
	superseded.State = RouteStateWriteFenced
	raw, err := EncodeRouteDescriptorForCatalogWrite(superseded, true)
	require.NoError(t, err)
	require.NoError(t, db.PutAt(ctx, CatalogRouteKey(superseded.RouteID), raw, after.ReadTS+1, 0))
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, after.ReadTS+1)
	require.ErrorIs(t, err, ErrMigrationDecision)
}

func TestMigrationV4AbortSurvivesReopenAndExcludesCommit(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	catalog := NewCatalogStore(db, WithCatalogRouteDescriptorV2Writes(true))
	source := RouteDescriptor{RouteID: 2, GroupID: 1, Start: []byte("r"), State: RouteStateActive}
	routes := []RouteDescriptor{{RouteID: 1, GroupID: 1, End: source.Start}, source}
	_, err = catalog.Save(ctx, 0, routes)
	require.NoError(t, err)
	snap, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	cut, fence, err := catalog.BuildMigrationFenceAt(ctx, snap.ReadTS, snap.Version, 2, source)
	require.NoError(t, err)
	require.NoError(t, db.ApplyMutations(ctx, fence, nil, snap.ReadTS, snap.ReadTS+1))
	before := snap.ReadTS + 1
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, before)
	require.NoError(t, err)
	abort, err := catalog.BuildMigrationAbortAt(ctx, before, cut)
	require.NoError(t, err)
	require.NoError(t, db.ApplyMutations(ctx, abort, nil, before, before+1))
	require.NoError(t, db.Close())
	db, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	catalog = NewCatalogStore(db, WithCatalogRouteDescriptorV2Writes(true))
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, snap.Routes, after.Routes)
	got, found, err := catalog.MigrationAbortAt(ctx, cut.JobID, after.ReadTS)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, MigrationAbort{Cut: cut, Version: after.Version}, got)
	_, _, err = catalog.RecoverMigrationAt(ctx, cut.JobID, after.ReadTS)
	require.ErrorIs(t, err, ErrMigrationAborted)
	_, err = catalog.BuildMigrationCommitAt(ctx, after.ReadTS, MigrationDecision{Cut: cut}, MigrationDecision{Cut: cut})
	require.ErrorIs(t, err, ErrMigrationDecision)
}

func TestProtectedMigrationApplyBudget(t *testing.T) {
	ctx := t.Context()
	st := store.NewMVCCStore()
	catalog := NewCatalogStore(st)
	_, err := catalog.Save(ctx, 0, []RouteDescriptor{{RouteID: 1, GroupID: 1, State: RouteStateActive}})
	require.NoError(t, err)
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.NoError(t, catalog.CheckProtectedMigrationApplyBudget(ctx, snapshot.ReadTS, snapshot.Version, true))
	require.NoError(t, catalog.CheckProtectedMigrationApplyBudget(ctx, snapshot.ReadTS, snapshot.Version, false))

	ts := st.LastCommitTS() + 1
	require.NoError(t, st.PutAt(ctx, CatalogSplitJobHistoryKey(1, 7), []byte("retained history"), ts, 0))
	require.ErrorIs(t, catalog.CheckProtectedMigrationApplyBudget(ctx, ts, snapshot.Version, true), ErrMigrationApplyBudget)
	ts++
	require.NoError(t, st.PutAt(ctx, CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(8), ts, 0))
	require.NoError(t, catalog.CheckProtectedMigrationApplyBudget(ctx, ts, snapshot.Version, true))
	require.ErrorIs(t, catalog.CheckProtectedMigrationApplyBudget(ctx, ts, DefaultCatalogDeltaRetention+2, false), ErrMigrationApplyBudget)
	require.NoError(t, st.PutAt(ctx, CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(math.MaxUint64), ts+1, 0))
	require.ErrorIs(t, catalog.CheckProtectedMigrationApplyBudget(ctx, ts+1, snapshot.Version, true), ErrMigrationApplyBudget)
	require.NoError(t, st.PutAt(ctx, CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(1), ts+2, 0))
	require.NoError(t, st.PutAt(ctx, CatalogNextRouteIDKey(), EncodeCatalogNextRouteID(math.MaxUint64-1), ts+2, 0))
	require.ErrorIs(t, catalog.CheckProtectedMigrationApplyBudget(ctx, ts+2, snapshot.Version, true), ErrMigrationApplyBudget)
}
