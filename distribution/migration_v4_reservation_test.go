package distribution

import (
	"math"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func v4ReservationFixture(t *testing.T) (*CatalogStore, V4ReservationRequest, []byte) {
	t.Helper()
	db := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	c := NewCatalogStore(db)
	ctx := t.Context()
	_, err := c.Save(ctx, 0, []RouteDescriptor{{RouteID: 3, GroupID: 1}})
	require.NoError(t, err)
	snap, err := c.Snapshot(ctx)
	require.NoError(t, err)
	req := V4ReservationRequest{ReadTS: snap.ReadTS, CatalogVersion: snap.Version,
		SourceRouteID: 3, TargetGroupID: 2, SplitKey: []byte("m"), Attempt: [32]byte{3},
		Groups: []V4ActivationGroup{{Group: 1, Cluster: [16]byte{1}}, {Group: 2, Cluster: [16]byte{2}}}}
	fence, held, err := c.V4ActivationFenceValue(ctx, snap, req.Groups)
	require.NoError(t, err)
	require.False(t, held)
	return c, req, fence
}

func TestPlanV4ReservationFirstJob(t *testing.T) {
	c, req, fence := v4ReservationFixture(t)
	ctx := t.Context()
	_, err := c.PlanV4Reservation(ctx, req)
	require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
	put := func(key, value []byte) {
		req.ReadTS++
		require.NoError(t, c.store.PutAt(ctx, key, value, req.ReadTS, 0))
	}
	put(CatalogV4ActivationFenceKey(), fence)
	_, err = c.PlanV4Reservation(ctx, req)
	require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
	put(CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(math.MaxUint64))
	plan, err := c.PlanV4Reservation(ctx, req)
	require.NoError(t, err)
	require.Equal(t, req.ReadTS, c.store.LastCommitTS())
	require.Equal(t, req.ReadTS, plan.ReadTS)
	require.Equal(t, CatalogSplitJobKey(1), plan.Key)
	require.ElementsMatch(t, [][]byte{CatalogVersionKey(), CatalogNextSplitJobIDKey(), CatalogV4ActivationFenceKey(),
		CatalogRouteKey(3), CatalogSplitJobKey(1), CatalogV4PrepareKey(1), CatalogV4ReadyKey(1)}, plan.ReadKeys)
	_, err = c.store.GetAt(ctx, plan.Key, plan.ReadTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	job, err := DecodeSplitJob(plan.Value)
	require.NoError(t, err)
	require.True(t, SplitJobsEquivalent(plan.Job, job))
	require.Equal(t, req.Attempt, job.V4Attempt)
	require.Equal(t, SplitJobPhasePlanned, job.Phase)
	require.False(t, job.PostFenceDrainCompleted)
	put(plan.Key, plan.Value)
	require.ErrorIs(t, c.CheckLegacySplitAt(ctx, job, req.ReadTS), ErrCatalogSplitJobConflict)
	_, err = c.ReadV4PrepareCutAt(ctx, job.JobID, req.ReadTS)
	require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
	_, err = c.PlanV4Reservation(ctx, req)
	require.ErrorIs(t, err, ErrCatalogSplitJobConflict)
	next, err := c.nextSplitJobIDAt(ctx, req.ReadTS)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), next)
}

func TestPlanV4ReservationRejectsIncompatibleState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*V4ReservationRequest)
		orphan []byte
	}{
		{name: "legacy attempt", change: func(r *V4ReservationRequest) { r.Attempt = [32]byte{} }},
		{name: "changed fleet", change: func(r *V4ReservationRequest) { r.Groups[1].Cluster[0]++ }},
		{name: "old version", change: func(r *V4ReservationRequest) { r.CatalogVersion-- }},
		{name: "missing source", change: func(r *V4ReservationRequest) { r.SourceRouteID++ }},
		{name: "same group", change: func(r *V4ReservationRequest) { r.TargetGroupID = 1 }},
		{name: "unknown target", change: func(r *V4ReservationRequest) { r.TargetGroupID++ }},
		{name: "empty split", change: func(r *V4ReservationRequest) { r.SplitKey = nil }},
		{name: "orphan prepare", orphan: CatalogV4PrepareKey(1)},
		{name: "orphan ready", orphan: CatalogV4ReadyKey(1)},
		{name: "legacy live job", orphan: CatalogSplitJobKey(7)},
		{name: "legacy history", orphan: CatalogSplitJobHistoryKey(1, 7)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, req, fence := v4ReservationFixture(t)
			ctx := t.Context()
			require.NoError(t, c.store.PutAt(ctx, CatalogV4ActivationFenceKey(), fence, req.ReadTS+1, 0))
			req.ReadTS += 2
			require.NoError(t, c.store.PutAt(ctx, CatalogNextSplitJobIDKey(), EncodeCatalogNextSplitJobID(math.MaxUint64), req.ReadTS, 0))
			if tc.change != nil {
				tc.change(&req)
			}
			if tc.orphan != nil {
				req.ReadTS++
				require.NoError(t, c.store.PutAt(ctx, tc.orphan, []byte("occupied"), req.ReadTS, 0))
			}
			plan, err := c.PlanV4Reservation(ctx, req)
			require.Error(t, err)
			require.Zero(t, plan)
		})
	}
}
