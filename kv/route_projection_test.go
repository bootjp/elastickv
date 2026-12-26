package kv

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func projectionTestEngine(t *testing.T) *distribution.Engine {
	t.Helper()
	e := distribution.NewEngine()
	require.NoError(t, e.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 7,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: []byte("t"), GroupID: 2, State: distribution.RouteStateActive},
			{RouteID: 3, Start: []byte("t"), GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	return e
}

func TestRouteProjectionCatalog(t *testing.T) {
	t.Parallel()
	engine := projectionTestEngine(t)
	s := NewShardStore(engine, nil)
	groups := func(routes []distribution.Route) []uint64 {
		ids := make([]uint64, len(routes))
		for i, r := range routes {
			ids[i] = r.GroupID
		}
		return ids
	}
	key := []byte("p")
	field := store.HashFieldKey(key, []byte("f"))
	point, version := s.pointReadRoutesWithVersion(field)
	require.Equal(t, engine.Version(), version)
	require.Equal(t, []uint64{2, 1}, groups(point))
	for _, tc := range []struct {
		name       string
		start, end []byte
		clamp      bool
		want       []uint64
	}{
		{"opaque", []byte("k"), []byte("z"), true, []uint64{1, 2, 1}},
		{"wide", store.HashFieldScanPrefix(key), store.PrefixScanEnd(store.HashFieldScanPrefix(key)), false, []uint64{2, 1}},
		{"list", store.ListMetaDeltaScanPrefix(key), store.PrefixScanEnd(store.ListMetaDeltaScanPrefix(key)), false, []uint64{2}},
		{"legacy list", []byte(store.LegacyListMetaDeltaPrefix), store.PrefixScanEnd([]byte(store.LegacyListMetaDeltaPrefix)), false, []uint64{1, 2, 1}},
	} {
		routes, clamp, v := s.routesForScanWithVersion(tc.start, tc.end)
		require.Equal(t, tc.want, groups(routes), tc.name)
		require.Equal(t, tc.clamp, clamp, tc.name)
		require.Equal(t, engine.Version(), v, tc.name)
	}
	require.Equal(t, []uint64{2}, groups(s.routesForPrefixWrite(store.ListMetaDeltaScanPrefix(key))))
	require.Equal(t, []uint64{1, 2, 1}, groups(s.routesForPrefixWrite([]byte(store.ListItemPrefix))))
}

func TestRouteProjectionLegacyPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	engine := projectionTestEngine(t)
	groups := map[uint64]*ShardGroup{1: {Store: store.NewMVCCStore()}, 2: {Store: store.NewMVCCStore()}}
	for _, g := range groups {
		t.Cleanup(func() { require.NoError(t, g.Store.Close()) })
	}
	s := NewShardStore(engine, groups)
	owners := []uint64{1, 2, 1}
	var keys [][]byte
	for i, user := range []string{"a", "p", "z"} {
		k := store.LegacyListMetaDeltaKey([]byte(user), 10, 1)
		keys = append(keys, k)
		require.NoError(t, groups[owners[i]].Store.PutAt(ctx, k, store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1}), 1, 0))
	}
	for _, reverse := range []bool{false, true} {
		start := []byte(store.LegacyListMetaDeltaPrefix)
		end := store.PrefixScanEnd(start)
		scan := s.ScanAt
		if reverse {
			scan = s.ReverseScanAt
		}
		for i := range keys {
			j := i
			if reverse {
				j = len(keys) - 1 - i
			}
			rows, err := scan(ctx, start, end, 1, 20)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, keys[j], rows[0].Key)
			require.Equal(t, owners[j], rows[0].RouteGroupID)
			if reverse {
				end = rows[0].Key
			} else {
				start = nextScanCursor(rows[0].Key)
			}
		}
		rows, err := scan(ctx, start, end, 1, 20)
		require.NoError(t, err)
		require.Empty(t, rows)
	}
}

func TestRouteProjectionMissingOwner(t *testing.T) {
	t.Parallel()
	// The raw prefixes are present, but the logical owner is missing.
	e := distribution.NewEngine()
	e.UpdateRoute(nil, []byte("m"), 1)
	s := NewShardStore(e, nil)
	key := []byte("p")
	routes, _ := s.pointReadRoutesWithVersion(store.HashFieldKey(key, []byte("field")))
	require.Empty(t, routes)
	start := store.ListMetaDeltaScanPrefix(key)
	routes, clamp, _ := s.routesForScanWithVersion(start, store.PrefixScanEnd(start))
	require.Empty(t, routes)
	require.False(t, clamp)
	require.Empty(t, s.routesForPrefixWrite(start))
}

func TestRouteProjectionForwardedLegacyDelta(t *testing.T) {
	t.Parallel()
	user := []byte("p")
	key := store.LegacyListMetaDeltaKey(user, 10, 1)
	value := store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})
	remote := &fakeRawKVServer{scanResp: &pb.RawScanAtResponse{Kv: []*pb.RawKVPair{{Key: key, Value: value}}}}
	addr := startRawKVServer(t, remote)
	s := NewShardStore(projectionTestEngine(t), map[uint64]*ShardGroup{
		1: {Store: store.NewMVCCStore()},
		2: {Store: store.NewMVCCStore(), Engine: newStubFollowerEngine(addr)},
	})
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	start := store.LegacyListMetaDeltaScanPrefix(user)
	end := store.PrefixScanEnd(start)
	for i, reverse := range []bool{false, true} {
		scan := s.ScanAt
		if reverse {
			scan = s.ReverseScanAt
		}
		rows, err := scan(t.Context(), start, end, 1, 20)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, key, rows[0].Key)
		require.Equal(t, uint64(2), rows[0].RouteGroupID)
		remote.mu.Lock()
		calls, req := remote.scanCalls, remote.lastScanReq
		remote.mu.Unlock()
		require.Equal(t, i+1, calls)
		require.NotNil(t, req)
		require.Equal(t, uint64(2), req.GetGroupId())
		require.Equal(t, uint64(7), req.GetReadRouteVersion())
		require.Equal(t, reverse, req.GetReverse())
		require.Equal(t, start, req.GetStartKey())
		require.Equal(t, end, req.GetEndKey())
		require.Equal(t, int64(1), req.GetLimit())
	}
}
