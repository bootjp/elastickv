package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestVersionedPointReadForwarding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		resp *pb.RawGetResponse
		want store.VersionedValue
		err  error
	}{
		{
			name: "empty live value",
			resp: &pb.RawGetResponse{Exists: true, Version: &pb.RawGetResponse_CommitTs{CommitTs: 7}},
			want: store.VersionedValue{TS: 7},
		},
		{
			name: "explicit missing",
			resp: &pb.RawGetResponse{Version: &pb.RawGetResponse_Missing{Missing: true}},
			err:  store.ErrKeyNotFound,
		},
		{
			name: "old server reports live value",
			resp: &pb.RawGetResponse{Value: []byte("legacy"), Exists: true},
			err:  store.ErrNotSupported,
		},
		{
			name: "old server reports missing",
			resp: &pb.RawGetResponse{},
			err:  store.ErrNotSupported,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeRawKVServer{getResp: tc.resp}
			addr := startRawKVServer(t, fake)
			key := []byte("key")
			const snapshot = uint64(10)
			const routeVersion = uint64(100)
			routed := NewLeaderRoutedStore(store.NewMVCCStore(), &stubLeaderCoordinator{leader: addr})
			t.Cleanup(func() { require.NoError(t, routed.Close()) })
			got, err := routed.GetVersionAtWithReadFence(t.Context(), key, snapshot, 0, routeVersion)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
			checkForwardedVersionRequest(t, fake, 0, snapshot, routeVersion, key)

			engine := distribution.NewEngine()
			require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
				Version: routeVersion,
				Routes:  []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}},
			}))
			group := &ShardGroup{Store: store.NewMVCCStore(), Engine: newStubFollowerEngine(addr)}
			t.Cleanup(func() { require.NoError(t, group.Store.Close()) })
			group.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
			shards := NewShardStore(engine, map[uint64]*ShardGroup{1: group})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })
			got, err = shards.GetVersionAt(t.Context(), key, snapshot)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
			checkForwardedVersionRequest(t, fake, 1, snapshot, routeVersion, key)

			r := NewReadRequest(t.Context(), nil, shards, nil)
			defer r.Close()
			require.True(t, r.MatchesStore(shards))
			require.False(t, r.MatchesStore(group.Store))
			snap, err := r.Historical(r.Context(), snapshot)
			require.NoError(t, err)
			got, err = r.GetVersion(r.Context(), snap, key)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
			checkForwardedVersionRequest(t, fake, 1, snapshot, routeVersion, key)
			got, err = r.GetVersionWithFence(r.Context(), snap, key, 1, routeVersion)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
			checkForwardedVersionRequest(t, fake, 1, snapshot, routeVersion, key)

			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Equal(t, 4, fake.getCalls)
			require.Zero(t, fake.latestCalls)
		})
	}
}

func checkForwardedVersionRequest(t *testing.T, fake *fakeRawKVServer, groupID, snapshot, routeVersion uint64, key []byte) {
	t.Helper()
	fake.mu.Lock()
	defer fake.mu.Unlock()
	req := fake.lastGetReq
	require.True(t, req.GetNeedCommitTs())
	require.Equal(t, groupID, req.GetGroupId())
	require.Equal(t, snapshot, req.GetTs())
	require.Equal(t, routeVersion, req.GetReadRouteVersion())
	require.Equal(t, key, req.GetKey())
}

func TestVersionedPointReadWithStagedVisibilityIsUnsupported(t *testing.T) {
	t.Parallel()
	st, group := newStagedVisibilityShardStore(t)
	group.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("k")
	require.NoError(t, group.Store.PutAt(t.Context(), distribution.MigrationStagedDataKey(9, key), []byte("staged"), 20, 0))

	value, err := st.GetAt(t.Context(), key, 25)
	require.NoError(t, err)
	require.Equal(t, []byte("staged"), value)
	_, err = st.GetVersionAt(t.Context(), key, 25)
	require.ErrorIs(t, err, store.ErrNotSupported)
}

func TestReadRequestShardBinding(t *testing.T) {
	t.Parallel()
	key := []byte("key")
	t.Run("plain", func(t *testing.T) {
		base, r := requestReadFixture(t)
		require.True(t, r.MatchesStore(base))
		require.False(t, r.MatchesStore(base.MVCCStore))
		snap, err := r.Historical(r.Context(), 10)
		require.NoError(t, err)
		_, err = r.GetVersion(r.Context(), snap, key)
		require.ErrorIs(t, err, store.ErrNotSupported)
		_, err = r.GetVersionWithFence(r.Context(), snap, key, 1, 100)
		require.ErrorIs(t, err, store.ErrNotSupported)
	})
	t.Run("wrapped", func(t *testing.T) {
		sh, _ := newStagedVisibilityShardStore(t)
		t.Cleanup(func() { require.NoError(t, sh.Close()) })
		wrapped := &struct{ *ShardStore }{sh}
		r := NewReadRequest(t.Context(), nil, wrapped, nil)
		defer r.Close()
		require.True(t, r.MatchesStore(wrapped))
		require.False(t, r.MatchesStore(sh))
		snap, err := r.Historical(r.Context(), 10)
		require.NoError(t, err)
		_, err = r.GetVersion(r.Context(), snap, key)
		require.ErrorIs(t, err, store.ErrNotSupported)
	})
	t.Run("scope-before-support", func(t *testing.T) {
		_, r := requestReadFixture(t)
		snap, err := r.Historical(r.Context(), 10, key)
		require.NoError(t, err)
		_, err = r.GetVersion(r.Context(), snap, []byte("z"))
		require.ErrorIs(t, err, ErrReadSnapshotKeyScope)
		_, err = r.GetVersionWithFence(r.Context(), snap, key, 1, 100)
		require.ErrorIs(t, err, ErrReadSnapshotKeyScope)
		r.Close()
		_, err = r.GetVersion(r.Context(), snap, key)
		require.ErrorIs(t, err, ErrReadRequestClosed)
	})
	t.Run("typed-nil", func(t *testing.T) {
		var sh *ShardStore
		r := NewReadRequest(t.Context(), nil, sh, nil)
		defer r.Close()
		require.True(t, r.MatchesStore(sh))
		_, err := r.bindTargetSnapshot(r.Context(), "typed nil", 10, nil, nil, true, true)
		require.ErrorIs(t, err, ErrReadSnapshotUnissued)
		_, err = r.LatestStableTargets(r.Context(), "empty", nil)
		require.ErrorIs(t, err, ErrReadSnapshotUnissued)
		_, err = r.LatestTargets(r.Context(), "empty", nil)
		require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
		_, err = r.LatestStableTargets(r.Context(), "group", []ReadFenceTarget{{GroupID: 1}})
		require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
	})
	t.Run("protected-empty", func(t *testing.T) {
		sh, _ := newStagedVisibilityShardStore(t)
		t.Cleanup(func() { require.NoError(t, sh.Close()) })
		sh.WithProtectedSnapshotPrepareDrain(nil)
		r := NewReadRequest(t.Context(), nil, sh, nil)
		defer r.Close()
		_, err := r.LatestStableTargets(r.Context(), "empty", nil)
		require.ErrorIs(t, err, ErrReadSnapshotUnissued)
	})
}

func BenchmarkReadRequestWithShardStore(b *testing.B) {
	st := &ShardStore{}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		r := NewReadRequest(ctx, nil, st, nil)
		r.Close()
	}
}
