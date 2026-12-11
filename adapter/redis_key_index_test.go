package adapter

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type redisIndexTestEngine struct {
	raftengine.Engine
	term      atomic.Uint64
	readFence func(context.Context) error
}

func (e *redisIndexTestEngine) State() raftengine.State            { return raftengine.StateLeader }
func (e *redisIndexTestEngine) VerifyLeader(context.Context) error { return nil }
func (e *redisIndexTestEngine) LinearizableRead(ctx context.Context) (uint64, error) {
	if e.readFence != nil {
		return 1, e.readFence(ctx)
	}
	return 1, nil
}
func (e *redisIndexTestEngine) Status() raftengine.Status {
	return raftengine.Status{State: raftengine.StateLeader, Term: e.term.Load(), ConfigurationIndex: 1, AppliedIndex: 1}
}

func newRedisKeyIndexTestServer(t *testing.T, options ...RedisServerOption) (*RedisServer, store.MVCCStore, *redisIndexTestEngine) {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir(), store.WithRedisKeyIndex())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := &redisIndexTestEngine{}
	engine.term.Store(1)
	routes := distribution.NewEngineWithDefaultRoute()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}},
	}))
	shards := kv.NewShardStore(routes, map[uint64]*kv.ShardGroup{1: {Engine: engine, Store: st}})
	r := NewRedisServer(nil, "", shards, newLocalAdapterCoordinator(st), nil, nil, append(options, WithRedisKeyIndex())...)
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	return r, st, engine
}

func TestRedisKeyIndexBackfillAndScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, st, engine := newRedisKeyIndexTestServer(t)
	expired := time.Now().Add(-time.Hour)
	listMeta, err := store.MarshalListMeta(store.ListMeta{Len: 1})
	require.NoError(t, err)
	streamMeta, err := store.MarshalStreamMeta(store.StreamMeta{})
	require.NoError(t, err)

	// PutAt models data written before the Raft projection was available.
	for i, row := range []struct{ key, value []byte }{
		{[]byte("a"), []byte("legacy")},
		{redisStrKey([]byte("a\x00next")), encodeRedisStr([]byte("current"), nil)},
		{redisStrKey([]byte("expired")), encodeRedisStr([]byte("past"), &expired)},
		{store.ListMetaKey([]byte("list")), listMeta},
		{store.ListItemKey([]byte("list"), 0), []byte("item")},
		{store.StreamMetaKey([]byte("stream")), streamMeta},
		{store.HashFieldKey([]byte("wide"), []byte("field")), []byte("value")},
		{redisHashKey([]byte("legacy-hash")), []byte("legacy")},
	} {
		require.NoError(t, st.PutAt(ctx, row.key, row.value, uint64(i+2), 0))
	}

	view, ok := r.redisIndexView()
	require.True(t, ok)
	require.NoError(t, r.buildRedisKeyIndex(ctx, view))
	require.NotNil(t, r.coveredRedisIndex())
	want := [][]byte{[]byte("a"), []byte("a\x00next"), []byte("legacy-hash"), []byte("list"), []byte("stream"), []byte("wide")}
	got, err := r.keysWithIndex(ctx, []byte("*"))
	require.NoError(t, err)
	require.Equal(t, want, got)

	// Apply a new name and delete an old bare key after the cutover.
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{
		{Op: store.OpTypePut, Key: []byte("fresh"), Value: []byte("value")},
		{Op: store.OpTypeDelete, Key: []byte("a")},
	}, nil, 20, 20, 11))
	got, err = r.keysWithIndex(ctx, []byte("*"))
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("a\x00next"), []byte("fresh"), []byte("legacy-hash"), []byte("list"), []byte("stream"), []byte("wide")}, got)

	// LPOP can leave the list's metadata visible after the last item.
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{
		{Op: store.OpTypeDelete, Key: store.ListItemKey([]byte("list"), 0)},
	}, nil, 21, 21, 12))
	got, err = r.keysWithIndex(ctx, []byte("*"))
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("a\x00next"), []byte("fresh"), []byte("legacy-hash"), []byte("stream"), []byte("wide")}, got)

	pattern := []byte("*resh")
	page, next, err := r.scanRedisIndex(ctx, r.coveredRedisIndex(), 0, pattern, 1)
	require.NoError(t, err)
	require.Empty(t, page, "filtered candidates still use the page budget")
	require.NotZero(t, next)
	var matched [][]byte
	for pages := 0; next != 0; pages++ {
		require.Less(t, pages, 12)
		page, next, err = r.scanRedisIndex(ctx, r.coveredRedisIndex(), next, pattern, 1)
		require.NoError(t, err)
		matched = append(matched, page...)
	}
	require.Equal(t, [][]byte{[]byte("fresh")}, matched)

	_, cursor, err := r.scanRedisIndex(ctx, r.coveredRedisIndex(), 0, []byte("*"), 1)
	require.NoError(t, err)
	require.NotZero(t, cursor)
	engine.term.Store(2)
	require.Nil(t, r.coveredRedisIndex())
	_, _, err = r.scanRedisIndex(ctx, r.coveredRedisIndex(), cursor, []byte("*"), 1)
	require.ErrorIs(t, err, errRedisIndexCursor)
	got, err = r.keysWithIndex(ctx, []byte("*"))
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("a\x00next"), []byte("fresh"), []byte("legacy-hash"), []byte("stream"), []byte("wide")}, got)
}

func TestRedisKeyIndexBuildPublishesAfterAdmissionFinishes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var owner *redisTestOwnership
	r, st, engine := newRedisKeyIndexTestServer(t, WithRedisRequestAdmission(func(ctx context.Context) (RequestOwnership, error) {
		owner.ctx = context.WithValue(ctx, redisOwnershipTestKey{}, owner)
		return owner, nil
	}))
	require.NoError(t, st.PutAt(ctx, []byte("legacy"), []byte("v"), 2, 0))
	engine.readFence = func(ctx context.Context) error {
		if ctx.Value(redisOwnershipTestKey{}) != owner || ctx.Value(redisOwnedRequestKey{}) == nil {
			return errRedisAdmission
		}
		require.Zero(t, owner.finishes)
		require.Zero(t, owner.joins)
		return nil
	}
	view, ok := r.redisIndexView()
	require.True(t, ok)
	owner = &redisTestOwnership{onFinish: func() {
		require.Nil(t, r.coveredRedisIndex())
		owner.revoked.Store(true)
	}}
	require.ErrorIs(t, r.buildRedisKeyIndex(ctx, view), errRedisAdmission)
	require.Equal(t, 1, owner.finishes)
	require.Equal(t, 1, owner.joins)
	require.Nil(t, r.coveredRedisIndex())

	owner = &redisTestOwnership{onFinish: func() { require.Nil(t, r.coveredRedisIndex()) }}
	require.NoError(t, r.buildRedisKeyIndex(ctx, view))
	require.Equal(t, 1, owner.finishes)
	require.Equal(t, 1, owner.joins)
	require.NotNil(t, r.coveredRedisIndex())
}
