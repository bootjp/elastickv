package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRedisFenceGCFSMRemembersFilteredLargeCandidate(t *testing.T) {
	opened, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, opened.Close()) })
	st, ok := opened.(interface {
		store.MVCCStore
		store.RaftEntryApplier
		store.RedisFenceGCStateReader
		StageRedisFenceGC(context.Context, store.RedisFenceGCBatch) (store.RedisFenceGCProgress, error)
		PlanRedisFenceGC(context.Context, []byte, bool) (store.RedisFenceGCPage, error)
		SetMinRetainedTS(uint64)
	})
	require.True(t, ok)
	prefix := []byte("!redis|txn-wide-hash|")
	filtered := append(bytes.Clone(prefix), bytes.Repeat([]byte{'b'}, store.MaxRedisFenceGCBatchBytes-len(prefix))...)
	owned := append(bytes.Clone(prefix), 'z')
	filteredRoute, ownedRoute := routeOwnershipKey(filtered), routeOwnershipKey(owned)
	require.Less(t, bytes.Compare(filteredRoute, ownedRoute), 0)
	_, err = distribution.NewCatalogStore(st).Save(t.Context(), 0, []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, End: filteredRoute, State: distribution.RouteStateActive},
		{RouteID: 2, GroupID: 2, Start: filteredRoute, End: ownedRoute, State: distribution.RouteStateActive},
		{RouteID: 3, GroupID: 1, Start: ownedRoute, State: distribution.RouteStateActive},
	})
	require.NoError(t, err)
	var progress store.RedisFenceGCProgress
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		var err error
		progress, err = st.StageRedisFenceGC(ctx, store.RedisFenceGCBatch{})
		return err
	}))
	ts := st.LastCommitTS() + 2
	require.NoError(t, st.PutAt(t.Context(), filtered, []byte(store.RedisFenceValue), ts, 0))
	require.NoError(t, st.PutAt(t.Context(), owned, []byte(store.RedisFenceValue), ts, 0))
	// Keep catalog admission at or above the retention floor, as in a real
	// compaction frontier.
	require.NoError(t, st.PutAt(t.Context(), []byte("retention-frontier"), nil, ts+1, 0))
	st.SetMinRetainedTS(ts + 1)
	first, err := st.PlanRedisFenceGC(t.Context(), nil, false)
	require.NoError(t, err)
	require.Len(t, first.Candidates, 1)
	require.True(t, bytes.Equal(filtered, first.Candidates[0].Key))
	require.Empty(t, first.Cursor)
	f := &kvFSM{store: st, shardGroupID: 1}
	f.migrationConfigurationIndex.Store(1)
	f.SetApplyIndex(2)
	wire, err := marshalRedisFenceGC(store.RedisFenceGCBatch{
		ConfigurationIndex: 1, CatalogGroupID: 1, ExpectedSequence: progress.Sequence, Candidates: first.Candidates,
	})
	require.NoError(t, err)
	result := f.Apply(wire)
	require.NoError(t, haltApplyOf(result))
	if applyErr, isError := result.(error); isError {
		require.NoError(t, applyErr)
	}
	progress, err = st.RedisFenceGCProgress(t.Context())
	require.NoError(t, err)
	require.Zero(t, progress.Retired)
	st.SetMinRetainedTS(ts + 1)
	second, err := st.PlanRedisFenceGC(t.Context(), progress.Cursor, false)
	require.NoError(t, err)
	require.Len(t, second.Candidates, 1)
	require.True(t, bytes.Equal(owned, second.Candidates[0].Key))
	f.SetApplyIndex(3)
	wire, err = marshalRedisFenceGC(store.RedisFenceGCBatch{
		ConfigurationIndex: 1, CatalogGroupID: 1, ExpectedSequence: progress.Sequence,
		NextCursor: second.Cursor, Candidates: second.Candidates,
	})
	require.NoError(t, err)
	result = f.Apply(wire)
	require.NoError(t, haltApplyOf(result))
	if applyErr, isError := result.(error); isError {
		require.NoError(t, applyErr)
	}
	progress, err = st.RedisFenceGCProgress(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, progress.Retired)
}
