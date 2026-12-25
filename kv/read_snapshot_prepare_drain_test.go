package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestProtectedSnapshotRequiresFreshPhaseDDrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newTwoGroupReadFixture(t)
	var admissionGeneration uint64
	f.shards.WithProtectedSnapshotPrepareDrain(func(uint64) ([4]uint64, bool) {
		return [4]uint64{admissionGeneration}, true
	})
	groups := map[uint64]struct{}{1: {}, 2: {}}
	const floor, readTS = uint64(100), uint64(150)
	propose := func(group *ShardGroup, payload []byte) {
		t.Helper()
		result, err := group.Proposer().Propose(ctx, payload)
		require.NoError(t, err)
		require.Nil(t, result.Response)
	}
	for gid := range groups {
		for _, entry := range [][]byte{
			EncodePrepareEvidenceFence(0), EncodePrepareEvidenceSeal(), EncodePrepareEvidenceFence(floor), EncodePrepareEvidenceRelease(floor),
		} {
			propose(f.groups[gid], entry)
		}
		activateSnapshotTestCommitFence(t, f, gid)
	}
	require.ErrorIs(t, f.shards.fenceReadSnapshotGroups(ctx, groups, readTS), ErrSnapshotPrepareDrainPending)

	tsoStore, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tsoStore.Close()) })
	backing, ok := tsoStore.(TSODurableBacking)
	require.True(t, ok)
	state, err := NewDurableTSOStateMachine(NewHLC(), backing)
	require.NoError(t, err)
	engine, stop := newSingleRaft(t, "snapshot-tso", state)
	t.Cleanup(stop)
	f.groups[0] = &ShardGroup{Engine: engine, TSOState: state}
	propose(f.groups[0], marshalTSOCutover())
	propose(f.groups[0], marshalTSOPendingPhaseD(floor))
	propose(f.groups[0], marshalTSOPhaseD(floor))

	singleScope := NewReadRequest(ctx, nil, f.shards, nil)
	defer singleScope.Close()
	first, err := singleScope.LatestStableTargets(singleScope.Context(), "group one", []ReadFenceTarget{{GroupID: 1}})
	require.NoError(t, err)
	require.Equal(t, floor, first.Timestamp())
	_, err = singleScope.LatestStableTargets(singleScope.Context(), "group two", []ReadFenceTarget{{GroupID: 2}})
	require.ErrorIs(t, err, ErrSnapshotPrepareDrainPending, "same-timestamp scopes must not merge without a two-group proof")

	// A group that is already current cannot be skipped during admission.
	_, err = f.shards.AdvanceReadWatermarkForGroup(ctx, 2, readTS)
	require.NoError(t, err)
	require.ErrorIs(t, f.shards.fenceReadSnapshotGroups(ctx, groups, readTS), ErrSnapshotPrepareDrainPending)
	require.Equal(t, floor, f.stores[1].LastCommitTS())
	f.shards.revalidateSnapshotPrepares(ctx, make(map[uint64]snapshotPrepareProgress))
	require.NoError(t, f.shards.fenceReadSnapshotGroups(ctx, groups, readTS))
	request := NewReadRequest(ctx, nil, f.shards, nil)
	defer request.Close()
	targets := []ReadFenceTarget{{GroupID: 1}, {GroupID: 2}}
	issued, err := request.LatestStableTargets(request.Context(), "ready", targets)
	require.NoError(t, err)
	admissionGeneration++
	require.ErrorIs(t, request.CheckGet(request.Context(), issued, []byte("a-k")), ErrSnapshotPrepareDrainPending)
	f.shards.revalidateSnapshotPrepares(ctx, make(map[uint64]snapshotPrepareProgress))
	require.NoError(t, f.shards.fenceReadSnapshotGroups(ctx, groups, readTS))
	_, err = request.Issued(request.Context(), issued.Timestamp())
	require.ErrorIs(t, err, ErrSnapshotPrepareDrainPending, "a new proof cannot revive an issued snapshot")

	merged := NewReadRequest(ctx, nil, f.shards, nil)
	defer merged.Close()
	for _, key := range []string{"a-k", "b-k"} {
		snapshot, err := merged.LatestStableTargets(merged.Context(), "merge", []ReadFenceTarget{{Key: []byte(key)}})
		require.NoError(t, err)
		require.Equal(t, readTS, snapshot.Timestamp())
	}
	combined, err := merged.Issued(merged.Context(), readTS)
	require.NoError(t, err)
	require.Equal(t, groups, combined.groups)
	require.NoError(t, merged.CheckGet(merged.Context(), combined, []byte("a-k")))

	// Even a restore to identical control state invalidates the old proof.
	snapshot, err := f.stores[2].Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	require.NoError(t, f.stores[2].Restore(&payload))
	_, err = merged.Issued(merged.Context(), readTS)
	require.ErrorIs(t, err, ErrSnapshotPrepareDrainPending)
	require.ErrorIs(t, f.shards.fenceReadSnapshotGroups(ctx, groups, readTS), ErrSnapshotPrepareDrainPending)
}

func TestStableSnapshotCannotMergeGroupsWithWatermarkAdvanceDisabled(t *testing.T) {
	t.Parallel()
	f := newTwoGroupReadFixture(t)
	f.shards.readWatermarkAdvance = false
	request := NewReadRequest(t.Context(), nil, f.shards, nil)
	defer request.Close()
	first, err := request.LatestStableTargets(request.Context(), "group one", []ReadFenceTarget{{GroupID: 1}})
	require.NoError(t, err)
	_, err = request.LatestStableTargets(request.Context(), "group two", []ReadFenceTarget{{GroupID: 2}})
	require.ErrorIs(t, err, ErrReadWatermarkAdvanceRequired)
	issued, err := request.Issued(request.Context(), first.Timestamp())
	require.NoError(t, err)
	require.Equal(t, map[uint64]struct{}{1: {}}, issued.groups)
}
