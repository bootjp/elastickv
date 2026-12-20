package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func seedScopedOwnershipReturn(t *testing.T, st store.MVCCStore) scopedCASOwner {
	ctx := t.Context()
	f := newGuardedApplyFSM(t, st)
	f.shardGroupID = 7
	require.NoError(t, f.reloadCommitTSFence(ctx))
	f.SetApplyIndex(17)
	require.NoError(t, f.persistMigrationVersionIdentity(ctx))
	key := []byte("key")
	require.NoError(t, st.PutAt(ctx, key, []byte("original"), 12, 0))
	hash := restoredRouteDigest(t)
	writer, ok := st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	move := func(job, group, index uint64) {
		state := store.MigrationOwnershipState{
			Generation: "0123456789abcdef", JobID: job, LocalGroupID: 7, OwnerGroupID: group, CatalogVersion: job + 20,
			ConfigurationIndex: 5, MinWriteTSExclusive: 15, RouteStart: []byte("a"), RouteEnd: []byte("z"),
			Role: store.MigrationOwner, RouteID: 3, DescriptorHash: hash, WriteFloorKnown: true,
		}
		if group != 7 {
			state.Role = store.MigrationNonOwner
		}
		require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, state, index))
	}
	move(1, 7, 18)
	shards := &ShardStore{groups: map[uint64]*ShardGroup{7: {Store: st}}}
	require.NoError(t, shards.CheckVersionCASForwardRoute(ctx, 7, key, true))
	require.Error(t, shards.CheckVersionCASForwardRoute(ctx, 7, key, false))
	old, err := readScopedCASOwner(ctx, st, 7, key)
	require.NoError(t, err)
	move(2, 8, 19)
	require.ErrorIs(t, shards.CheckVersionCASForwardRoute(ctx, 7, key, true), ErrVersionCASUnavailable)
	_, err = readScopedCASOwner(ctx, st, 7, key)
	require.ErrorIs(t, err, ErrVersionCASUnavailable)
	move(3, 7, 20)
	return old
}

func testRestoredScopedCAS(t *testing.T, st store.MVCCStore, old scopedCASOwner) {
	ctx := t.Context()
	f := newGuardedApplyFSM(t, st)
	WithGenerationLookup(AppliedGenerationLookup(migrationwire.Codec{}))(f)
	f.shardGroupID = 7
	require.NoError(t, f.reloadCommitTSFence(ctx))
	key := []byte("key")
	current, err := readScopedCASOwner(ctx, st, 7, key)
	require.NoError(t, err)
	apply := func(index uint64, token []byte) any {
		req := casApplyRequest(30, 40, 0, string(key), "updated")
		req.VersionCasGroupId = 7
		req.ObservedRouteVersion = current.version
		req.Mutations[1].ExpectedScopedVersion = token
		return applyCASFrame(t, f, index, req)
	}
	requireCASRejection(t, apply(21, old.token(12)), ErrVersionCASUnavailable)
	// The restored ownership certificate has no generation data. Even a
	// current token must not compare against the previous owner's raw row.
	halt, ok := apply(22, current.token(12)).(*haltApplyResponse)
	require.True(t, ok)
	require.ErrorIs(t, halt.err, errAppliedGenerationUnavailable)
	index, present, err := f.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, uint64(21), index)
	value, err := st.GetAt(ctx, key, 40)
	require.NoError(t, err)
	require.Equal(t, "original", string(value))
	checkRestoredGeneration(t, st, f, current, apply)
}

func TestScopedCASFrameIsolation(t *testing.T) {
	req := casApplyRequest(20, 21, 12, "key", "replacement")
	legacy, err := marshalRaftCommand([]*pb.Request{req})
	require.NoError(t, err)
	mut := req.Mutations[1]
	mut.ExpectedCommitTs = 0
	mut.ExpectedScopedVersion = scopedCASOwner{scope: [32]byte{1}}.token(12)
	scoped, err := marshalRaftCommand([]*pb.Request{req})
	require.NoError(t, err)
	require.True(t, raftengine.IsFixedCASDataFrame(scoped))
	require.True(t, raftengine.RequiresVersionCASProof(scoped))
	require.Equal(t, raftengine.ScopedCASFrame, string(scoped[:len(raftengine.ScopedCASFrame)]))
	for _, frame := range [][]byte{legacy, scoped} {
		_, err = DecodeVersionCASRaftPayload(frame)
		require.NoError(t, err)
		if string(frame[:len(versionCASFrame)]) == versionCASFrame {
			copy(frame, raftengine.ScopedCASFrame)
		} else {
			copy(frame, versionCASFrame)
		}
		_, err = DecodeVersionCASRaftPayload(frame)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
}

func TestScopedCASOwnershipReturn(t *testing.T) {
	policy := guardedNewPolicy()
	policy.Version = raftbootstrap.PolicyRouteVersion
	policy.Generation++
	policy.RouteActivation = raftbootstrap.Digest{7}
	descriptor := make([]byte, 32)
	state := store.MigrationOwnershipState{
		Generation: "0123456789abcdef", JobID: 1, LocalGroupID: 7, OwnerGroupID: 7, CatalogVersion: 20, ConfigurationIndex: 5, AppliedIndex: 21,
		MinWriteTSExclusive: 15, RouteStart: []byte("a"), RouteEnd: []byte("z"), Role: store.MigrationOwner, RouteID: 3,
		DescriptorHash: descriptor, WriteFloorKnown: true,
		Receipts: []store.MigrationOwnershipReceipt{{Operation: store.MigrationOwnershipClear, CatalogVersion: 20, ConfigurationIndex: 5, AppliedIndex: 21, DescriptorHash: descriptor}},
	}
	key := []byte("key")
	view := store.MigrationServingState{Ownership: []store.MigrationOwnershipState{state}}
	require.True(t, promotedCASOwner(policy, 16, migrationAdmissionProof{MigrationOwnershipState: state}))
	require.False(t, promotedCASOwner(policy, 16, migrationAdmissionProof{
		MigrationOwnershipState: state, partition: &store.MigrationOwnershipPartition{},
	}))
	read := func(key []byte) scopedCASOwner {
		owner, err := scopedOwnerForKey(policy, 16, view, key)
		require.NoError(t, err)
		return owner
	}
	first := read(key).token(12)
	require.Equal(t, uint64(12), CASPredicateTS(0, first))
	require.Zero(t, CASPredicateTS(12, first))
	require.NotEqual(t, first, read([]byte("other")).token(12))
	require.Equal(t, read(key).token(24), ReplacementCASVersion(first, 24))
	proxied, err := decodeRawPointVersion(&pb.RawGetResponse{Exists: true, Version: &pb.RawGetResponse_ScopedVersion{ScopedVersion: first}})
	require.NoError(t, err)
	require.Equal(t, first, proxied.ScopedVersion)
	require.Equal(t, uint64(12), proxied.TS)
	view.Ownership[0].AppliedIndex++
	view.Ownership[0].CatalogVersion++
	require.Equal(t, first, read(key).token(12))
	view.Ownership[0].Role = store.MigrationNonOwner
	view.Ownership[0].OwnerGroupID = 8
	_, err = scopedOwnerForKey(policy, 16, view, key)
	require.ErrorIs(t, err, ErrVersionCASUnavailable)
	state.JobID = 3
	state.CatalogVersion = 30
	state.AppliedIndex = 31
	state.Receipts[0].AppliedIndex = 31
	state.Receipts[0].CatalogVersion = 30
	view.Ownership[0] = state
	require.NotEqual(t, first, read(key).token(12))
	view.Readiness = []store.TargetStagedReadinessState{{Armed: true, RouteStart: state.RouteStart, RouteEnd: state.RouteEnd}}
	_, err = scopedOwnerForKey(policy, 16, view, key)
	require.ErrorIs(t, err, ErrVersionCASUnavailable)
}
