package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type immutableApplyRouteHistory struct {
	current  RouteSnapshot
	observed RouteSnapshot
}

type versionZeroRouteSnapshot struct{ RouteSnapshot }

func (versionZeroRouteSnapshot) Version() uint64 { return 0 }

func (h immutableApplyRouteHistory) Current() (RouteSnapshot, bool) {
	return h.current, h.current != nil
}

func (h immutableApplyRouteHistory) SnapshotAt(version uint64) (RouteSnapshot, bool) {
	if h.observed != nil && h.observed.Version() == version {
		return h.observed, true
	}
	if h.current != nil && h.current.Version() == version {
		return h.current, true
	}
	return nil, false
}

func applyRouteContextHistory(t *testing.T, version uint64, route distribution.RouteDescriptor) RouteHistory {
	t.Helper()
	e := distribution.NewEngine()
	applyComposed1Snapshot(t, e, version, []distribution.RouteDescriptor{route})
	snapshot, ok := WrapDistributionEngine(e).Current()
	require.True(t, ok)
	return immutableApplyRouteHistory{current: snapshot}
}

func TestApplyRouteHistoryContextIsolation(t *testing.T) {
	t.Parallel()
	base := context.Background()
	legacy := applyRouteContextHistory(t, 1, distribution.RouteDescriptor{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive})
	first := applyRouteContextHistory(t, 2, distribution.RouteDescriptor{RouteID: 2, GroupID: 2, State: distribution.RouteStateActive})
	second := applyRouteContextHistory(t, 3, distribution.RouteDescriptor{RouteID: 3, GroupID: 3, State: distribution.RouteStateActive})
	f := &kvFSM{routes: legacy}
	firstCtx := withApplyRouteHistory(base, first)
	secondCtx := withApplyRouteHistory(base, second)
	require.Equal(t, legacy, f.routeHistoryForContext(base))
	require.Equal(t, first, f.routeHistoryForContext(firstCtx))
	require.Equal(t, second, f.routeHistoryForContext(secondCtx))
	require.Equal(t, second, f.routeHistoryForContext(withApplyRouteHistory(firstCtx, second)))
	require.Equal(t, legacy, f.routes)
}

func applyRouteContextDescriptor() distribution.RouteDescriptor {
	return distribution.RouteDescriptor{
		RouteID: 10, Start: []byte("a"), End: []byte("z"), GroupID: 1,
		State: distribution.RouteStateActive, MinWriteTSExclusive: 100,
		MigrationJobID: 11, StagedVisibilityActive: true,
	}
}

func applyRouteContextWithObserved(t *testing.T, current, observed distribution.RouteDescriptor) RouteHistory {
	t.Helper()
	currentSnap, ok := applyRouteContextHistory(t, 7, current).Current()
	require.True(t, ok)
	observedSnap, ok := applyRouteContextHistory(t, 6, observed).Current()
	require.True(t, ok)
	return immutableApplyRouteHistory{current: currentSnap, observed: observedSnap}
}

func TestApplyRouteContextHelpersIgnoreLocalViews(t *testing.T) {
	t.Parallel()
	route := applyRouteContextDescriptor()
	observed := route
	observed.MinWriteTSExclusive = 50
	ctx := withApplyRouteHistory(context.Background(), applyRouteContextWithObserved(t, route, observed))
	for _, view := range []string{"lagging", "fenced", "other-owner"} {
		t.Run(view, func(t *testing.T) {
			localRoute := route
			localRoute.MinWriteTSExclusive = 900
			version := uint64(7)
			switch view {
			case "lagging":
				version = 5
				localRoute.StagedVisibilityActive = false
				localRoute.MigrationJobID = 0
			case "fenced":
				localRoute.State = distribution.RouteStateWriteFenced
			case "other-owner":
				localRoute.GroupID = 2
			}
			f := &kvFSM{store: store.NewMVCCStore(), routes: applyRouteContextHistory(t, version, localRoute), shardGroupID: 1}
			assertApplyRouteContextHelpers(t, f, ctx)
		})
	}
}

func assertApplyRouteContextHelpers(t *testing.T, f *kvFSM, ctx context.Context) {
	t.Helper()
	key := []byte("k")
	muts := []*pb.Mutation{{Op: pb.Op_PUT, Key: key, Value: []byte("value")}}
	r := &pb.Request{ObservedRouteVersion: 6, Mutations: muts}
	snapshot, err := f.routeFloorSnapshotForRequest(ctx, r)
	require.NoError(t, err)
	require.Equal(t, uint64(6), snapshot.Version())
	require.NoError(t, verifyRouteWriteTimestampFloorForKeyFromSnapshot(snapshot, key, 75))
	require.NoError(t, f.verifyRouteNotFencedForKey(ctx, key))
	require.NoError(t, f.verifyRouteNotFencedForMutations(ctx, muts, nil))
	require.NoError(t, f.verifyRouteNotFencedForPrefix(ctx, key))
	require.NoError(t, f.verifyRouteWriteFloorForKey(ctx, key, 150))
	require.ErrorIs(t, f.verifyRouteWriteFloorForKey(ctx, key, 100), ErrRouteWriteBelowFloor)
	require.NoError(t, f.verifyRouteWriteFloorForPrefix(ctx, key, 150))
	require.ErrorIs(t, f.verifyRouteWriteFloorForPrefix(ctx, key, 100), ErrRouteWriteBelowFloor)
	require.NoError(t, f.verifyRouteWriteFloorForMutations(ctx, muts, 150))
	require.NoError(t, f.verifyWriteFence(ctx, r))
	require.NoError(t, f.verifyComposed1(ctx, r))
	routes, version, proof := f.currentShardRoutesForRouteRange(ctx, key, []byte("l"))
	require.True(t, proof)
	require.Equal(t, uint64(7), version)
	require.Len(t, routes, 1)
	require.Equal(t, uint64(11), routes[0].MigrationJobID)
	deletes := f.stagedVisibilityPrefixDeletesForApply(ctx, key, txnCommonPrefix)
	require.Len(t, deletes, 1)
	require.Equal(t, distribution.MigrationStagedDataKey(11, key), deletes[0].prefix)
	require.Equal(t, distribution.MigrationStagedDataKey(11, txnCommonPrefix), deletes[0].excludePrefix)
}

func TestApplyRouteContextReadinessOCCAndPrefixDelete(t *testing.T) {
	t.Parallel()
	for _, view := range []string{"lagging", "fenced", "other-owner"} {
		t.Run(view, func(t *testing.T) {
			ctx, f := newApplyRouteContextStagedFSM(t, view)
			ctx = context.WithValue(ctx, applyReadinessContextKey{}, struct{}{})
			key := []byte("k")
			stagedKey := distribution.MigrationStagedDataKey(11, key)
			require.NoError(t, f.store.PutAt(ctx, stagedKey, []byte("staged"), 120, 0))
			require.NoError(t, f.store.PutAt(ctx, key, []byte("live"), 110, 0))
			outside := distribution.MigrationStagedDataKey(11, []byte("n"))
			require.NoError(t, f.store.PutAt(ctx, outside, []byte("keep"), 120, 0))
			routes, err := f.targetReadyRoutesForRange(ctx, key, nextScanCursor(key))
			require.NoError(t, err)
			require.Len(t, routes, 1)
			require.Equal(t, uint64(11), routes[0].MigrationJobID)
			latest, exists, err := f.latestCommitTSForTargetReadyKey(ctx, key)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, uint64(120), latest)
			muts := []*pb.Mutation{{Op: pb.Op_PUT, Key: key, Value: []byte("new")}}
			require.ErrorIs(t, f.validateConflicts(ctx, muts, 115), store.ErrWriteConflict)
			require.ErrorIs(t, f.validateReadConflicts(ctx, [][]byte{key}, 115), store.ErrWriteConflict)
			readKeys, err := f.onePhaseConflictReadKeys(ctx, muts, [][]byte{key})
			require.NoError(t, err)
			require.Equal(t, [][]byte{key, stagedKey}, readKeys)
			require.NoError(t, f.handleDelPrefixWithFloorSnapshot(ctx, key, 150, nil))
			_, err = f.store.GetAt(ctx, key, 150)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			_, err = f.store.GetAt(ctx, stagedKey, 150)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			value, err := f.store.GetAt(ctx, outside, 150)
			require.NoError(t, err)
			require.Equal(t, []byte("keep"), value)
		})
	}
}

func newApplyRouteContextStagedFSM(t *testing.T, view string) (context.Context, *kvFSM) {
	t.Helper()
	return newApplyRouteContextStagedFSMWithStore(t, view, store.NewMVCCStore())
}

func newApplyRouteContextStagedFSMWithStore(t *testing.T, view string, st store.MVCCStore) (context.Context, *kvFSM) {
	t.Helper()
	route := applyRouteContextDescriptor()
	history := applyRouteContextWithObserved(t, route, route)
	ctx := withApplyRouteHistory(context.Background(), history)
	local := route
	version := uint64(7)
	switch view {
	case "lagging":
		version = 5
		local.MigrationJobID = 0
		local.StagedVisibilityActive = false
	case "fenced":
		local.State = distribution.RouteStateWriteFenced
	case "other-owner":
		local.GroupID = 2
	}
	f := &kvFSM{store: st, routes: applyRouteContextHistory(t, version, local), shardGroupID: 1}
	installStagedOwnershipEvidence(t, f, 7, route)
	return ctx, f
}

func TestApplyRouteContextMissingAndContradictingEvidence(t *testing.T) {
	t.Parallel()
	route := applyRouteContextDescriptor()
	f := &kvFSM{store: store.NewMVCCStore(), routes: applyRouteContextWithObserved(t, route, route), shardGroupID: 1}
	r := &pb.Request{ObservedRouteVersion: 6, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k")}}}
	missing := withApplyRouteHistory(context.Background(), applyRouteContextHistory(t, 7, route))
	_, err := f.routeFloorSnapshotForRequest(missing, r)
	require.ErrorIs(t, err, ErrComposed1VersionGCd)
	require.ErrorIs(t, f.verifyComposed1(missing, r), ErrComposed1VersionGCd)
	require.ErrorIs(t, f.verifyWriteFence(missing, r), ErrComposed1VersionGCd)
	fenced := route
	fenced.State = distribution.RouteStateWriteFenced
	for _, history := range []RouteHistory{
		applyRouteContextWithObserved(t, fenced, route),
		applyRouteContextWithObserved(t, route, fenced),
	} {
		ctx := withApplyRouteHistory(context.Background(), history)
		require.ErrorIs(t, f.verifyWriteFence(ctx, r), ErrRouteWriteFenced)
	}
	ctx := withApplyRouteHistory(context.Background(), applyRouteContextHistory(t, 7, fenced))
	require.ErrorIs(t, f.verifyRouteNotFencedForKey(ctx, []byte("k")), ErrRouteWriteFenced)
	require.ErrorIs(t, f.verifyRouteNotFencedForPrefix(ctx, []byte("k")), ErrRouteWriteFenced)
	other := route
	other.GroupID = 2
	for _, history := range []RouteHistory{
		applyRouteContextWithObserved(t, other, route),
		applyRouteContextWithObserved(t, route, other),
	} {
		require.ErrorIs(t, f.verifyComposed1(withApplyRouteHistory(context.Background(), history), r), ErrComposed1Violation)
	}
}

func TestWriteFenceDecodesPinnedCatalogVersionZero(t *testing.T) {
	t.Parallel()
	active := distribution.RouteDescriptor{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}
	fenced := active
	fenced.State = distribution.RouteStateWriteFenced
	current, ok := applyRouteContextHistory(t, 1, active).Current()
	require.True(t, ok)
	observed, ok := applyRouteContextHistory(t, 1, fenced).Current()
	require.True(t, ok)
	fsm := &kvFSM{
		store: store.NewMVCCStore(), shardGroupID: 1,
		routes: immutableApplyRouteHistory{current: current, observed: versionZeroRouteSnapshot{observed}},
	}
	req := &pb.Request{
		ObservedRouteVersion: ObservedRouteVersionZero,
		Mutations:            []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("value")}},
	}
	require.ErrorIs(t, fsm.verifyWriteFence(context.Background(), req), ErrRouteWriteFenced)
}

func TestApplyRouteContextTransactionPaths(t *testing.T) {
	t.Parallel()
	for _, view := range []string{"lagging", "fenced", "other-owner"} {
		t.Run(view, func(t *testing.T) {
			for _, phase := range []pb.Phase{pb.Phase_NONE, pb.Phase_PREPARE} {
				t.Run(phase.String(), func(t *testing.T) {
					ctx, f := newApplyRouteContextStagedFSM(t, view)
					key := []byte("k")
					require.NoError(t, f.store.PutAt(ctx, distribution.MigrationStagedDataKey(11, key), []byte("old"), 120, 0))
					r := applyRouteContextTxn(phase, 130, 200, key)
					f.SetApplyIndex(4)
					require.NoError(t, f.applyRequestErr(ctx, r))
					if phase == pb.Phase_PREPARE {
						commit := applyRouteContextTxn(pb.Phase_COMMIT, 130, 200, key)
						f.SetApplyIndex(5)
						require.NoError(t, f.applyRequestErr(ctx, commit))
					}
					value, err := f.store.GetAt(ctx, key, 200)
					require.NoError(t, err)
					require.Equal(t, []byte("new"), value)
				})
			}
		})
	}
}

func applyRouteContextTxn(phase pb.Phase, startTS, commitTS uint64, key []byte) *pb.Request {
	return &pb.Request{
		IsTxn: true, Phase: phase, Ts: startTS, ObservedRouteVersion: 7,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{
				PrimaryKey: key, LockTTLms: 1000, CommitTS: commitTS,
			})},
			{Op: pb.Op_PUT, Key: key, Value: []byte("new")},
		},
	}
}

func TestApplyRouteContextBatchVerdictsAndLegacyFallback(t *testing.T) {
	t.Parallel()
	for _, pebble := range []bool{false, true} {
		name := "memory"
		if pebble {
			name = "pebble"
		}
		t.Run(name, func(t *testing.T) {
			st := store.NewMVCCStore()
			if pebble {
				var err error
				st, err = store.NewPebbleStore(t.TempDir())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, st.Close()) })
			}
			ctx, f := newApplyRouteContextStagedFSMWithStore(t, "fenced", st)
			f.pendingApplyIdx = 42
			requests := []*pb.Request{
				{Ts: 100, ObservedRouteVersion: 7, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("too-old")}}},
				{Ts: 150, ObservedRouteVersion: 7, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("valid")}}},
				{Ts: 160, ObservedRouteVersion: 7, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Value: []byte("invalid")}}},
				{Ts: 170, ObservedRouteVersion: 7, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("n"), Value: []byte("after-error")}}},
			}
			results := make([]error, len(requests))
			halt, hasError := f.applyBatchedRequests(ctx, requests, results)
			require.Nil(t, halt)
			require.True(t, hasError)
			require.ErrorIs(t, results[0], ErrRouteWriteTimestampTooLow)
			require.NoError(t, results[1])
			require.ErrorIs(t, results[2], ErrInvalidRequest)
			require.NoError(t, results[3])
			value, err := f.store.GetAt(ctx, []byte("k"), 200)
			require.NoError(t, err)
			require.Equal(t, []byte("valid"), value)
			value, err = f.store.GetAt(ctx, []byte("n"), 200)
			require.NoError(t, err)
			require.Equal(t, []byte("after-error"), value)
			require.ErrorIs(t, f.verifyWriteFence(context.Background(), requests[1]), ErrRouteWriteFenced)
			require.ErrorIs(t, f.verifyRouteNotFencedForKey(context.Background(), []byte("k")), ErrRouteWriteFenced)
			if pebble {
				reader, ok := f.store.(interface{ LastAppliedIndex() (uint64, bool, error) })
				require.True(t, ok)
				index, present, err := reader.LastAppliedIndex()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, uint64(42), index)
			}
		})
	}
}

func TestColdReplayAcknowledgedListAppends(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	engine := distribution.NewEngine()
	engine.UpdateRoute(nil, nil, 1)
	snap, err := distribution.EnsureCatalogSnapshot(ctx, distribution.NewCatalogStore(st), engine)
	require.NoError(t, err)
	require.NoError(t, st.Close())

	// The follower replays committed entries before the catalog watcher
	// starts. Static routes are installed, but Current has no history yet.
	st, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	cold := distribution.NewEngine()
	cold.UpdateRoute(nil, nil, 1)
	f, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(WrapDistributionEngine(cold), 1)).(*kvFSM)
	require.True(t, ok)
	key := []byte("list")
	start := st.LastCommitTS()
	for i, value := range []string{"18", "19"} {
		seq := int64(i)
		commit := start + 1
		req := applyRouteContextTxn(pb.Phase_NONE, start, commit, store.ListItemKey(key, seq))
		req.ObservedRouteVersion = snap.Version
		req.Mutations[1].Value = []byte(value)
		req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT,
			Key:   store.ListMetaDeltaKey(key, commit, 0),
			Value: store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})})
		f.SetApplyIndex(uint64(i) + 2)
		require.NoError(t, applyObserverTestRequest(t, f, req))
		if i == 0 {
			require.Zero(t, cold.Version(), "replay must not publish routes")
			require.NoError(t, cold.ApplySnapshot(snap))
		}
		start = commit
	}
	for i, value := range []string{"18", "19"} {
		got, err := st.GetAt(ctx, store.ListItemKey(key, int64(i)), start)
		require.NoError(t, err)
		require.Equal(t, value, string(got))
	}
}

func TestColdReplayRequiresExactLocalCatalog(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		local, owner, pin uint64
		state             distribution.RouteState
		want              error
	}{
		{"not catalog group", 2, 2, 1, distribution.RouteStateActive, ErrComposed1VersionGCd},
		{"wrong version", 1, 1, 2, distribution.RouteStateActive, ErrComposed1VersionGCd},
		{"wrong owner", 1, 2, 1, distribution.RouteStateActive, ErrComposed1Violation},
		{"write fenced", 1, 1, 1, distribution.RouteStateWriteFenced, ErrRouteWriteFenced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := distribution.NewEngine()
			engine.UpdateRoute(nil, nil, 1)
			f := newComposed1FSM(t, engine, tc.local)
			t.Cleanup(func() { require.NoError(t, f.store.Close()) })
			_, err := distribution.NewCatalogStore(f.store).Save(t.Context(), 0, []distribution.RouteDescriptor{
				{RouteID: 1, GroupID: 1, End: []byte("m"), State: distribution.RouteStateActive},
				{RouteID: 2, GroupID: tc.owner, Start: []byte("m"), State: tc.state},
			})
			require.NoError(t, err)
			start := f.store.LastCommitTS()
			req := applyRouteContextTxn(pb.Phase_NONE, start, start+1, []byte("z"))
			req.ObservedRouteVersion = tc.pin
			require.ErrorIs(t, applyObserverTestRequest(t, f, req), tc.want)
			require.Equal(t, start, f.store.LastCommitTS())
		})
	}
}

func TestReplayPinnedWriteAfterSameGroupSplit(t *testing.T) {
	t.Parallel()
	key := []byte("!redis|str|m-hot-1")
	for _, tc := range []struct {
		name  string
		group uint64
		state distribution.RouteState
		pin   uint64
		want  error
	}{
		{"active", 1, distribution.RouteStateActive, 2, nil},
		{"fenced", 1, distribution.RouteStateWriteFenced, 2, ErrRouteWriteFenced},
		{"different owner", 2, distribution.RouteStateActive, 2, ErrComposed1Violation},
		{"unapplied version", 1, distribution.RouteStateActive, 3, ErrComposed1VersionGCd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := distribution.NewEngine()
			original := []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}}
			applyComposed1Snapshot(t, engine, 1, original)
			f := newComposed1FSM(t, engine, 1)
			catalog := distribution.NewCatalogStore(f.store)
			_, err := catalog.Save(t.Context(), 0, original)
			require.NoError(t, err)
			_, err = catalog.Save(t.Context(), 1, []distribution.RouteDescriptor{
				{RouteID: 2, GroupID: 1, End: []byte("m"), State: distribution.RouteStateActive},
				{RouteID: 3, GroupID: tc.group, Start: []byte("m"), State: tc.state},
			})
			require.NoError(t, err)
			start := f.store.LastCommitTS() + 1
			req := &pb.Request{IsTxn: true, Phase: pb.Phase_NONE, Ts: start, ObservedRouteVersion: tc.pin, Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{PrimaryKey: key, CommitTS: start + 1})},
				{Op: pb.Op_PUT, Key: key, Value: []byte("2")},
			}}
			require.ErrorIs(t, applyObserverTestRequest(t, f, req), tc.want)
			v, err := f.store.GetAt(t.Context(), key, start+1)
			if tc.want != nil {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			} else {
				require.NoError(t, err)
				require.Equal(t, []byte("2"), v)
			}
			require.EqualValues(t, 1, engine.Version())
		})
	}
}

func TestReplayWithUnreadableLocalCatalogHaltsApply(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	applyComposed1Snapshot(t, engine, 1, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}})
	f := newComposed1FSM(t, engine, 1)
	require.NoError(t, f.store.PutAt(t.Context(), distribution.CatalogVersionKey(), []byte{1}, 10, 0))
	req := &pb.Request{Ts: 20, ObservedRouteVersion: 2, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("m-hot-1"), Value: []byte("2")}}}
	for _, tc := range []struct {
		msg  proto.Message
		want error
	}{{req, errAppliedRouteCatalog}, {&pb.RaftCommand{Requests: []*pb.Request{req, req}}, ErrRaftEntryApply}} {
		data, err := proto.Marshal(tc.msg)
		require.NoError(t, err)
		halt := haltApplyOf(f.Apply(data))
		require.True(t, errors.Is(halt, tc.want), "halt = %v", halt)
	}
}
