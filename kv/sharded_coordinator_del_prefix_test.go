package kv

import (
	"context"
	"errors"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestHasDelPrefixElem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		elems []*Elem[OP]
		want  bool
	}{
		{
			name:  "nil slice",
			elems: nil,
			want:  false,
		},
		{
			name:  "empty slice",
			elems: []*Elem[OP]{},
			want:  false,
		},
		{
			name: "only Put",
			elems: []*Elem[OP]{
				{Op: Put, Key: []byte("k"), Value: []byte("v")},
			},
			want: false,
		},
		{
			name: "only Del",
			elems: []*Elem[OP]{
				{Op: Del, Key: []byte("k")},
			},
			want: false,
		},
		{
			name: "DelPrefix with nil key",
			elems: []*Elem[OP]{
				{Op: DelPrefix, Key: nil},
			},
			want: true,
		},
		{
			name: "DelPrefix with specific prefix",
			elems: []*Elem[OP]{
				{Op: DelPrefix, Key: []byte("prefix:")},
			},
			want: true,
		},
		{
			name:  "nil element skipped",
			elems: []*Elem[OP]{nil, {Op: DelPrefix}},
			want:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, hasDelPrefixElem(tt.elems))
		})
	}
}

// TestShardedCoordinator_DelPrefixBroadcastsToAllGroups verifies that a
// DEL_PREFIX operation is sent to every shard group, not routed to one.
func TestShardedCoordinator_DelPrefixBroadcastsToAllGroups(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	g1Txn := &recordingTransactional{
		responses: []*TransactionResponse{{CommitIndex: 5}},
	}
	g2Txn := &recordingTransactional{
		responses: []*TransactionResponse{{CommitIndex: 12}},
	}

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	resp, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, uint64(12), resp.CommitIndex, "should return max commit index")

	// Both groups must have received exactly one request.
	require.Len(t, g1Txn.requests, 1)
	require.Len(t, g2Txn.requests, 1)

	for _, txn := range []*recordingTransactional{g1Txn, g2Txn} {
		req := txn.requests[0]
		require.False(t, req.IsTxn)
		require.Equal(t, pb.Phase_NONE, req.Phase)
		require.NotZero(t, req.Ts)
		require.Len(t, req.Mutations, 1)
		require.Equal(t, pb.Op_DEL_PREFIX, req.Mutations[0].Op)
		require.Empty(t, req.Mutations[0].Key, "nil prefix means all keys")
	}

	// All groups should receive the same timestamp for a single DEL_PREFIX.
	require.Equal(t, g1Txn.requests[0].Ts, g2Txn.requests[0].Ts,
		"same DEL_PREFIX element must use the same timestamp across shards")
}

func newMigrationFloorEngine(t *testing.T, floor uint64) *distribution.Engine {
	t.Helper()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{
				RouteID:             1,
				Start:               []byte(""),
				End:                 nil,
				GroupID:             1,
				State:               distribution.RouteStateActive,
				MinWriteTSExclusive: floor,
			},
		},
	}))
	return engine
}

func TestShardedCoordinatorRejectsPointWriteAtMigrationTimestampFloor(t *testing.T) {
	t.Parallel()

	g1Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(newMigrationFloorEngine(t, ^uint64(0)), map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("z"), Value: []byte("v")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.Empty(t, g1Txn.requests, "coordinator must reject before proposing a floor-violating point write")
}

func TestShardedCoordinatorRejectsDelPrefixAtMigrationTimestampFloor(t *testing.T) {
	t.Parallel()

	g1Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(newMigrationFloorEngine(t, ^uint64(0)), map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("z")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
	require.Empty(t, g1Txn.requests, "coordinator must reject before broadcasting a floor-violating prefix delete")
}

func TestShardedCoordinatorRejectsRawDelPrefixMutationAtMigrationTimestampFloor(t *testing.T) {
	t.Parallel()

	coord := NewShardedCoordinator(newMigrationFloorEngine(t, ^uint64(0)), map[uint64]*ShardGroup{
		1: {Txn: &recordingTransactional{}},
	}, 1, NewHLC(), nil)

	for _, mut := range []*pb.Mutation{
		{Op: pb.Op_DEL_PREFIX, Key: []byte("z")},
		{Op: pb.Op_DEL_PREFIX, Key: nil},
	} {
		err := coord.ensureMutationsWriteAllowedWithBypass([]*pb.Mutation{mut}, 100, nil)
		require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
	}
}

func TestShardedCoordinator_DelPrefixDoesNotAutoPinObservedRouteVersion(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 7,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: nil, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("user:")}},
	})
	require.NoError(t, err)
	require.Len(t, txn.requests, 1)
	require.Zero(t, txn.requests[0].GetObservedRouteVersion())
}

func TestShardedCoordinator_RawWriteDoesNotAutoPinObservedRouteVersion(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 9,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: nil, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("k"), Value: []byte("v")}},
	})
	require.NoError(t, err)
	require.Len(t, txn.requests, 1)
	require.Zero(t, txn.requests[0].GetObservedRouteVersion())
}

func TestShardedCoordinator_RetriesRawWriteWhenObservedRouteVersionGCd(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 9,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: nil, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	txn := &recordingTransactional{
		errs: []error{ErrComposed1VersionGCd},
	}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		ObservedRouteVersion: 3,
		Elems:                []*Elem[OP]{{Op: Put, Key: []byte("k"), Value: []byte("v")}},
	})
	require.NoError(t, err)
	require.Len(t, txn.requests, 2)
	require.Equal(t, uint64(3), txn.requests[0].GetObservedRouteVersion())
	require.Equal(t, uint64(9), txn.requests[1].GetObservedRouteVersion())
}

func TestShardedCoordinator_DoesNotRetryDelPrefixWhenObservedRouteVersionGCd(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 7,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: nil, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	txn := &recordingTransactional{
		errs: []error{ErrComposed1VersionGCd},
	}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		ObservedRouteVersion: 2,
		Elems:                []*Elem[OP]{{Op: DelPrefix, Key: []byte("user:")}},
	})
	require.ErrorIs(t, err, ErrComposed1VersionGCd)
	require.Len(t, txn.requests, 1)
	require.Equal(t, uint64(2), txn.requests[0].GetObservedRouteVersion())
}

func TestShardedCoordinator_DoesNotRetryMultiShardRawWriteWhenObservedRouteVersionGCd(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 11,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{errs: []error{ErrComposed1VersionGCd}}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		ObservedRouteVersion: 3,
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("a"), Value: []byte("v1")},
			{Op: Put, Key: []byte("z"), Value: []byte("v2")},
		},
	})

	require.ErrorIs(t, err, ErrComposed1VersionGCd)
	require.Len(t, g1Txn.requests, 1)
	require.Len(t, g2Txn.requests, 1)
	require.Equal(t, uint64(3), g1Txn.requests[0].GetObservedRouteVersion())
	require.Equal(t, uint64(3), g2Txn.requests[0].GetObservedRouteVersion())
}

func TestShardedCoordinator_DoesNotRetryRawWriteWhenRetryRouteBecomesMultiShard(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 11,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))
	g1Txn := &recordingTransactional{
		errs: []error{ErrComposed1VersionGCd},
		onCommit: func(call int, _ *pb.Request) {
			if call != 0 {
				return
			}
			require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
				Version: 12,
				Routes: []distribution.RouteDescriptor{
					{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
					{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateActive},
				},
			}))
		},
	}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		ObservedRouteVersion: 3,
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("a"), Value: []byte("v1")},
			{Op: Put, Key: []byte("z"), Value: []byte("v2")},
		},
	})

	require.ErrorIs(t, err, ErrComposed1VersionGCd)
	require.Len(t, g1Txn.requests, 1)
	require.Len(t, g2Txn.requests, 0)
	require.Equal(t, uint64(3), g1Txn.requests[0].GetObservedRouteVersion())
}

func TestShardedCoordinatorRejectsPointWriteOnWriteFencedRoute(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateWriteFenced},
		},
	}))

	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: &recordingTransactional{}},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte("z"), Value: []byte("v")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteFenced)
	require.Empty(t, g2Txn.requests, "coordinator must reject before proposing to the fenced shard")
}

func TestShardedCoordinatorRejectsEmptyKeyWriteOnLeadingWriteFencedRoute(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateWriteFenced},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateActive},
		},
	}))

	g1Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: &recordingTransactional{}},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: []byte{}, Value: []byte("v")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteFenced)
	require.Empty(t, g1Txn.requests, "coordinator must reject the empty key before proposing to the fenced shard")
}

func TestShardedCoordinatorRejectsS3BucketAuxiliaryPointWriteOnWriteFencedRoute(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  s3BucketAuxiliaryFenceRoutes(bucket, 1, 2),
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	for _, key := range [][]byte{
		s3keys.BucketMetaKey(bucket),
		s3keys.BucketGenerationKey(bucket),
	} {
		_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
			Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("v")}},
		})
		require.ErrorIs(t, err, ErrRouteWriteFenced)
		require.Empty(t, g1Txn.requests, "coordinator must reject before proposing to the raw-key shard")
		require.Empty(t, g2Txn.requests, "coordinator must reject before proposing to the fenced shard")
	}
}

func s3BucketAuxiliaryStagedRoutes(bucket string, rawGroupID, stagedGroupID uint64) []distribution.RouteDescriptor {
	routes := s3BucketAuxiliaryFenceRoutes(bucket, rawGroupID, stagedGroupID)
	routes[1].State = distribution.RouteStateActive
	routes[1].StagedVisibilityActive = true
	routes[1].MigrationJobID = 9
	return routes
}

func s3BucketAuxiliaryPromotedRoutes() []distribution.RouteDescriptor {
	const bucket = "bucket-a"
	routes := s3BucketAuxiliaryFenceRoutes(bucket, 1, 2)
	routes[1].State = distribution.RouteStateActive
	return routes
}

func TestShardedCoordinatorRoutesS3BucketAuxiliaryWriteToStagedOwner(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  s3BucketAuxiliaryStagedRoutes(bucket, 1, 2),
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	key := s3keys.BucketMetaKey(bucket)
	route, ok := coord.s3BucketAuxiliaryOwnerRouteForKey(key)
	require.True(t, ok)
	require.Equal(t, uint64(2), route.GroupID)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
	require.Equal(t, key, g2Txn.requests[0].Mutations[0].Key)
}

func TestShardedCoordinatorRoutesS3BucketAuxiliaryWriteToPromotedOwner(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  s3BucketAuxiliaryPromotedRoutes(),
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	key := s3keys.BucketMetaKey(bucket)
	route, ok := coord.s3BucketAuxiliaryOwnerRouteForKey(key)
	require.True(t, ok)
	require.Equal(t, uint64(2), route.GroupID)
	require.False(t, routeHasStagedVisibility(route))

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
	require.Equal(t, key, g2Txn.requests[0].Mutations[0].Key)
}

func TestShardedCoordinatorIgnoresRawRouteFloorForS3BucketAuxiliaryWrite(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	key := s3keys.BucketMetaKey(bucket)
	engine := distribution.NewEngine()
	routes := s3BucketAuxiliaryStagedRoutes(bucket, 1, 2)
	routes[2].MinWriteTSExclusive = ^uint64(0)
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  routes,
	}))

	rawRoute, ok := engine.GetRoute(routeKey(key))
	require.True(t, ok)
	require.Equal(t, ^uint64(0), rawRoute.MinWriteTSExclusive)
	auxStart, auxEnd, ok := s3BucketAuxiliaryRouteRange(key)
	require.True(t, ok)
	auxRoutes := engine.GetIntersectingRoutes(auxStart, auxEnd)
	require.NotEmpty(t, auxRoutes)
	require.Zero(t, auxRoutes[0].MinWriteTSExclusive)

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
}

func TestShardedCoordinatorIgnoresRawRouteFenceForS3BucketAuxiliaryWrite(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	key := s3keys.BucketMetaKey(bucket)
	engine := distribution.NewEngine()
	routes := s3BucketAuxiliaryStagedRoutes(bucket, 1, 2)
	routes[2].State = distribution.RouteStateWriteFenced
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  routes,
	}))

	rawRoute, ok := engine.GetRoute(routeKey(key))
	require.True(t, ok)
	require.Equal(t, distribution.RouteStateWriteFenced, rawRoute.State)
	auxStart, auxEnd, ok := s3BucketAuxiliaryRouteRange(key)
	require.True(t, ok)
	auxRoutes := engine.GetIntersectingRoutes(auxStart, auxEnd)
	require.NotEmpty(t, auxRoutes)
	require.Equal(t, distribution.RouteStateActive, auxRoutes[0].State)

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
}

func TestShardedCoordinatorIgnoresNonOwnerS3BucketAuxiliaryFenceForPointWrite(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	key := s3keys.BucketMetaKey(bucket)
	engine := distribution.NewEngine()
	routes := s3BucketAuxiliarySplitRoutes(bucket, 1, 2, 3)
	routes[2].State = distribution.RouteStateWriteFenced
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  routes,
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	g3Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
		3: {Txn: g3Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
	require.Empty(t, g3Txn.requests)
}

func TestShardedCoordinatorRejectsS3BucketAuxiliaryPointWriteAtMigrationTimestampFloor(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-a"
	start := s3keys.RoutePrefixForBucketAnyGeneration(bucket)
	end := prefixScanEnd(start)
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: start, GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: start, End: end, GroupID: 2, State: distribution.RouteStateActive, MinWriteTSExclusive: ^uint64(0)},
			{RouteID: 3, Start: end, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	for _, key := range [][]byte{
		s3keys.BucketMetaKey(bucket),
		s3keys.BucketGenerationKey(bucket),
	} {
		_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
			Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("v")}},
		})
		require.ErrorIs(t, err, ErrRouteWriteTimestampTooLow)
		require.Empty(t, g1Txn.requests, "coordinator must reject before proposing to the raw-key shard")
		require.Empty(t, g2Txn.requests, "coordinator must reject before proposing to the floor-fenced shard")
	}
}

func TestShardedCoordinatorIgnoresNonOwnerS3BucketAuxiliaryFloorForPointWrite(t *testing.T) {
	t.Parallel()

	const bucket = "bucket-b"
	key := s3keys.BucketMetaKey(bucket)
	engine := distribution.NewEngine()
	routes := s3BucketAuxiliarySplitRoutes(bucket, 1, 2, 3)
	routes[2].MinWriteTSExclusive = ^uint64(0)
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  routes,
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{responses: []*TransactionResponse{{CommitIndex: 22}}}
	g3Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
		3: {Txn: g3Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("meta")}},
	})
	require.NoError(t, err)
	require.Empty(t, g1Txn.requests)
	require.Len(t, g2Txn.requests, 1)
	require.Empty(t, g3Txn.requests)
}

func TestShardedCoordinatorRejectsDelPrefixIntersectingWriteFencedRoute(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateWriteFenced},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("z")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteFenced)
	require.Empty(t, g1Txn.requests)
	require.Empty(t, g2Txn.requests)
}

func TestShardedCoordinatorRejectsDelPrefixBelowRouteFloorBeforeBroadcast(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateActive, MinWriteTSExclusive: ^uint64(0)},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("z")}},
	})
	require.ErrorIs(t, err, ErrRouteWriteBelowFloor)
	require.Empty(t, g1Txn.requests)
	require.Empty(t, g2Txn.requests)
}

func TestShardedCoordinatorRejectsDelPrefixWithoutTargetReadinessProofBeforeBroadcast(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 2,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateActive},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	g1 := &ShardGroup{Txn: g1Txn, Store: store.NewMVCCStore()}
	g2 := &ShardGroup{Txn: g2Txn, Store: store.NewMVCCStore()}
	applyTargetReadinessState(t, g2, store.TargetStagedReadinessState{
		JobID:                  9,
		RouteStart:             []byte("m"),
		RouteEnd:               nil,
		ExpectedCutoverVersion: 2,
		MigrationJobID:         9,
		MinWriteTSExclusive:    100,
		Armed:                  true,
	})
	groups := map[uint64]*ShardGroup{1: g1, 2: g2}
	shardStore := NewShardStore(engine, groups)
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), shardStore)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("z")}},
	})
	require.ErrorIs(t, err, ErrRouteCutoverPending)
	require.Empty(t, g1Txn.requests)
	require.Empty(t, g2Txn.requests)
}

func TestShardedCoordinatorRejectsFullRangeDelPrefixWhenRouteIsWriteFenced(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateWriteFenced},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: nil}},
	})
	require.ErrorIs(t, err, ErrRouteWriteFenced)
	require.Empty(t, g1Txn.requests)
	require.Empty(t, g2Txn.requests)
}

func TestShardedCoordinatorRejectsBroadInternalDelPrefixWhenRouteIsWriteFenced(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateWriteFenced},
		},
	}))

	for _, prefix := range [][]byte{
		[]byte("!redis|"),
		[]byte("!lst|"),
	} {
		t.Run(string(prefix), func(t *testing.T) {
			t.Parallel()

			g1Txn := &recordingTransactional{}
			g2Txn := &recordingTransactional{}
			coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
				1: {Txn: g1Txn},
				2: {Txn: g2Txn},
			}, 1, NewHLC(), nil)

			_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
				Elems: []*Elem[OP]{{Op: DelPrefix, Key: prefix}},
			})
			require.ErrorIs(t, err, ErrRouteWriteFenced)
			require.Empty(t, g1Txn.requests)
			require.Empty(t, g2Txn.requests)
		})
	}
}

func TestShardedCoordinatorAllowsRawSQSLookingDelPrefixWhenUnrelatedRouteIsWriteFenced(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: nil, GroupID: 2, State: distribution.RouteStateWriteFenced},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: []byte("!sqs|foo")}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, g1Txn.requests)
	require.NotEmpty(t, g2Txn.requests)
}

func TestShardedCoordinatorAllowsS3BucketDelPrefixWhenUnrelatedRouteIsWriteFenced(t *testing.T) {
	t.Parallel()

	const (
		activeBucket = "bucket-a"
		fencedBucket = "bucket-b"
		generation   = uint64(7)
	)
	activeStart := s3keys.RoutePrefixForBucketAnyGeneration(activeBucket)
	activeEnd := prefixScanEnd(activeStart)
	fencedStart := s3keys.RoutePrefixForBucketAnyGeneration(fencedBucket)
	fencedEnd := prefixScanEnd(fencedStart)

	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte(""), End: activeStart, GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: activeStart, End: activeEnd, GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 3, Start: activeEnd, End: fencedStart, GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 4, Start: fencedStart, End: fencedEnd, GroupID: 2, State: distribution.RouteStateWriteFenced},
			{RouteID: 5, Start: fencedEnd, End: nil, GroupID: 1, State: distribution.RouteStateActive},
		},
	}))

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}
	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{{Op: DelPrefix, Key: s3keys.ObjectManifestPrefixForBucket(activeBucket, generation)}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, g1Txn.requests)
	require.NotEmpty(t, g2Txn.requests, "DEL_PREFIX still broadcasts to every group after the narrow fence precheck passes")
}

// TestShardedCoordinator_DelPrefixRejectsTxn verifies that DEL_PREFIX inside
// a transactional group is rejected.
func TestShardedCoordinator_DelPrefixRejectsTxn(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: &recordingTransactional{}},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		IsTxn: true,
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.Error(t, err)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

// TestShardedCoordinator_DelPrefixRejectsMixed verifies that mixing DEL_PREFIX
// with other operations in the same dispatch is rejected.
func TestShardedCoordinator_DelPrefixRejectsMixed(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: &recordingTransactional{}},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
			{Op: Put, Key: []byte("k"), Value: []byte("v")},
		},
	})
	require.Error(t, err)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

// TestShardedCoordinator_DelPrefixWithSpecificPrefix verifies broadcasting
// with a non-nil prefix.
func TestShardedCoordinator_DelPrefixWithSpecificPrefix(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	g1Txn := &recordingTransactional{}
	g2Txn := &recordingTransactional{}

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	prefix := []byte("dynamo|items|")
	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: prefix},
		},
	})
	require.NoError(t, err)

	require.Len(t, g1Txn.requests, 1)
	require.Len(t, g2Txn.requests, 1)

	for _, txn := range []*recordingTransactional{g1Txn, g2Txn} {
		mut := txn.requests[0].Mutations[0]
		require.Equal(t, pb.Op_DEL_PREFIX, mut.Op)
		require.Equal(t, prefix, mut.Key)
	}
}

// TestShardedCoordinator_DelPrefixPartialFailure verifies that an error is
// returned when one of the shard groups fails, while the other still executes.
func TestShardedCoordinator_DelPrefixPartialFailure(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	g1Txn := &recordingTransactional{
		responses: []*TransactionResponse{{CommitIndex: 5}},
	}
	failErr := errors.New("shard2 disk full")
	g2Txn := &recordingTransactional{
		errs: []error{failErr},
	}

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
		2: {Txn: g2Txn},
	}, 1, NewHLC(), nil)

	_, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.Error(t, err)
	// Both groups should still have been called.
	require.Len(t, g1Txn.requests, 1)
	require.Len(t, g2Txn.requests, 1)
}

// TestShardedCoordinator_DelPrefixSingleShard verifies broadcast works with
// a single shard group.
func TestShardedCoordinator_DelPrefixSingleShard(t *testing.T) {
	t.Parallel()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	g1Txn := &recordingTransactional{
		responses: []*TransactionResponse{{CommitIndex: 42}},
	}

	coord := NewShardedCoordinator(engine, map[uint64]*ShardGroup{
		1: {Txn: g1Txn},
	}, 1, NewHLC(), nil)

	resp, err := coord.Dispatch(context.Background(), &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(42), resp.CommitIndex)
	require.Len(t, g1Txn.requests, 1)
}

// TestShardedCoordinator_DelPrefixIntegration uses real raft instances to
// verify that DEL_PREFIX actually deletes data across multiple shards.
func TestShardedCoordinator_DelPrefixIntegration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	s1 := newNativeRaftTestStore(t)
	r1, stop1 := newSingleRaft(t, "dp-g1", NewKvFSMWithHLC(s1, NewHLC()))
	t.Cleanup(stop1)

	s2 := newNativeRaftTestStore(t)
	r2, stop2 := newSingleRaft(t, "dp-g2", NewKvFSMWithHLC(s2, NewHLC()))
	t.Cleanup(stop2)

	e1 := r1
	e2 := r2
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: s1, Txn: NewLeaderProxyWithEngine(e1)},
		2: {Engine: e2, Store: s2, Txn: NewLeaderProxyWithEngine(e2)},
	}

	shardStore := NewShardStore(engine, groups)
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), shardStore)

	// Write keys into both shards.
	_, err := coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("b"), Value: []byte("v1")},
		},
	})
	require.NoError(t, err)

	_, err = coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("x"), Value: []byte("v2")},
		},
	})
	require.NoError(t, err)

	// Confirm both keys are readable.
	readTS := shardStore.LastCommitTS()
	v, err := shardStore.GetAt(ctx, []byte("b"), readTS)
	require.NoError(t, err)
	require.Equal(t, "v1", string(v))

	v, err = shardStore.GetAt(ctx, []byte("x"), readTS)
	require.NoError(t, err)
	require.Equal(t, "v2", string(v))

	// Dispatch DEL_PREFIX with nil key (flush all).
	_, err = coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.NoError(t, err)

	// Both keys should now be deleted (tombstoned).
	readTS = shardStore.LastCommitTS()
	_, err = shardStore.GetAt(ctx, []byte("b"), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "key 'b' should be deleted after DEL_PREFIX")

	_, err = shardStore.GetAt(ctx, []byte("x"), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "key 'x' should be deleted after DEL_PREFIX")
}

// TestShardedCoordinator_DelPrefixPreservesTxnKeys verifies that transaction-
// internal keys (!txn|*) are not deleted by DEL_PREFIX.
func TestShardedCoordinator_DelPrefixPreservesTxnKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)

	s1 := newNativeRaftTestStore(t)
	r1, stop1 := newSingleRaft(t, "dp-txn-g1", NewKvFSMWithHLC(s1, NewHLC()))
	t.Cleanup(stop1)

	e1 := r1
	groups := map[uint64]*ShardGroup{
		1: {Engine: e1, Store: s1, Txn: NewLeaderProxyWithEngine(e1)},
	}
	shardStore := NewShardStore(engine, groups)
	coord := NewShardedCoordinator(engine, groups, 1, NewHLC(), shardStore)

	// Write a user key via the coordinator.
	_, err := coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: Put, Key: []byte("user-key"), Value: []byte("user-val")},
		},
	})
	require.NoError(t, err)

	// Write a txn-internal key directly into the store to simulate leftover
	// transaction metadata. PutAt bypasses raft but lets us verify the FSM's
	// exclude-prefix logic in isolation.
	txnKey := []byte(TxnKeyPrefix + "cmt|simulated")
	err = s1.PutAt(ctx, txnKey, []byte("commit-record"), shardStore.LastCommitTS(), 0)
	require.NoError(t, err)

	readTS := shardStore.LastCommitTS()
	_, err = shardStore.GetAt(ctx, []byte("user-key"), readTS)
	require.NoError(t, err)
	_, err = s1.GetAt(ctx, txnKey, readTS)
	require.NoError(t, err)

	// DEL_PREFIX (flush all) should delete user keys but not txn-internal keys.
	_, err = coord.Dispatch(ctx, &OperationGroup[OP]{
		Elems: []*Elem[OP]{
			{Op: DelPrefix, Key: nil},
		},
	})
	require.NoError(t, err)

	readTS = shardStore.LastCommitTS()
	_, err = shardStore.GetAt(ctx, []byte("user-key"), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound, "user key should be deleted")

	// The txn-internal key should still be accessible.
	v, err := s1.GetAt(ctx, txnKey, readTS)
	require.NoError(t, err, "txn-internal key should survive DEL_PREFIX")
	require.Equal(t, "commit-record", string(v))
}
