package kv

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestShardStoreCommittedTimestampFloorForKeysSkipsUnrelatedUnavailableGroup(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes: []distribution.RouteDescriptor{
			{RouteID: 1, Start: []byte("a"), End: []byte("m"), GroupID: 1, State: distribution.RouteStateActive},
			{RouteID: 2, Start: []byte("m"), End: []byte("z"), GroupID: 2, State: distribution.RouteStateActive},
		},
	}))
	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("apple"), []byte("v"), 42, 0))
	shards := NewShardStore(engine, map[uint64]*ShardGroup{
		1: {Engine: &recordingTSOEngine{state: raftengine.StateLeader}, Store: local},
		2: {Engine: &recordingTSOEngine{state: raftengine.StateFollower}, Store: store.NewMVCCStore()},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	floor, err := shards.CommittedTimestampFloorForKeys(context.Background(), [][]byte{[]byte("apple"), []byte("apricot")})
	require.NoError(t, err)
	require.Equal(t, uint64(42), floor)
	proofFloor, targets, err := shards.CommittedTimestampFloorForKeysWithTargets(context.Background(), [][]byte{[]byte("apple"), []byte("apricot")})
	require.NoError(t, err)
	require.Equal(t, floor, proofFloor)
	require.Equal(t, []ReadFenceTarget{{GroupID: 1}}, targets)
	_, err = shards.CommittedTimestampFloorForKeys(context.Background(), [][]byte{[]byte("apple"), []byte("yak")})
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
}

type blockingFloorRawKVServer struct {
	pb.UnimplementedRawKVServer

	ts      uint64
	started chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (s *blockingFloorRawKVServer) RawLatestCommitTS(ctx context.Context, req *pb.RawLatestCommitTSRequest) (*pb.RawLatestCommitTSResponse, error) {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return &pb.RawLatestCommitTSResponse{
			Ts:           s.ts,
			Exists:       true,
			GroupId:      req.GetGroupId(),
			LeaderFenced: true,
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestShardStoreGlobalCommittedTimestampFloorUsesEveryGroupLeader(t *testing.T) {
	t.Parallel()

	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("local"), []byte("v"), 42, 0))
	remote := &fakeRawKVServer{
		latestResp: &pb.RawLatestCommitTSResponse{
			Ts:           99,
			Exists:       true,
			GroupId:      2,
			LeaderFenced: true,
		},
		wantLatestGroupID: 2,
	}
	addr := startRawKVServer(t, remote)

	groups := map[uint64]*ShardGroup{
		0: {Engine: &recordingTSOEngine{state: raftengine.StateFollower}},
		1: {
			Engine: &recordingTSOEngine{state: raftengine.StateLeader},
			Store:  local,
		},
		2: {
			Engine: &recordingTSOEngine{
				state:  raftengine.StateFollower,
				leader: raftengine.LeaderInfo{Address: addr},
			},
			Store: store.NewMVCCStore(),
		},
	}
	shards := NewShardStore(nil, groups)
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	floor, err := shards.GlobalCommittedTimestampFloor(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(99), floor)
}

type interruptedFloorServer struct {
	pb.UnimplementedRawKVServer
	calls     atomic.Int32
	firstCode codes.Code
	second    *pb.RawLatestCommitTSResponse
}

func (s *interruptedFloorServer) RawLatestCommitTS(_ context.Context, _ *pb.RawLatestCommitTSRequest) (*pb.RawLatestCommitTSResponse, error) {
	if s.calls.Add(1) == 1 || s.second == nil {
		return nil, status.Error(s.firstCode, "read watermark interrupted")
	}
	return s.second, nil
}

func TestCommittedFloorAfterInterruptedRead(t *testing.T) {
	fenced := &pb.RawLatestCommitTSResponse{Ts: 99, Exists: true, GroupId: 2, LeaderFenced: true}
	for _, tc := range []struct {
		name   string
		code   codes.Code
		second *pb.RawLatestCommitTSResponse
		calls  int32
		want   uint64
	}{
		{"reconnected", codes.Unavailable, fenced, 2, 99},
		{"still unavailable", codes.Unavailable, nil, 2, 0},
		{"wrong group after reconnect", codes.Unavailable, &pb.RawLatestCommitTSResponse{Ts: 99, GroupId: 3, LeaderFenced: true}, 2, 0},
		{"missing fence after reconnect", codes.Unavailable, &pb.RawLatestCommitTSResponse{Ts: 99, GroupId: 2}, 2, 0},
		{"permission denied", codes.PermissionDenied, fenced, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := &interruptedFloorServer{firstCode: tc.code, second: tc.second}
			addr := startRawKVServer(t, server)
			shards := NewShardStore(nil, map[uint64]*ShardGroup{2: {
				Engine: &recordingTSOEngine{state: raftengine.StateFollower, leader: raftengine.LeaderInfo{Address: addr}},
				Store:  store.NewMVCCStore(),
			}})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })
			floor, err := shards.GlobalCommittedTimestampFloor(t.Context())
			if tc.want == 0 {
				require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, floor)
			require.Equal(t, tc.calls, server.calls.Load())
		})
	}
}

func TestShardStoreGlobalCommittedTimestampFloorRejectsUnfencedRemoteResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		resp *pb.RawLatestCommitTSResponse
	}{
		{
			name: "legacy response",
			resp: &pb.RawLatestCommitTSResponse{Ts: 99, Exists: true},
		},
		{
			name: "wrong group echo",
			resp: &pb.RawLatestCommitTSResponse{
				Ts:           99,
				Exists:       true,
				GroupId:      3,
				LeaderFenced: true,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			remote := &fakeRawKVServer{
				latestResp:        tc.resp,
				wantLatestGroupID: 2,
			}
			addr := startRawKVServer(t, remote)

			shards := NewShardStore(nil, map[uint64]*ShardGroup{
				2: {
					Engine: &recordingTSOEngine{
						state:  raftengine.StateFollower,
						leader: raftengine.LeaderInfo{Address: addr},
					},
					Store: store.NewMVCCStore(),
				},
			})
			t.Cleanup(func() { require.NoError(t, shards.Close()) })

			_, err := shards.GlobalCommittedTimestampFloor(context.Background())
			require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
			require.ErrorIs(t, err, ErrTSOProtocolUnsupported)
		})
	}
}

func TestShardStoreGroupCommittedTimestampFloorRequiresLocalLeadership(t *testing.T) {
	t.Parallel()

	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("stale"), []byte("v"), 77, 0))
	engine := &recordingTSOEngine{state: raftengine.StateFollower}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {Engine: engine, Store: local},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	_, err := shards.GroupCommittedTimestampFloor(context.Background(), 1)
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)

	engine.mu.Lock()
	engine.state = raftengine.StateLeader
	engine.mu.Unlock()
	floor, err := shards.GroupCommittedTimestampFloor(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(77), floor)
}

func TestShardStoreGroupCommittedTimestampFloorBoundsLocalReadIndex(t *testing.T) {
	t.Parallel()

	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("local"), []byte("v"), 88, 0))
	deadlineSeen := false
	engine := &recordingTSOEngine{
		state: raftengine.StateLeader,
		readIndex: func(ctx context.Context) (uint64, error) {
			_, deadlineSeen = ctx.Deadline()
			return 0, nil
		},
	}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {Engine: engine, Store: local},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	floor, err := shards.GroupCommittedTimestampFloor(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(88), floor)
	require.True(t, deadlineSeen, "local TSO floor ReadIndex must be bounded even when caller has no deadline")
}

func TestShardStoreGroupCommittedTimestampFloorPreservesLeadershipTransfer(t *testing.T) {
	t.Parallel()

	engine := &recordingTSOEngine{
		state: raftengine.StateLeader,
		readIndex: func(context.Context) (uint64, error) {
			return 0, raftengine.ErrLeadershipTransferInProgress
		},
	}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {Engine: engine, Store: store.NewMVCCStore()},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	floor, err := shards.GlobalCommittedTimestampFloor(t.Context())
	require.Zero(t, floor)
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
	require.ErrorIs(t, err, raftengine.ErrLeadershipTransferInProgress)
}

func TestShardStoreGlobalCommittedTimestampFloorQueriesGroupsConcurrently(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	started1 := make(chan struct{})
	started2 := make(chan struct{})
	addr1 := startRawKVServer(t, &blockingFloorRawKVServer{
		ts: 11, started: started1, release: release,
	})
	addr2 := startRawKVServer(t, &blockingFloorRawKVServer{
		ts: 22, started: started2, release: release,
	})

	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {
			Engine: &recordingTSOEngine{state: raftengine.StateFollower, leader: raftengine.LeaderInfo{Address: addr1}},
			Store:  store.NewMVCCStore(),
		},
		2: {
			Engine: &recordingTSOEngine{state: raftengine.StateFollower, leader: raftengine.LeaderInfo{Address: addr2}},
			Store:  store.NewMVCCStore(),
		},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	type result struct {
		floor uint64
		err   error
	}
	resultCh := make(chan result, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	go func() {
		floor, err := shards.GlobalCommittedTimestampFloor(ctx)
		resultCh <- result{floor: floor, err: err}
	}()

	requireChannelClosed(t, started1)
	requireChannelClosed(t, started2)
	close(release)

	got := <-resultCh
	require.NoError(t, got.err)
	require.Equal(t, uint64(22), got.floor)
}

func requireChannelClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for concurrent TSO floor request")
	}
}

func TestShardStoreGlobalCommittedTimestampFloorFailsWithoutGroupLeader(t *testing.T) {
	t.Parallel()

	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("stale"), []byte("v"), 7, 0))
	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {
			Engine: &recordingTSOEngine{state: raftengine.StateFollower},
			Store:  local,
		},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	_, err := shards.GlobalCommittedTimestampFloor(context.Background())
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
}

func TestShardStoreGlobalCommittedTimestampFloorFailsWithoutRaftEngine(t *testing.T) {
	t.Parallel()

	local := store.NewMVCCStore()
	require.NoError(t, local.PutAt(context.Background(), []byte("unfenced"), []byte("v"), 11, 0))
	shards := NewShardStore(nil, map[uint64]*ShardGroup{
		1: {Store: local},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })

	_, err := shards.GlobalCommittedTimestampFloor(context.Background())
	require.ErrorIs(t, err, ErrTSOCommitFloorUnavailable)
	require.ErrorContains(t, err, "no raft engine")
}

func TestDynamoTableScanFenceUsesPointRoute(t *testing.T) {
	engine := distribution.NewEngine()
	require.NoError(t, engine.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, End: []byte("!ddb|route|"), GroupID: 1, State: distribution.RouteStateActive},
		{RouteID: 2, Start: []byte("!ddb|route|"), GroupID: 2, State: distribution.RouteStateActive},
	}}))
	local := store.NewMVCCStore()
	shards := NewShardStore(engine, map[uint64]*ShardGroup{
		1: {Engine: &recordingTSOEngine{state: raftengine.StateFollower}, Store: store.NewMVCCStore()},
		2: {Engine: &recordingTSOEngine{state: raftengine.StateLeader}, Store: local},
	})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	for _, family := range []string{DynamoItemPrefix, DynamoSealPrefix, DynamoGSIPrefix} {
		start := []byte(family + "orders|generation|partition|")
		targets := shards.ReadFenceTargetsForRange(start, prefixScanEnd(start))
		require.Len(t, targets, 1)
		require.Equal(t, uint64(2), targets[0].GroupID, family)
		// Broad scans spanning tables retain their actual route coverage.
		broad := shards.ReadFenceTargetsForRange([]byte(family), prefixScanEnd([]byte(family)))
		require.Len(t, broad, 1)
		rawRoutes := engine.GetIntersectingRoutes([]byte(family), prefixScanEnd([]byte(family)))
		require.Equal(t, rawRoutes[0].GroupID, broad[0].GroupID)
		require.Nil(t, dynamoScanRouteKey([]byte(family), prefixScanEnd([]byte(family))))
		require.Nil(t, dynamoScanRouteKey(start, nil))
		require.Nil(t, dynamoScanRouteKey(start, []byte(family+"other|")))
		key := append(append([]byte{}, start...), 'a')
		require.NoError(t, local.PutAt(t.Context(), key, []byte("value"), 42, 0))
		request := NewReadRequest(t.Context(), nil, shards, nil)
		snapshot, err := request.Latest(request.Context(), "table scan", []byte(DynamoTableMetaPrefix+"orders"))
		require.NoError(t, err)
		rows, err := request.Scan(request.Context(), snapshot, start, prefixScanEnd(start), 10)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, key, rows[0].Key)
		reverse, err := request.ReverseScan(request.Context(), snapshot, start, prefixScanEnd(start), 10)
		require.NoError(t, err)
		require.Len(t, reverse, 1)
		require.Equal(t, key, reverse[0].Key)
		request.Close()
	}
}

func TestAuthoritativeGroupFloorAdmitsLocalLeaderRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const groupID = 2
	type floorAdmissionContextKey struct{}
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("local"), []byte("v"), 88, 0))
	readIndexCalls := 0
	engine := &recordingTSOEngine{
		state: raftengine.StateLeader,
		readIndex: func(ctx context.Context) (uint64, error) {
			readIndexCalls++
			require.Equal(t, uint64(groupID), ctx.Value(floorAdmissionContextKey{}))
			return 0, nil
		},
	}
	shards := NewShardStore(nil, map[uint64]*ShardGroup{groupID: {Engine: engine, Store: st}})
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	finished := false
	shards.SetOperationAdmission(func(ctx context.Context, id uint64, purpose AdmissionPurpose) (context.Context, func(error) error, error) {
		require.Equal(t, uint64(groupID), id)
		require.Equal(t, AdmissionData, purpose)
		return context.WithValue(ctx, floorAdmissionContextKey{}, id), func(err error) error {
			require.Equal(t, 1, readIndexCalls)
			finished = true
			return err
		}, nil
	})

	floor, err := shards.AuthoritativeGroupCommittedTimestampFloor(ctx, groupID)
	require.NoError(t, err)
	require.Equal(t, uint64(88), floor)
	require.True(t, finished)
}
