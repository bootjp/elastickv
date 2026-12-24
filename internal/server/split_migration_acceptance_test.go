package server

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/distribution/autosplit"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/serverwiring"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

func TestSplitMigrationThreeNodeTwoGroupAcceptance(t *testing.T) {
	flags := enableMigrationRuntimeFlags(t)
	cert, certKey := writeSelfSignedCert(t)
	require.NoError(t, internalutil.ConfigureGRPCTLS(cert, cert, certKey))
	t.Cleanup(func() { require.NoError(t, internalutil.ConfigureGRPCTLS("", "", "")) })
	token := "split-migration-acceptance-token"
	path := filepath.Join(t.TempDir(), "migration-token")
	require.NoError(t, os.WriteFile(path, []byte(token), 0o600))
	flags.SplitMigrationTokenFile = path
	_, auth, err := configureAdminService(flags, false, adapter.NodeIdentity{}, nil, nil)
	require.NoError(t, err)
	migration := bootstrapE2EMigrationConfig{flags: flags, auth: auth, token: token, readWatermarkAdvance: true}
	groupIDs := []uint64{1, 2}
	endpoints, listeners := allocateBootstrapE2EMultiGroupEndpoints(t, 3, groupIDs)
	groupPeers := bootstrapGroupPeersArg(endpoints, groupIDs)
	// Redis may read legacy collection rows from the catalog group even
	// when the current route is owned by the destination group.
	var redisAddresses []string
	for _, endpoint := range endpoints {
		for _, groupID := range groupIDs {
			redisAddresses = append(redisAddresses, endpoint.raftAddrs[groupID]+"="+endpoint.redisAddr)
		}
	}
	for i := range endpoints {
		endpoints[i].raftRedisMap = strings.Join(redisAddresses, ",")
	}
	nodes := make([]*bootstrapE2ENode, 0, len(endpoints))
	for i := range endpoints {
		node, startErr := startBootstrapE2EMultiGroupNode(t.TempDir(), endpoints[i], listeners[i], true, groupIDs, groupPeers, noderuntime.RaftEngineEtcd, migration)
		require.NoError(t, startErr)
		nodes = append(nodes, node)
	}
	t.Cleanup(func() { closeBootstrapE2ENodes(t, nodes) })
	waitForMultiGroupBootstrapClusterConfig(t, nodes, endpoints, groupIDs, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	leader := waitForGroupLeader(t, nodes, 1, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	startBootstrapMultiGroupFenceGC(t, nodes)

	assertBootstrapSplitMigrationCapabilities(t, endpoints, groupIDs)

	clients := make([]pb.RawKVClient, 0, len(endpoints))
	conns := make([]*grpc.ClientConn, 0, len(endpoints))
	for _, endpoint := range endpoints {
		conn, dialErr := grpc.NewClient(endpoint.raftAddrs[1], internalutil.GRPCDialOptions()...)
		require.NoError(t, dialErr)
		conns = append(conns, conn)
		clients = append(clients, pb.NewRawKVClient(conn))
	}
	t.Cleanup(func() { closeGRPCConns(conns) })
	key, value := []byte("z-migrated-key"), []byte("migrated-value")
	require.Eventually(t, func() bool { return rawPutWithTimeout(clients[leader], key, value) == nil }, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	const redisKey = "z-migrated-list"
	const redisCounter = "z-migrated-counter"
	redisClients := bootstrapSplitRedisClients(t, endpoints)
	appendBootstrapSplitRedisTxn(t, redisClients[leader], redisKey, "before", 1)
	counterCtx, closeCounter := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
	counterErr := redisClients[leader].Set(counterCtx, redisCounter, "41", 0).Err()
	closeCounter()
	require.NoError(t, counterErr)
	snapshot, err := nodes[leader].distCatalog.Snapshot(t.Context())
	require.NoError(t, err)
	require.Len(t, snapshot.Routes, 1)
	fence := []byte("!redis|txn-wide-list|z-migrated-key")
	fenceTS := retireBootstrapMigrationFence(t, nodes, 1, fence)
	result, err := (serverwiring.DistributionSplitter{Server: nodes[leader].distServer}).SplitRange(t.Context(), autosplit.SplitRequest{
		ExpectedCatalogVersion: snapshot.Version, RouteID: snapshot.Routes[0].RouteID,
		SplitKey: []byte("m"), TargetGroupID: 2,
	})
	require.NoError(t, err)
	require.NotZero(t, result.JobID)
	t.Cleanup(func() { logSplitMigrationAcceptanceFailure(t, nodes) })
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		jobs, getErr := nodes[leader].distCatalog.ListSplitJobs(context.Background())
		require.NoError(c, getErr)
		for _, job := range jobs {
			if job.JobID == result.JobID {
				require.Equal(c, distribution.SplitJobPhaseDone, job.Phase,
					"job %d phase=%d branch=%s cutover_version=%d fence_ts=%d split_key=%x preflight=%d/%d promotion=%t promotion_ts=%d target_ack=%x source_ack=%x read_drain=%x source_cutover_read_fence_ack=%x target_staged_readiness_ack=%x cleanup_cursor=%x retention_pin=%d updated=%d last_error=%q", job.JobID, job.Phase, splitMigrationAcceptanceCleanupBranch(job), job.CutoverVersion, job.FenceTS, job.SplitKey,
					countCompletedMigrationBrackets(job.TransferPreflightProgress), len(job.TransferPreflightProgress), job.TargetPromotionDone,
					job.PromotionCompletedTS, job.TargetClearedDescriptorAckCursor, job.SourceCutoverAckCursor, job.SourceReadDrainCursor,
					job.SourceCutoverReadFenceAckCursor, job.TargetStagedReadinessAckCursor, job.Cursor, job.SourceRetentionPinTS, job.UpdatedAtMs, job.LastError)
				return
			}
		}
		require.Fail(c, "split job missing", "job %d not in %+v", result.JobID, jobs)
	}, 5*time.Minute, 200*time.Millisecond)
	assertBootstrapSplitMigrationDataMoved(t, nodes, key, value)
	assertBootstrapMigratedFence(t, nodes, fence, fenceTS)
	got, err := rawGetWithTimeout(clients[leader], key, bootstrapE2ERPCRequestTimeout)
	require.NoError(t, err)
	require.True(t, got.Exists)
	require.Equal(t, value, got.Value)

	// The destination has no local catalog. Retirement on its now-stable
	// range must use its applied ownership evidence.
	targetFence := []byte("!redis|txn-wide-list|z-new-fence")
	targetFenceTS := retireBootstrapMigrationFence(t, nodes, 2, targetFence)
	require.Greater(t, targetFenceTS, fenceTS)
	assertBootstrapMigratedFence(t, nodes, targetFence, targetFenceTS)
	assertBootstrapSplitRedisAfterMove(t, nodes, endpoints, redisClients, redisKey, redisCounter)
}

func bootstrapSplitRedisClients(t *testing.T, endpoints []bootstrapE2EMultiGroupEndpoint) []*redis.Client {
	t.Helper()
	clients := make([]*redis.Client, 0, len(endpoints))
	for _, ep := range endpoints {
		client := redis.NewClient(&redis.Options{
			Addr: ep.redisAddr, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
			ContextTimeoutEnabled: true,
		})
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		clients = append(clients, client)
	}
	return clients
}

func appendBootstrapSplitRedisTxn(t *testing.T, client *redis.Client, key, value string, length int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
	defer cancel()
	tx := client.TxPipeline()
	appendOp := tx.RPush(ctx, key, value)
	_, err := tx.Exec(ctx)
	require.NoError(t, err, "Redis EXEC for %s", key)
	require.Equal(t, length, appendOp.Val())
}

func assertBootstrapSplitRedisAfterMove(t *testing.T, nodes []*bootstrapE2ENode, endpoints []bootstrapE2EMultiGroupEndpoint,
	clients []*redis.Client, key, counter string,
) {
	t.Helper()
	const groupID = 2
	leader := waitForGroupLeader(t, nodes, groupID, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	route, ok := nodes[leader].distEngine.GetRoute(kv.RouteKey([]byte(key)))
	require.True(t, ok)
	require.EqualValues(t, groupID, route.GroupID)

	require.Equal(t, []string{"before"}, bootstrapSplitRedisRange(t, clients[leader], key))
	appendBootstrapSplitRedisTxn(t, clients[leader], key, "after", 2)

	catalogLeader := waitForGroupLeader(t, nodes, 1, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	target := (leader + 1) % len(nodes)
	if target == catalogLeader {
		target = (target + 1) % len(nodes)
	}
	admin, ok := nodes[leader].engineForGroup(groupID).(raftengine.Admin)
	require.True(t, ok)
	transferCtx, stop := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer stop()
	require.NoError(t, admin.TransferLeadershipToServer(transferCtx, endpoints[target].id, endpoints[target].raftAddrs[groupID]))
	waitForGroupLeaderOnNode(t, nodes, groupID, target, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	require.Eventually(t, func() bool {
		return nodes[leader].coordinate.RaftLeaderForGroup(groupID) == endpoints[target].raftAddrs[groupID]
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)

	// Enter via the old leader. EXEC must follow the new logical owner.
	appendBootstrapSplitRedisTxn(t, clients[leader], key, "after-transfer", 3)
	writeCtx, finish := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
	length, err := clients[target].RPush(writeCtx, key, "direct-write").Result()
	finish()
	require.NoError(t, err)
	require.EqualValues(t, 4, length)
	require.Equal(t, []string{"before", "after", "after-transfer", "direct-write"}, bootstrapSplitRedisRange(t, clients[leader], key))

	fresh := key + "-new"
	require.Empty(t, bootstrapSplitRedisRange(t, clients[catalogLeader], fresh))
	appendBootstrapSplitRedisTxn(t, clients[catalogLeader], fresh, "created-after-split", 1)
	require.Equal(t, []string{"created-after-split"}, bootstrapSplitRedisRange(t, clients[catalogLeader], fresh))

	incrCtx, cancelIncr := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
	defer cancelIncr()
	tx := clients[catalogLeader].TxPipeline()
	incr := tx.Incr(incrCtx, counter)
	_, err = tx.Exec(incrCtx)
	require.NoError(t, err, "Redis EXEC with INCR after migration")
	require.EqualValues(t, 42, incr.Val())
	assertConcurrentBootstrapSplitRedisAppends(t, clients[catalogLeader], clients[target], fresh)
}

func assertConcurrentBootstrapSplitRedisAppends(t *testing.T, entry, owner *redis.Client, key string) {
	t.Helper()
	var lengths [2]int64
	var work errgroup.Group
	start := make(chan struct{})
	for i, client := range []*redis.Client{entry, owner} {
		work.Go(func() error {
			<-start
			ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
			defer cancel()
			tx := client.TxPipeline()
			appendOp := tx.RPush(ctx, key, fmt.Sprintf("concurrent-%d", i))
			if _, err := tx.Exec(ctx); err != nil {
				return err
			}
			lengths[i] = appendOp.Val()
			return nil
		})
	}
	close(start)
	require.NoError(t, work.Wait())
	require.ElementsMatch(t, []int64{2, 3}, lengths[:])
	items := bootstrapSplitRedisRange(t, entry, key)
	require.Len(t, items, 3)
	require.Equal(t, "created-after-split", items[0])
	for i, length := range lengths {
		require.Equal(t, fmt.Sprintf("concurrent-%d", i), items[length-1])
	}
}

func bootstrapSplitRedisRange(t *testing.T, client *redis.Client, key string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
	defer cancel()
	got, err := client.LRange(ctx, key, 0, -1).Result()
	require.NoError(t, err, "Redis LRANGE for %s", key)
	return got
}

func startBootstrapMultiGroupFenceGC(t *testing.T, nodes []*bootstrapE2ENode) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	t.Setenv(multiGroupRedisFenceGCEnv, "true")
	var workers errgroup.Group
	cfg := noderuntime.RuntimeConfig{Groups: []noderuntime.GroupSpec{{ID: 1}, {ID: 2}}, DefaultGroup: 1, Engine: nodes[0].distEngine}
	for _, node := range nodes {
		startRedisFenceGC(ctx, &workers, cfg, map[uint64]*kv.ShardGroup{
			1: {Engine: node.engineForGroup(1), Store: node.runtimes[0].Store},
			2: {Engine: node.engineForGroup(2), Store: node.runtimes[1].Store},
		}, nil)
	}
	t.Cleanup(func() {
		stop()
		require.NoError(t, workers.Wait())
	})
}

func retireBootstrapMigrationFence(t *testing.T, nodes []*bootstrapE2ENode, groupID uint64, fence []byte) uint64 {
	t.Helper()
	ctx := t.Context()
	leader := waitForGroupLeader(t, nodes, groupID, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	engine, local := nodes[leader].engineForGroup(groupID), nodes[leader].runtimes[groupID-1].Store
	reader, ok := local.(store.RedisFenceGCStateReader)
	require.True(t, ok)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		progress, err := reader.RedisFenceGCProgress(ctx)
		require.NoError(c, err)
		require.Positive(c, progress.Sequence)
	}, 15*time.Second, 50*time.Millisecond)

	txn := kv.NewTransactionWithProposer(engine)
	defer txn.Close()
	start := local.LastCommitTS() + 1
	fenceTS := start + 1
	version := nodes[leader].distEngine.Version()
	_, err := txn.Commit(ctx, []*pb.Request{bootstrapMigrationFenceTxn(pb.Phase_NONE, fence, nil, []byte(store.RedisFenceValue), start, fenceTS, version)})
	require.NoError(t, err)
	for _, node := range nodes {
		local := node.runtimes[groupID-1].Store
		retention, ok := local.(store.RetentionController)
		require.True(t, ok)
		retention.SetMinRetainedTS(fenceTS)
	}
	// The GC worker scans every two seconds and can need additional Raft
	// capability checks under the race detector. Keep the physical removal
	// assertion, but allow bounded convergence after raising retention.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		progress, err := reader.RedisFenceGCProgress(ctx)
		require.NoError(c, err)
		require.Equal(c, fenceTS, progress.ReadFloor, "fence GC progress=%+v", progress)
		for _, node := range nodes {
			local := node.runtimes[groupID-1].Store
			require.GreaterOrEqual(c, local.LastCommitTS(), fenceTS)
			found, err := local.CommittedVersionAt(ctx, fence, fenceTS)
			require.NoError(c, err)
			require.False(c, found, "every replica must physically remove the fence")
		}
	}, 60*time.Second, 100*time.Millisecond)
	return fenceTS
}

func assertBootstrapMigratedFence(t *testing.T, nodes []*bootstrapE2ENode, fence []byte, fenceTS uint64) {
	t.Helper()
	const targetGroup = 2
	for _, node := range nodes {
		route, found := node.distEngine.GetRoute(kv.RouteKey(fence))
		require.True(t, found)
		require.EqualValues(t, targetGroup, route.GroupID)
		target := node.runtimes[1].Store
		found, err := target.CommittedVersionAt(t.Context(), fence, fenceTS)
		require.NoError(t, err)
		require.False(t, found)
		latest, exists, err := target.LatestCommitTS(t.Context(), fence)
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, fenceTS, latest, "every target replica must retain virtual conflict evidence")
	}
	target := nodes[waitForGroupLeader(t, nodes, targetGroup, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)]
	local := target.runtimes[1].Store
	txn := kv.NewTransactionWithProposer(target.engineForGroup(targetGroup))
	defer txn.Close()
	version := target.distEngine.Version()
	key := append(bytes.Clone(kv.RouteKey(fence)), []byte("-checked-write")...)
	for _, phase := range []pb.Phase{pb.Phase_NONE, pb.Phase_PREPARE} {
		req := bootstrapMigrationFenceTxn(phase, key, fence, []byte("stale"), fenceTS-1, local.LastCommitTS()+1, version)
		_, err := txn.Commit(t.Context(), []*pb.Request{req})
		require.ErrorIs(t, err, store.ErrWriteConflict, "phase %s", phase)
	}
	_, err := local.GetAt(t.Context(), key, math.MaxUint64)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	start := local.LastCommitTS()
	req := bootstrapMigrationFenceTxn(pb.Phase_NONE, key, fence, []byte("fresh"), start, start+1, version)
	_, err = txn.Commit(t.Context(), []*pb.Request{req})
	require.NoError(t, err)
	value, err := local.GetAt(t.Context(), key, math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, []byte("fresh"), value)
}

func bootstrapMigrationFenceTxn(phase pb.Phase, key, read, value []byte, start, commit, version uint64) *pb.Request {
	req := &pb.Request{IsTxn: true, Phase: phase, Ts: start, ObservedRouteVersion: version, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: key, CommitTS: commit, LockTTLms: 3000})},
		{Op: pb.Op_PUT, Key: key, Value: value},
	}}
	if len(read) != 0 {
		req.ReadKeys = [][]byte{read}
	}
	return req
}

func assertBootstrapSplitMigrationCapabilities(t *testing.T, endpoints []bootstrapE2EMultiGroupEndpoint, groupIDs []uint64) {
	t.Helper()
	for _, endpoint := range endpoints {
		for _, groupID := range groupIDs {
			conn, dialErr := grpc.NewClient(endpoint.raftAddrs[groupID], internalutil.GRPCDialOptions()...)
			require.NoError(t, dialErr)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				capability, probeErr := pb.NewDistributionClient(conn).GetSplitMigrationCapability(ctx, &pb.GetSplitMigrationCapabilityRequest{})
				require.NoError(c, probeErr)
				require.True(c, capability.GetMigrationCapable(), "peer %s group %d capability: %+v", endpoint.id, groupID, capability)
			}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		}
	}
}

func logSplitMigrationAcceptanceFailure(t *testing.T, nodes []*bootstrapE2ENode) {
	t.Helper()
	if !t.Failed() {
		return
	}
	for _, node := range nodes {
		route, found := node.distEngine.GetRoute([]byte("m"))
		t.Logf("node=%s target_route_found=%t target_route=%+v", node.id, found, route)
		for _, rt := range node.runtimes {
			if rt.Spec.ID != 1 {
				continue
			}
			version, versionErr := rt.Store.GetAt(context.Background(), distribution.CatalogVersionKey(), math.MaxUint64)
			floor, floorErr := rt.Store.GetAt(context.Background(), distribution.CatalogDeltaFloorKey(), math.MaxUint64)
			delta, deltaErr := rt.Store.GetAt(context.Background(), distribution.CatalogDeltaKey(3), math.MaxUint64)
			t.Logf("node=%s engine_version=%d catalog_version=%x version_err=%v delta_floor=%x floor_err=%v delta_3=%x delta_err=%v", node.id, node.distEngine.Version(), version, versionErr, floor, floorErr, delta, deltaErr)
		}
	}
}

func assertBootstrapSplitMigrationDataMoved(t *testing.T, nodes []*bootstrapE2ENode, key, value []byte) {
	t.Helper()
	for _, node := range nodes {
		for _, rt := range node.runtimes {
			got, getErr := rt.Store.GetAt(t.Context(), key, math.MaxUint64)
			if rt.Spec.ID == 2 {
				require.NoError(t, getErr)
				require.Equal(t, value, got)
			} else {
				require.ErrorIs(t, getErr, store.ErrKeyNotFound)
			}
		}
	}
}

func splitMigrationAcceptanceCleanupBranch(job distribution.SplitJob) string {
	if job.Phase != distribution.SplitJobPhaseCleanup {
		return "not in cleanup"
	}
	if !job.TargetPromotionDone {
		return "target ownership acquire/promotion"
	}
	if !bytes.Equal(job.TargetClearedDescriptorAckCursor, []byte{1, 0xff, 0xff, 0xff, 0xff}) {
		return "target descriptor/metadata clear"
	}
	if !bytes.Equal(job.SourceCutoverAckCursor, []byte{1, 0xff, 0xff, 0xff, 0xff}) ||
		!bytes.Equal(job.SourceReadDrainCursor, []byte{1, 0xff, 0xff, 0xff, 0xff}) {
		return "source route-removal/read-drain voter barrier"
	}
	if !bytes.Equal(job.Cursor, []byte{2, 0xff, 0xff, 0xff, 0xff}) {
		return "source version cleanup"
	}
	if job.SourceRetentionPinTS != math.MaxUint64 {
		return "source metadata clear/retention release"
	}
	return "terminal history write"
}

func countCompletedMigrationBrackets(progress []distribution.SplitJobBracketProgress) int {
	count := 0
	for _, bracket := range progress {
		if bracket.Done {
			count++
		}
	}
	return count
}
