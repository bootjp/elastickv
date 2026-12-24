package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

const remoteV4TestToken = "protected-v4-migration-test-only"

func TestProtectedV4ProductionSplitAcrossCatalogPeers(t *testing.T) {
	artifacts := t.TempDir()
	var targetBase, targetConfig string
	var targetSpec noderuntime.GroupSpec
	openTarget, _ := stageTestV4HistoryParticipant(t, artifacts, 2, 1, func(base, config string, group noderuntime.GroupSpec) {
		targetBase, targetConfig, targetSpec = base, config, group
	})
	target := openTarget()
	target.close()

	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	identities, trust := prepareV4CatalogQuorum(t, base, artifacts)
	tsoBase := t.TempDir()
	tsoIdentities, _ := prepareV4DedicatedTSOQuorum(t, tsoBase)
	tsoMode := filepath.Join(tsoBase, "mode")
	require.NoError(t, os.WriteFile(tsoMode, []byte("legacy\n"), 0o600))
	tso := newV4DedicatedTSOPeers(tsoBase, tsoMode, tsoIdentities)
	nodes := make([]*multiEnablementProcess, len(identities))
	runners := make([]*adapter.DistributionServer, len(identities))
	routes := make([]*distribution.Engine, len(identities))
	var active []*multiEnablementProcess
	var remoteTarget *clusterbootstrap.GroupRuntime
	t.Cleanup(func() { multiEnablementStop(t, active) })
	for _, i := range []int{1, 2, 0} {
		identity := identities[i]
		var targetStore *clusterbootstrap.GroupBootstrapSpec
		if i == 0 {
			var err error
			targetStore, err = clusterbootstrap.LoadGroupBootstrapSpec(identity.id, targetSpec,
				noderuntime.GroupDataDir(targetBase, identity.id, targetSpec.ID, false), targetConfig)
			require.NoError(t, err)
		}
		node, runner, route, opened := startV4CatalogPeer(t, base, identity, targetBase, targetSpec, targetStore, &tso[i])
		active = append(active, node)
		nodes[i], runners[i], routes[i] = node, runner, route
		if opened != nil {
			remoteTarget = opened
		}
		if i == 2 {
			// Establish a catalog leader before the only target host joins.
			multiEnablementLeader(t, active)
		}
	}

	leader := multiEnablementLeader(t, nodes)
	require.NotNil(t, remoteTarget)
	for _, node := range nodes {
		groups := map[uint64]*kv.ShardGroup{1: node.shard}
		clusterbootstrap.StartBootstrapActivationWorkers(node.ctx, node.eg, []*clusterbootstrap.GroupRuntime{node.runtime}, groups)
	}
	multiEnablementAssertActivePolicy(t, nodes, v4TestBaseline(t, artifacts, 1))
	leaderIndex := slices.Index(nodes, leader)
	require.NotSame(t, nodes[0], leader, "the catalog leader must reach the target through its peer listener")
	enableV4CatalogQuorum(t, leader, identities, trust, artifacts)
	require.Eventually(t, remoteTarget.PublicReady, enablementE2EWait, 20*time.Millisecond)
	for _, node := range nodes {
		meta := testutil.RequireType[store.RaftControlMetadataStore](t, node.runtime.Store)
		require.Eventually(t, func() bool {
			_, err := store.ReadRouteActivationRecord(t.Context(), meta)
			return err == nil && node.runtime.PublicReady()
		}, enablementE2EWait, 20*time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	activateProtectedV4RedisPrefixFences(t, nodes, remoteTarget)
	phaseDFloor := activateV4DedicatedPhaseD(t, ctx, tso)
	assertV4PrepareDrainPending(t, ctx, nodes[0])
	for _, node := range nodes {
		runV4PrepareDrain(node)
	}
	waitForV4PrepareDrain(t, ctx, nodes[0], phaseDFloor)
	startV4RedisCatalogWatcher(nodes[0], routes[0])
	redisClients := bootstrapNetworkRedisClients(t, nodes)
	const redisList = "v4-moved-list"
	require.NoError(t, redisClients[leader].RPush(ctx, redisList, "first", "second").Err(), "seed Redis list through the protected source")
	expirySet, err := redisClients[leader].PExpire(ctx, redisList, 5*time.Minute).Result()
	require.NoError(t, err)
	require.True(t, expirySet)
	cfg := identities[leaderIndex].config
	tls := cfg.ClientTLS.Clone()
	tls.VerifyConnection = nativeV4TransferPin(cfg.Local.Key)
	conn, err := grpc.NewClient(cfg.Local.Address, grpc.WithTransportCredentials(credentials.NewTLS(tls)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewDistributionClient(conn)
	catalog := distribution.NewCatalogStore(leader.runtime.Store)
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	start := &pb.StartSplitMigrationRequest{RouteId: snapshot.Routes[0].RouteID, ExpectedCatalogVersion: snapshot.Version,
		TargetGroupId: remoteTarget.Spec.ID, SplitKey: []byte("m")}
	operator := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+remoteV4TestToken)
	job := startV4RemoteJob(t, operator, client, start)
	targetMeta := testutil.RequireType[store.RaftControlMetadataStore](t, remoteTarget.Store)
	sourceMeta := testutil.RequireType[store.RaftControlMetadataStore](t, leader.runtime.Store)
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		_, err := store.ReadV4TargetSeal(ctx, targetMeta, job.GetJobId(), 1)
		return err == nil
	})
	sourcePrepare, err := kv.ReadV4SourcePreparation(ctx, sourceMeta, job.GetJobId())
	require.NoError(t, err)
	targetRaw, err := store.ReadV4TargetPreparation(ctx, targetMeta, job.GetJobId())
	require.NoError(t, err)
	var targetPrepare kv.V4TargetPreparation
	require.NoError(t, decodeV4Step(targetRaw, &targetPrepare))
	_, err = client.AbandonSplitJob(operator, &pb.AbandonSplitJobRequest{JobId: job.GetJobId()})
	require.NoError(t, err)
	require.NoError(t, runners[leaderIndex].RunSplitJobRunnerOnce(ctx))
	require.NoError(t, runners[0].RunSplitJobRunnerOnce(ctx))
	aborted, err := protectedV4AbortResolver(leader.runtime)(ctx, job.GetJobId())
	require.NoError(t, err)
	assertV4ParticipantAborted(t, ctx, &enablementProtectedNode{runtime: leader.runtime}, aborted)
	assertV4ParticipantAborted(t, ctx, &enablementProtectedNode{runtime: remoteTarget}, aborted)
	_, err = store.ReadV4TargetSeal(ctx, targetMeta, job.GetJobId(), 1)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, _, err = store.ReadV4JobAllowances(ctx, sourceMeta, job.GetJobId(), sourcePrepare.ExportPlan)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, _, err = store.ReadV4JobAllowances(ctx, targetMeta, job.GetJobId(), targetPrepare.CapacityPlan)
	require.ErrorIs(t, err, store.ErrKeyNotFound)

	// ABORT leaves both children with the original owner. Split its right
	// child at a new boundary and use the released capacity for a fresh job.
	snapshot, err = catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.NoError(t, routes[leaderIndex].ApplySnapshot(snapshot))
	start = &pb.StartSplitMigrationRequest{RouteId: aborted.Cut.Source.RouteID,
		ExpectedCatalogVersion: snapshot.Version, TargetGroupId: remoteTarget.Spec.ID, SplitKey: []byte("n")}
	job = startV4RemoteJob(t, operator, client, start)
	require.Greater(t, job.GetJobId(), aborted.Cut.JobID)
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		_, err := distribution.ParticipantCommit(ctx, sourceMeta, job.GetJobId())
		if err == nil {
			require.NoError(t, runners[0].RunSplitJobRunnerOnce(ctx))
			_, err = distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
		}
		return err == nil
	})
	decision, err := distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
	require.NoError(t, err)
	key := []byte("v4-moved")
	binding, err := kv.AppliedGenerationLookup(migrationwire.Codec{})(ctx, remoteTarget.Store, decision.Cut.TargetGroup,
		decision.Target().RouteID, key, append([]byte("v4-moved"), 0))
	require.NoError(t, err)
	got, err := binding.GetAt(ctx, targetMeta, key, decision.Cut.FenceTS)
	require.NoError(t, err)
	require.Equal(t, []byte("held history"), got.Value)
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		return protectedV4RedisListPromoted(routes[leaderIndex], redisList, targetSpec.ID)
	})
	assertProtectedV4RedisPromotedList(t, ctx, nodes[0], routes[0], redisClients[nodes[0]], remoteTarget, redisList)
	runProtectedV4Jepsen(t, ctx, redisClients[nodes[0]])
	restartIndex := remoteTarget.Engine.Status().AppliedIndex
	require.Eventually(t, func() bool { return remoteTarget.Engine.Status().LastSnapshotIndex >= restartIndex },
		enablementE2EWait, 20*time.Millisecond, "snapshot includes Redis writes before restart")
	multiEnablementStop(t, nodes[:1])
	remoteTarget.Close()

	identity := identities[0]
	targetStore, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, targetSpec,
		noderuntime.GroupDataDir(targetBase, identity.id, targetSpec.ID, false), targetConfig)
	require.NoError(t, err)
	reopened, _, reopenedRoutes, reopenedTarget := startV4CatalogPeer(t, base, identity, targetBase, targetSpec, targetStore, &tso[0])
	active = append(active, reopened)
	revalidateReopenedV4PrepareDrain(t, ctx, reopened, reopenedTarget, &tso[0], phaseDFloor)
	assertProtectedV4RedisRecoveredList(t, ctx, reopened, reopenedTarget, reopenedRoutes, redisList, restartIndex)
}

func activateProtectedV4RedisPrefixFences(t *testing.T, nodes []*multiEnablementProcess, target *clusterbootstrap.GroupRuntime) {
	t.Helper()
	for _, node := range nodes {
		runtimes := []*clusterbootstrap.GroupRuntime{node.runtime}
		if node == nodes[0] {
			runtimes = append(runtimes, target)
		}
		configureCommitTSFenceActivation(node.coordinate, consistencyFlags{commitTSFence: true, prefixCommitTSFence: true}, runtimes)
		node.eg.Go(func() error {
			node.coordinate.RunHLCLeaseRenewal(node.ctx)
			return nil
		})
	}
	for _, rt := range []*clusterbootstrap.GroupRuntime{nodes[0].runtime, target} {
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			active, err := kv.PrefixCommitTSFenceEnabled(t.Context(), rt.Store)
			require.NoError(collect, err)
			require.True(collect, active, "prefix fence applied in group %d", rt.Spec.ID)
		}, enablementE2EWait, 20*time.Millisecond)
	}
}

func startV4RedisCatalogWatcher(node *multiEnablementProcess, routes *distribution.Engine) {
	catalog := distribution.NewCatalogStore(node.runtime.Store)
	node.eg.Go(func() error {
		return runDistributionCatalogWatcher(node.ctx, catalog, routes)
	})
}

func assertProtectedV4RedisRecoveredList(
	t *testing.T,
	ctx context.Context,
	node *multiEnablementProcess,
	target *clusterbootstrap.GroupRuntime,
	routes *distribution.Engine,
	key string,
	restartIndex uint64,
) {
	t.Helper()
	require.NotNil(t, target)
	require.Eventually(t, func() bool { return node.runtime.PublicReady() && target.PublicReady() },
		enablementE2EWait, 20*time.Millisecond, "both local replicas reopen with protected policy")
	require.GreaterOrEqual(t, target.Engine.Status().AppliedIndex, restartIndex)
	for _, runtime := range []*clusterbootstrap.GroupRuntime{node.runtime, target} {
		active, err := kv.PrefixCommitTSFenceEnabled(ctx, runtime.Store)
		require.NoError(t, err)
		require.True(t, active, "commit timestamp fence recovered in group %d", runtime.Spec.ID)
	}
	startV4RedisCatalogWatcher(node, routes)
	clients := bootstrapNetworkRedisClients(t, []*multiEnablementProcess{node})
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		require.True(collect, protectedV4RedisListPromoted(routes, key, target.Spec.ID))
		values, err := clients[node].LRange(ctx, key, 0, -1).Result()
		require.NoError(collect, err)
		require.Equal(collect, []string{"first", "second", "after"}, values)
	}, enablementE2EWait, 50*time.Millisecond)
}

func protectedV4RedisListPromoted(routes *distribution.Engine, key string, group uint64) bool {
	route, ok := routes.GetRoute([]byte(key))
	return ok && route.GroupID == group && !route.StagedVisibilityActive && route.MinWriteTSExclusive != 0
}

func assertProtectedV4RedisPromotedList(
	t *testing.T,
	ctx context.Context,
	ingress *multiEnablementProcess,
	routes *distribution.Engine,
	client *redis.Client,
	target *clusterbootstrap.GroupRuntime,
	redisList string,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		return protectedV4RedisListPromoted(routes, redisList, target.Spec.ID)
	}, enablementE2EWait, 20*time.Millisecond, "Redis ingress sees destination route")
	for _, runtime := range []*clusterbootstrap.GroupRuntime{ingress.runtime, target} {
		groupID := runtime.Spec.ID
		active, err := kv.PrefixCommitTSFenceEnabled(ctx, runtime.Store)
		require.NoError(t, err)
		require.True(t, active, "commit timestamp fence applied in group %d", groupID)
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			_, err := ingress.shards.AuthoritativeGroupCommittedTimestampFloor(ctx, groupID)
			require.NoError(collect, err, "establish authoritative Redis read floor for group %d", groupID)
		}, enablementE2EWait, 50*time.Millisecond)
	}
	gotList, err := client.LRange(ctx, redisList, 0, -1).Result()
	require.NoError(t, err, "read Redis list from promoted generation")
	require.Equal(t, []string{"first", "second"}, gotList)
	transaction := client.TxPipeline()
	length := transaction.RPush(ctx, redisList, "after")
	_, err = transaction.Exec(ctx)
	require.NoError(t, err, "EXEC on the promoted generation")
	require.Equal(t, int64(3), length.Val())
	gotList, err = client.LRange(ctx, redisList, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"first", "second", "after"}, gotList)

	ttl, err := client.PTTL(ctx, redisList).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 5*time.Minute)
	assertProtectedV4RedisGenerationItem(t, ctx, routes, target, redisList, 2, "after")
	const newList = "v4-new-list"
	assertProtectedV4RedisNewList(t, ctx, client, newList)
	assertProtectedV4RedisGenerationItem(t, ctx, routes, target, newList, 0, "created")
	assertProtectedV4RedisConcurrentList(t, ctx, client)
}

func assertProtectedV4RedisNewList(t *testing.T, ctx context.Context, client *redis.Client, newList string) {
	t.Helper()
	tx := client.TxPipeline()
	length := tx.RPush(ctx, newList, "created")
	_, err := tx.Exec(ctx)
	require.NoError(t, err, "create a new list on the promoted generation")
	require.Equal(t, int64(1), length.Val())

	got, err := client.LRange(ctx, newList, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"created"}, got)
}

func assertProtectedV4RedisConcurrentList(t *testing.T, ctx context.Context, client *redis.Client) {
	t.Helper()
	const list = "v4-concurrent-list"
	values := []string{"one", "two", "three", "four"}
	lengths := make([]int64, len(values))
	ready := make(chan struct{}, len(values))
	start := make(chan struct{})
	group, runCtx := errgroup.WithContext(ctx)
	for i, value := range values {
		group.Go(func() error {
			ready <- struct{}{}
			<-start
			tx := client.TxPipeline()
			length := tx.RPush(runCtx, list, value)
			_, err := tx.Exec(runCtx)
			lengths[i] = length.Val()
			return errors.Wrapf(err, "append %q in a concurrent EXEC", value)
		})
	}
	for range values {
		<-ready
	}
	close(start)
	require.NoError(t, group.Wait())
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, lengths)
	got, err := client.LRange(ctx, list, 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, got, len(values))
	for i, value := range values {
		require.Equal(t, value, got[lengths[i]-1])
	}
}

func assertProtectedV4RedisGenerationItem(t *testing.T, ctx context.Context, routes *distribution.Engine, target *clusterbootstrap.GroupRuntime, redisList string, sequence int64, want string) {
	t.Helper()
	route, ok := routes.GetRoute([]byte(redisList))
	require.True(t, ok)
	item := store.ListItemKey([]byte(redisList), sequence)
	binding, err := kv.AppliedGenerationLookup(migrationwire.Codec{})(ctx, target.Store, target.Spec.ID,
		route.RouteID, item, append(bytes.Clone(item), 0))
	require.NoError(t, err)
	targetMeta := testutil.RequireType[store.RaftControlMetadataStore](t, target.Store)
	record, err := binding.GetAt(ctx, targetMeta, item, target.Store.LastCommitTS())
	require.NoError(t, err, "read appended item directly from promoted generation")
	require.Equal(t, []byte(want), record.Value)
}

func startV4RemoteJob(t *testing.T, ctx context.Context, client pb.DistributionClient,
	req *pb.StartSplitMigrationRequest,
) *pb.StartSplitMigrationResponse {
	t.Helper()
	var job *pb.StartSplitMigrationResponse
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var err error
		job, err = client.StartSplitMigration(ctx, req)
		require.NoError(collect, err)
	}, enablementE2EWait, 100*time.Millisecond)
	return job
}

func prepareV4CatalogQuorum(t *testing.T, base, artifacts string) ([]*multiEnablementIdentity, mvccActivationTrust) {
	t.Helper()
	identities := multiEnablementIdentities(t, base)
	legacy := multiEnablementStart(t, base, identities, false)
	multiEnablementPopulate(t, legacy)
	leader := multiEnablementLeader(t, legacy)
	clock := kv.NewHLC()
	clock.Observe(leader.runtime.Store.LastCommitTS())
	enablementLegacyPut(t, leader.runtime.Engine, clock.Next(), "v4-moved", "held history")
	cut := leader.runtime.Engine.Status().AppliedIndex
	for _, node := range legacy {
		require.Eventually(t, func() bool { return node.runtime.Engine.Status().LastSnapshotIndex >= cut }, enablementE2EWait, 20*time.Millisecond)
	}
	multiEnablementStop(t, legacy)
	manifest := multiEnablementBaseline(t, identities)
	trust := installLearnerTestTrust(t, artifacts, identities[0], identities[1], manifest)
	key := learnerTestSigningKey(t, identities[2])
	trust.Members[identities[2].raw.Local] = key[ed25519.SeedSize:]
	writeMVCCActivationTestJSON(t, artifacts, "group-1.trust.json", trust)
	acks := make([][]byte, 0, len(identities))
	for _, identity := range identities {
		acks = append(acks, multiEnablementPrepareAck(t, identity, manifest))
	}
	payload, err := clusterbootstrap.AssembleBootstrapActivation(manifest, manifest.BaselineContext, acks)
	require.NoError(t, err)
	setLearnerTestActivationArtifact(t, artifacts, payload, identities...)
	t.Setenv(mvccProtectedBaselineDirEnv, "")
	t.Setenv(mvccActivationDirEnv, "")
	nodes := multiEnablementStart(t, base, identities, true)
	active := multiEnablementLeader(t, nodes)
	clusterbootstrap.StartBootstrapActivationWorkers(active.ctx, active.eg, []*clusterbootstrap.GroupRuntime{active.runtime}, map[uint64]*kv.ShardGroup{1: active.shard})
	multiEnablementAssertActivePolicy(t, nodes, manifest)
	multiEnablementStop(t, nodes)
	t.Setenv(mvccProtectedBaselineDirEnv, artifacts)
	t.Setenv(mvccActivationDirEnv, artifacts)
	return identities, trust
}

func startV4CatalogPeer(t *testing.T, base string, identity *multiEnablementIdentity,
	targetBase string, targetGroup noderuntime.GroupSpec, target *clusterbootstrap.GroupBootstrapSpec, tso *v4DedicatedTSOPeer,
) (*multiEnablementProcess, *adapter.DistributionServer, *distribution.Engine, *clusterbootstrap.GroupRuntime) {
	t.Helper()
	rootSpec := noderuntime.GroupSpec{ID: 1, Address: identity.address}
	root, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, rootSpec,
		noderuntime.GroupDataDir(base, identity.id, rootSpec.ID, false), identity.configDir)
	require.NoError(t, err)
	tsoSpec := noderuntime.GroupSpec{ID: noderuntime.DedicatedTSORaftGroupID, Address: tso.identity.address}
	tsoStore, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, tsoSpec, tso.identity.dir, tso.identity.configDir)
	require.NoError(t, err)
	specs := []noderuntime.GroupSpec{rootSpec, tsoSpec}
	if target != nil {
		specs = append(specs, targetGroup)
	}
	domain, err := clusterbootstrap.NewBootstrapDomain(root.Config.Local.Cluster, specs, noderuntime.BootstrapEncryptionRequest{})
	require.NoError(t, err)
	t.Cleanup(domain.Admission.Close)
	domain.StartupToken = root.Config.StartupToken
	domain.ConfigureProtectedMigrationCatalog(rootSpec.ID)
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, rootSpec.ID)
	clock := kv.NewHLC()
	open := func(dir string, spec noderuntime.GroupSpec, bootstrap *clusterbootstrap.GroupBootstrapSpec) (*clusterbootstrap.GroupRuntime, *kv.ShardGroup) {
		bootstrap.Domain = domain
		builder := shardGroupBuilder{raftID: identity.id, raftDir: dir, factory: etcd.NewFactory(etcd.FactoryConfig{TickInterval: 50 * time.Millisecond, HeartbeatTick: 1, ElectionTick: 20}),
			clock: clock, readTracker: kv.NewActiveTimestampTracker(), routeEngine: routes,
			bootstrapSpecs: map[uint64]*clusterbootstrap.GroupBootstrapSpec{spec.ID: bootstrap}}
		rt, shard, err := builder.build(spec)
		require.NoError(t, err)
		t.Cleanup(rt.Close)
		return rt, shard
	}
	rootRuntime, rootShard := open(base, rootSpec, root)
	tsoRuntime, tsoShard := open(tso.base, tsoSpec, tsoStore)
	tso.runtime, tso.state = tsoRuntime, tsoShard.TSOState
	runtimes := []*clusterbootstrap.GroupRuntime{rootRuntime, tsoRuntime}
	shards := map[uint64]*kv.ShardGroup{rootSpec.ID: rootShard, tsoSpec.ID: tsoShard}
	var targetRuntime *clusterbootstrap.GroupRuntime
	if target != nil {
		var targetShard *kv.ShardGroup
		targetRuntime, targetShard = open(targetBase, targetGroup, target)
		runtimes = append(runtimes, targetRuntime)
		shards[targetGroup.ID] = targetShard
	}
	p := &multiEnablementProcess{runtime: rootRuntime, shard: rootShard, domain: domain, served: make(chan error, 1)}
	p.ctx, p.cancel = context.WithCancel(t.Context())
	t.Cleanup(p.cancel)
	p.eg, p.ctx = errgroup.WithContext(p.ctx)
	p.cleanup.Add(tsoRuntime.Close)
	p.shards = kv.NewShardStore(routes, shards).WithReadWatermarkAdvance().WithProtectedSnapshotPrepareDrain(domain.Admission.DataReadGeneration)
	p.shards.SetOperationAdmission(domain.OperationAdmission)
	tso.network, err = clusterbootstrap.ConfigureBootstrapNetwork(p.ctx, runtimes, p.shards, shards, &p.cleanup)
	require.NoError(t, err)
	p.coordinate = kv.NewShardedCoordinator(routes, shards, rootSpec.ID, clock, p.shards).WithOperationAdmission(domain.OperationAdmission)
	tsoFlags := defaultServerFlags().tso
	tsoFlags.ModeFile = tso.modeFile
	tso.wiring, err = configureCoordinatorTSOWithObserver(tsoFlags, p.coordinate, shards, p.shards, nil, tso.network)
	require.NoError(t, err)
	p.cleanup.Add(tso.wiring.CloseWithLog)
	startV4DedicatedTSOPeer(t, p, tso, tsoShard, shards)
	catalog := distributionCatalogStoreForGroup(runtimes, rootSpec.ID)
	clusterbootstrap.StartBootstrapReadinessReconciler(p.ctx, p.eg, runtimes, catalog, routes)
	p.gate = multiEnablementGate(p)
	unary, stream := adapter.SplitMigrationTokenAuth(remoteV4TestToken, false, true)
	auth := nodeauth.AdminGRPCInterceptors{
		Unary: []grpc.UnaryServerInterceptor{unary, p.gate.UnaryInterceptor}, Stream: []grpc.StreamServerInterceptor{stream, p.gate.StreamInterceptor},
	}
	options := raftRuntimeServerOptions(rootRuntime.TransportServerOptions, auth)
	p.server = grpc.NewServer(append(options, adapter.MigrationV4CodecOption(true))...)
	clusterbootstrap.RuntimeCore(rootRuntime).RegisterGRPC(p.server)
	coordinate := clusterbootstrap.NewStartupGatedCoordinator(p.coordinate, p.gate)
	pb.RegisterRawKVServer(p.server, adapter.NewGRPCServer(p.shards, coordinate))
	internalOpts := internalTimestampOptions(coordinate)
	internalOpts = append(internalOpts, internalReadWatermarkOptions(true, rootRuntime, shards)...)
	internalOpts = append(internalOpts, dedicatedTimestampCutoverOptions(shards)...)
	internalOpts = append(internalOpts, clusterbootstrap.BootstrapInternalPolicyOptions(rootRuntime, rootShard.Proposer())...)
	internalOpts = append(internalOpts, adapter.WithInternalAdminProposer(rootShard.Proposer()),
		adapter.WithInternalStore(rootRuntime.Store), adapter.WithInternalPrimaryCommitEvidence(p.shards),
		adapter.WithInternalMigrationExportRouting(rootSpec.ID, nil))
	pb.RegisterInternalServer(p.server, adapter.NewInternalWithEngine(nil, rootRuntime.Engine, clock, nil, internalOpts...))
	server := adapter.NewDistributionServer(routes, catalog, adapter.WithFixedCatalogStore(rootRuntime.Store),
		adapter.WithDistributionCoordinator(p.coordinate), protectedV4SplitOption(rootRuntime, catalog, runtimes, remoteV4TestToken, nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}.SplitMigrationPeerAuthReadinessGate, routes, p.coordinate))
	pb.RegisterDistributionServer(p.server, server)
	registerProtectedV4Services(p.server, rootRuntime, runtimes, remoteV4TestToken)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", rootSpec.Address)
	require.NoError(t, err)
	go func() { p.served <- p.server.Serve(listener) }()
	return p, server, routes, targetRuntime
}

func enableV4CatalogQuorum(t *testing.T, leader *multiEnablementProcess, identities []*multiEnablementIdentity, trust mvccActivationTrust, artifacts string) {
	t.Helper()
	rt := leader.runtime
	conf, _, ready := testutil.RequireType[scopedMigrationNativeConfiguration](t, rt.Engine).NativeConfigurationSnapshot()
	require.True(t, ready)
	logical := kv.MVCCActivationCommand{Group: trust.Group, Lineage: trust.Lineage, Configuration: conf}
	for _, identity := range identities {
		require.NoError(t, trust.addApproval(&logical, identity.raw.Local, learnerTestSigningKey(t, identity)))
	}
	writeMVCCActivationTestJSON(t, artifacts, "group-1.request.json", logical)
	require.NoError(t, watchMVCCActivation(t.Context(), rt, rt.Engine, artifacts))
	enableScopedActivationTestFences(t, &enablementProtectedNode{runtime: rt, domain: leader.domain})
	st := testutil.RequireType[scopedMigrationActivationStore](t, rt.Store)
	var publication kv.MigrationDrainPublication
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		if _, err := store.ReadRouteActivationRecord(t.Context(), st); err == nil {
			return
		}
		cut, err := scopedMigrationProposalCut(st, rt.Engine)
		require.NoError(collect, err)
		if publication.Inventory.Index == 0 || (cut != publication.Inventory.Index && cut != publication.Inventory.Index-1) {
			identity := identities[0]
			publication = signedScopedActivationTestArtifact(t, t.Context(), st, conf, trust, learnerTestSigningKey(t, identity),
				identity.raw.Local, cut+1)
			for _, other := range identities[1:] {
				require.NoError(collect, trust.addScopedMigrationApproval(&publication, other.raw.Local, learnerTestSigningKey(t, other)))
			}
		}
		require.NoError(collect, proposeScopedMigrationActivation(t.Context(), rt, rt.Engine, st, rt.Engine, &trust, publication))
	}, enablementE2EWait, 35*time.Millisecond)
}

func v4TestBaseline(t *testing.T, dir string, group uint64) raftbootstrap.BaselineManifest {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("group-%d.baseline", group)))
	require.NoError(t, err)
	manifest, err := raftbootstrap.ParseBaselineManifest(raw)
	require.NoError(t, err)
	return manifest
}
