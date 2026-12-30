package server

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func bootstrapNetworkRedisProfile(t *testing.T) ([]*multiEnablementProcess, raftbootstrap.BaselineManifest) {
	t.Helper()
	t.Setenv(redisDeltaCompactorEnabledEnvVar, "false")
	base := t.TempDir()
	identities := multiEnablementIdentities(t, base)
	// The legacy cut requires a persisted snapshot on every member.
	cadence := os.Getenv("ELASTICKV_RAFT_SNAPSHOT_COUNT")
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	legacy := multiEnablementStart(t, base, identities, false, false)
	multiEnablementPopulate(t, legacy)
	multiEnablementStop(t, legacy)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", cadence)
	manifest := multiEnablementBaseline(t, identities)
	acks := make([][]byte, 0, len(identities))
	for _, identity := range identities {
		acks = append(acks, multiEnablementPrepareAck(t, identity, manifest))
	}
	payload, err := clusterbootstrap.AssembleBootstrapActivation(manifest, manifest.BaselineContext, acks)
	require.NoError(t, err)
	activationPath := filepath.Join(t.TempDir(), "activation.bin")
	require.NoError(t, os.WriteFile(activationPath, payload, 0o600))
	for _, identity := range identities {
		identity.raw.ActivationFile = activationPath
		multiEnablementWriteConfig(t, identity)
	}
	return multiEnablementStart(t, base, identities, true, false), manifest
}

func bootstrapNetworkRedisClientsWithAliases(t *testing.T, processes []*multiEnablementProcess, aliases map[*multiEnablementProcess]string) (map[*multiEnablementProcess]*redis.Client, map[*multiEnablementProcess]*monitoring.Registry) {
	t.Helper()
	leaders := make(map[string]string, len(processes))
	clients := make(map[*multiEnablementProcess]*redis.Client, len(processes))
	registries := make(map[*multiEnablementProcess]*monitoring.Registry, len(processes))
	start := make([]func(), 0, len(processes))
	for _, process := range processes {
		launch, address, client, registry := bootstrapNetworkPrepareRedis(t, process, leaders)
		registries[process] = registry
		leaders[process.runtime.Spec.Address] = address
		if alias := aliases[process]; alias != "" {
			leaders[alias] = address
		}
		clients[process] = client
		start = append(start, launch)
	}
	// No goroutine may read the shared production routing map until complete.
	for _, launch := range start {
		launch()
	}
	return clients, registries
}

func bootstrapNetworkPrepareRedis(t *testing.T, process *multiEnablementProcess, leaders map[string]string) (func(), string, *redis.Client, *monitoring.Registry) {
	t.Helper()
	registry := monitoring.NewRegistry("network-redis", process.runtime.Spec.Address)
	tracker := kv.NewActiveTimestampTracker()
	t.Cleanup(tracker.Close)
	coord := clusterbootstrap.NewStartupGatedCoordinator(process.coordinate, process.gate)
	compactor := newRedisDeltaCompactorIfEnabled(process.ctx, process.shards, coord, registry)
	server, listener, err := prepareRedisServer(process.ctx, &net.ListenConfig{}, "127.0.0.1:0", process.shards,
		coord, leaders, nil, registry, tracker, nil, 0,
		func(ctx context.Context, _ []byte) error { return process.shard.CheckTxnAttempt(ctx) }, compactor)
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	client := redis.NewClient(&redis.Options{Addr: listener.Addr().String(), Protocol: 2, DisableIdentity: true, MaxRetries: -1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return func() { runRedisServices(process.ctx, process.eg, server, compactor) }, listener.Addr().String(), client, registry
}

func TestBootstrapNetworkRedisFollowerAfterAcceptedBaseline(t *testing.T) {
	t.Run("every-entry", func(t *testing.T) {
		t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
		testBootstrapNetworkRedisAdmission(t)
	})
	t.Run("default", func(t *testing.T) {
		t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "")
		testBootstrapNetworkRedisAdmission(t)
	})
}

func testBootstrapNetworkRedisAdmission(t *testing.T) {
	t.Helper()
	processes, manifest := bootstrapNetworkRedisProfile(t)
	leader := multiEnablementLeader(t, processes)
	var follower *multiEnablementProcess
	for _, process := range processes {
		if process != leader {
			follower = process
			break
		}
	}
	require.NotNil(t, follower)
	clients, registries := bootstrapNetworkRedisClientsWithAliases(t, processes, nil)
	client := clients[follower]
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	require.Error(t, client.Set(ctx, "network-before-ready", "must-not-commit", 0).Err())
	for _, process := range processes {
		require.False(t, process.runtime.PublicReady())
	}
	clusterbootstrap.StartBootstrapActivationWorkers(leader.ctx, leader.eg, []*clusterbootstrap.GroupRuntime{leader.runtime}, map[uint64]*kv.ShardGroup{1: leader.shard})
	for _, process := range processes {
		require.Eventually(t, process.runtime.PublicReady, bootstrapE2EWaitTimeout, 10*time.Millisecond)
		require.True(t, process.runtime.BootstrapNetwork.DataReady())
	}
	// Readiness alone does not establish the leader's replication progress.
	// Catch up the follower before starting the worker, so only the receipt
	// activation entry can be missing when the next snapshot is published.
	followerID := follower.runtime.BootstrapPeerConfig.Local.Member
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		primary := leader.runtime.Engine.Status()
		replica := follower.runtime.Engine.Status()
		assert.Equal(c, raftengine.StateLeader, primary.State)
		assert.Equal(c, primary.Term, replica.Term)
		assert.GreaterOrEqual(c, primary.PerPeer[followerID].Match, primary.LastLogIndex)
		assert.GreaterOrEqual(c, replica.AppliedIndex, primary.LastLogIndex)
		assert.True(c, follower.runtime.PublicReady())
	}, bootstrapE2EWaitTimeout, 10*time.Millisecond, "follower must acknowledge and apply the leader's log before receipt activation")
	runner := runtimeServerRunner{ctx: leader.ctx, eg: leader.eg, shardGroups: map[uint64]*kv.ShardGroup{1: leader.shard}, runtimes: []*clusterbootstrap.GroupRuntime{leader.runtime}, coordinate: leader.coordinate}
	// An owner from before activation cannot survive a revoke/reopen cycle,
	// even if the gate has reopened by the time SET reaches this receiver.
	witnessCtx, witness, err := follower.runtime.BootstrapDomain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer witness.CancelAndJoin()
	runner.startTxnAttemptActivationWorkers()
	// No Redis warm-up: a follower one entry behind should catch up via
	// Append without losing its already published Data admission.
	require.Eventually(t, func() bool { return follower.shard.CheckTxnAttempt(ctx) == nil }, bootstrapE2EWaitTimeout, 25*time.Millisecond)
	// Real Redis ingress/forwarding retains Data ownership at each receiver.
	// Redis TCP forwarding is distinct from the pinned gRPC network tests.
	require.NotEqual(t, raftengine.StateLeader, follower.runtime.Engine.State())
	err = client.Set(ctx, "network-redis-key", "forwarded-through-TLS", 0).Err()
	if err != nil {
		t.Logf("forwarded SET returned an error, caller context=%v follower admission witness=%v", ctx.Err(),
			follower.runtime.BootstrapDomain.Admission.ValidateResult(witnessCtx))
		for _, process := range processes {
			logRedisAdmissionState(t, process, process == follower, registries[process])
		}
	}
	require.NoError(t, err)
	require.NoError(t, witness.Finish())
	value, err := client.Get(ctx, "network-redis-key").Result()
	require.NoError(t, err)
	require.Equal(t, "forwarded-through-TLS", value)
	leaderClient := clients[leader]
	value, err = leaderClient.Get(ctx, "network-redis-key").Result()
	require.NoError(t, err)
	require.Equal(t, "forwarded-through-TLS", value)
	_, err = leaderClient.Get(ctx, "network-before-ready").Result()
	require.ErrorIs(t, err, redis.Nil)
	require.NoError(t, leaderClient.Set(ctx, "network-direct", "direct", 0).Err())
	value, err = client.Get(ctx, "network-direct").Result()
	require.NoError(t, err)
	require.Equal(t, "direct", value)
	for _, process := range processes {
		multiEnablementReplicatedRead(t, process, "legacy-key", "replicated-original")
		// Raft and the store publish their applied indexes separately. Sample
		// until policy reconstruction succeeds at a consistent boundary.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			applied := process.runtime.Engine.Status().AppliedIndex
			policy, err := kv.LoadAppliedBootstrapPolicy(ctx, process.runtime.Store, manifest.Identity, applied)
			if assert.NoError(c, err) {
				assert.EqualValues(c, 1, policy.Generation)
			}
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	}
}

func logRedisAdmissionState(t *testing.T, process *multiEnablementProcess, ingress bool, registry *monitoring.Registry) {
	t.Helper()
	node := process.runtime.Spec.Address
	status := process.runtime.Engine.Status()
	t.Logf("node=%s ingress=%t role=%v term=%d applied=%d config=%d snapshot=%d publicReady=%t dataReady=%t gateBlocked=%t",
		node, ingress, status.State, status.Term, status.AppliedIndex,
		status.ConfigurationIndex, status.LastSnapshotIndex, process.runtime.PublicReady(),
		process.runtime.BootstrapNetwork.DataReady(), process.gate.Blocked())
	families, err := registry.Gatherer().Gather()
	if err != nil {
		t.Logf("node=%s Redis admission metrics unavailable, err=%v", node, err)
		return
	}
	for _, family := range families {
		if family.GetName() == "elastickv_redis_admission_failures_total" {
			t.Logf("node=%s cumulative Redis admission failures=%s", node, family)
		}
	}
}
