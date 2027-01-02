package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	"github.com/bootjp/elastickv/monitoring"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const remoteV4TestToken = "protected-v4-migration-test-only"
const v4BaselineRedisFence = "!redis|txn-wide-list|v4-retired-list"
const v4AbortedTxnKey = "v4-aborted-txn"
const v4AbortedTxnLockKey = "!txn|lock|" + v4AbortedTxnKey
const v4ProxyList = "v4-proxy-list"

func TestProtectedV4ProductionSplitAcrossCatalogPeers(t *testing.T) {
	artifacts := t.TempDir()
	base, targetBase, tsoBase := t.TempDir(), t.TempDir(), t.TempDir()
	// Reserve every group address before starting any fixture. Subsequent
	// bootstrap restarts must not allow another group to claim the same port.
	identities := multiEnablementIdentities(t, base)
	targetIdentities := multiEnablementIdentities(t, targetBase)
	tsoIdentities := multiEnablementIdentities(t, tsoBase)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	trust, retiredFloor := prepareV4CatalogQuorum(t, base, artifacts, identities)
	// The target baseline only needs the committed WAL. Keep its initial
	// configuration entries until the offline baseline has been certified.
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	targetTrust := prepareV4TargetQuorum(t, targetBase, artifacts, targetIdentities)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	prepareV4DedicatedTSOQuorum(t, tsoBase, tsoIdentities)
	tsoMode := filepath.Join(tsoBase, "mode")
	require.NoError(t, os.WriteFile(tsoMode, []byte("legacy\n"), 0o600))
	tso := newV4DedicatedTSOPeers(tsoBase, tsoMode, tsoIdentities)
	nodes := make([]*multiEnablementProcess, len(identities))
	runners := make([]*adapter.DistributionServer, len(identities))
	routes := make([]*distribution.Engine, len(identities))
	var active []*multiEnablementProcess
	targets := make([]*clusterbootstrap.GroupRuntime, len(identities))
	defer func() { multiEnablementStop(t, active) }()
	// Keep activation entries until each data replica has a recovery receipt.
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1000000")
	rootRuntimes := make([]*clusterbootstrap.GroupRuntime, len(identities))
	provisions := make([]string, len(identities))
	startPeers := func() {
		t.Helper()
		for _, i := range []int{1, 2, 0} {
			t.Setenv(mvccRecoveryProvisionDirEnv, provisions[i])
			node, runner, route, target := startV4CatalogPeer(t, base, identities[i], targetBase, targetIdentities[i], &tso[i])
			rootRuntimes[i] = node.runtime
			active = append(active, node)
			nodes[i], runners[i], routes[i], targets[i] = node, runner, route, target
		}
	}
	startPeers()
	enableV4MVCCQuorum(t, v4TargetLeader(t, rootRuntimes), identities, trust, artifacts)
	enableV4MVCCQuorum(t, v4TargetLeader(t, targets), targetIdentities, targetTrust, artifacts)
	waitForV4Activations(t, rootRuntimes, targets)
	multiEnablementAssertActivePolicy(t, nodes, v4TestBaseline(t, artifacts, 1))
	multiEnablementStop(t, active)
	provisionV4Replicas(t, identities, targetIdentities, provisions)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "32")
	tso = newV4DedicatedTSOPeers(tsoBase, tsoMode, tsoIdentities)
	startPeers()
	require.NoError(t, enableV4HistoryQuorum(t, v4TargetLeader(t, rootRuntimes), identities, trust))
	require.NoError(t, enableV4HistoryQuorum(t, v4TargetLeader(t, targets), targetIdentities, targetTrust))
	waitForV4DataQuorums(t, nodes, targets)
	leader := multiEnablementLeader(t, nodes)
	leaderIndex := slices.Index(nodes, leader)
	targetLeader := v4TargetLeader(t, targets)
	waitForV4TargetCatchup(t, targetLeader, targets)
	// Keep migration on the protected RPC path between different leaders.
	targetIndex := (leaderIndex + 1) % len(nodes)
	remoteTarget := targets[targetIndex]
	transferV4Leadership(t, t.Context(), targetLeader, remoteTarget, targetIdentities[targetIndex])
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	// Keep background lease proposals out of Phase D while its seal and
	// release fan out across both durable data groups. Resume before serving reads.
	var reserving atomic.Bool
	for _, node := range nodes {
		node.coordinate.SetHLCLeaseRenewalBlocker(reserving.Load)
	}
	activateProtectedV4RedisPrefixFences(t, nodes, targets)
	seedV4ResolvedLockHistory(t, ctx, leader)
	reserving.Store(true)
	phaseDFloor := activateV4DedicatedPhaseD(t, ctx, tso)
	reserving.Store(false)
	assertV4PrepareDrainPending(t, ctx, nodes[targetIndex])
	for i, node := range nodes {
		runV4PrepareDrain(node)
		if i != targetIndex {
			startV4RedisCatalogWatcher(node, routes[i])
		}
	}
	waitForV4PrepareDrain(t, ctx, nodes[targetIndex], phaseDFloor)
	targetAliases := make(map[*multiEnablementProcess]string, len(nodes))
	for i, node := range nodes {
		targetAliases[node] = targets[i].Spec.Address
	}
	redisClients, redisRegistries := bootstrapNetworkRedisClientsWithAliases(t, nodes, targetAliases)
	const redisList = "v4-moved-list"
	require.NoError(t, redisClients[leader].RPush(ctx, redisList, "first", "second").Err(), "seed Redis list through the protected source")
	require.NoError(t, redisClients[leader].RPush(ctx, v4ProxyList, "seed").Err())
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
	sourceAuthority := leader.runtime.Engine.Status()
	targetAuthority := remoteTarget.Engine.Status()
	require.Equal(t, raftengine.StateLeader, sourceAuthority.State)
	require.Equal(t, raftengine.StateLeader, targetAuthority.State)
	require.NotEqual(t, sourceAuthority.Leader.ID, targetAuthority.Leader.ID)
	catalog := distribution.NewCatalogStore(leader.runtime.Store)
	snapshot, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	start := &pb.StartSplitMigrationRequest{RouteId: snapshot.Routes[0].RouteID, ExpectedCatalogVersion: snapshot.Version,
		TargetGroupId: remoteTarget.Spec.ID, SplitKey: []byte("m")}
	operator := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+remoteV4TestToken)
	job := startV4RemoteJob(t, operator, client, start)
	targetMeta := testutil.RequireType[store.RaftControlMetadataStore](t, remoteTarget.Store)
	sourceMeta := testutil.RequireType[store.RaftControlMetadataStore](t, leader.runtime.Store)
	participants := &protectedV4Participants{root: leader.runtime, catalog: catalog,
		runtimes: []*clusterbootstrap.GroupRuntime{leader.runtime, targets[leaderIndex]}, token: remoteV4TestToken}
	cut, pending, err := catalog.PendingMigrationV4At(ctx, job.GetJobId(), leader.runtime.Store.LastCommitTS())
	require.NoError(t, err)
	require.True(t, pending)
	sourcePrepare, targetPrepare := seedV4PreUpgradePreparation(t, ctx, participants, remoteTarget, targetMeta, cut, retiredFloor)
	const firstBracket, firstPage = 1, 1
	_, err = store.ReadV4SourceExportRecord(ctx, sourceMeta, cut.JobID, firstBracket, firstPage)
	require.NoError(t, err)
	sealBytes, err := store.ReadV4TargetSeal(ctx, targetMeta, cut.JobID, firstBracket)
	require.NoError(t, err)
	var seal pb.MigrationV4Seal
	require.NoError(t, pb.UnmarshalMigrationV4(sealBytes, &seal))
	// Read the reservation independently of the header, which ABORT also removes.
	generationReservation := append([]byte("migration-v4-rows/r"), seal.GetHeaderDigest()...)
	_, err = targetMeta.ReadRaftControlMetadata(ctx, generationReservation)
	require.NoError(t, err)
	require.Zero(t, v4ReplicaRedisFenceFloor(t, ctx, remoteTarget))
	_, err = client.AbandonSplitJob(operator, &pb.AbandonSplitJobRequest{JobId: job.GetJobId()})
	require.NoError(t, err)
	abandoned, err := client.GetSplitJob(operator, &pb.GetSplitJobRequest{JobId: job.GetJobId()})
	require.NoError(t, err)
	require.Equal(t, pb.SplitJobPhase_SPLIT_JOB_PHASE_ABANDONED, abandoned.GetJob().GetPhase())
	for _, meta := range []store.RaftControlMetadataStore{sourceMeta, targetMeta} {
		_, err := store.ReadV4ParticipantAbort(ctx, meta, job.GetJobId())
		require.ErrorIs(t, err, store.ErrKeyNotFound, "catalog ABORT precedes participant cleanup")
	}
	require.NoError(t, runners[leaderIndex].RunSplitJobRunnerOnce(ctx))
	require.NoError(t, runners[targetIndex].RunSplitJobRunnerOnce(ctx))
	aborted, err := protectedV4AbortResolver(leader.runtime)(ctx, job.GetJobId())
	require.NoError(t, err)
	assertV4ParticipantAborted(t, ctx, &enablementProtectedNode{runtime: leader.runtime}, aborted)
	assertV4ParticipantAborted(t, ctx, &enablementProtectedNode{runtime: remoteTarget}, aborted)
	require.Zero(t, v4ReplicaRedisFenceFloor(t, ctx, remoteTarget))
	_, err = store.ReadV4TargetSeal(ctx, targetMeta, cut.JobID, firstBracket)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = store.ReadV4SourceExportRecord(ctx, sourceMeta, cut.JobID, firstBracket, firstPage)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = targetMeta.ReadRaftControlMetadata(ctx, generationReservation)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = kv.ReadV4SourcePreparation(ctx, sourceMeta, job.GetJobId())
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = store.ReadV4TargetPreparation(ctx, targetMeta, job.GetJobId())
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, _, err = store.ReadV4JobAllowances(ctx, sourceMeta, job.GetJobId(), sourcePrepare.ExportPlan)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, _, err = store.ReadV4JobAllowances(ctx, targetMeta, job.GetJobId(), targetPrepare.CapacityPlan)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = client.AbandonSplitJob(operator, &pb.AbandonSplitJobRequest{JobId: job.GetJobId()})
	require.NoError(t, err, "repeating ABORT returns the same terminal decision")

	// ABORT leaves both children with the original owner. Split its right
	// child at a new boundary and use the released capacity for a fresh job.
	snapshot, err = catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.NoError(t, routes[leaderIndex].ApplySnapshot(snapshot))
	restored, err := redisClients[leader].LRange(ctx, redisList, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"first", "second"}, restored)
	start = &pb.StartSplitMigrationRequest{RouteId: aborted.Cut.Source.RouteID,
		ExpectedCatalogVersion: snapshot.Version, TargetGroupId: remoteTarget.Spec.ID, SplitKey: []byte("n")}
	job = startV4RemoteJob(t, operator, client, start)
	require.Greater(t, job.GetJobId(), aborted.Cut.JobID)
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		_, err := distribution.ParticipantCommit(ctx, sourceMeta, job.GetJobId())
		if err == nil {
			require.NoError(t, runners[targetIndex].RunSplitJobRunnerOnce(ctx))
			_, err = distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
		}
		return err == nil
	})
	decision, err := distribution.ParticipantCommit(ctx, targetMeta, job.GetJobId())
	require.NoError(t, err)
	for _, target := range targets {
		reader := testutil.RequireType[store.RedisFenceGCStateReader](t, target.Store)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			progress, err := reader.RedisFenceGCProgress(ctx)
			require.NoError(c, err)
			require.Equal(c, retiredFloor, progress.ReadFloor)
		}, enablementE2EWait, 20*time.Millisecond, "target COMMIT replicates the inherited floor")
	}
	key := []byte("v4-moved")
	binding, err := kv.AppliedGenerationLookup(migrationwire.Codec{})(ctx, remoteTarget.Store, decision.Cut.TargetGroup,
		decision.Target().RouteID, key, append([]byte("v4-moved"), 0))
	require.NoError(t, err)
	got, err := binding.GetAt(ctx, targetMeta, key, decision.Cut.FenceTS)
	require.NoError(t, err)
	require.Equal(t, []byte("held history"), got.Value)
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		return protectedV4RedisListPromoted(routes[leaderIndex], redisList, remoteTarget.Spec.ID)
	})
	assertPromotedV4FenceReclamationCutCannotBeReserved(t, operator, client, catalog, decision, leader.runtime.Spec.ID)
	require.Equal(t, sourceAuthority.Term, leader.runtime.Engine.Status().Term, "catalog leader remained distinct during transfer")
	require.Equal(t, targetAuthority.Term, remoteTarget.Engine.Status().Term, "destination leader remained distinct during transfer")
	assertV4RedisRejectsReciprocalProxy(t, ctx, redisClients[leader], routes[targetIndex], leader.runtime.Spec.ID,
		redisRegistries[leader], redisRegistries[nodes[targetIndex]])
	// Queue a read while the target has its old catalog. EXEC acquires a
	// complete current snapshot when it evaluates the queued commands.
	queued := redisClients[nodes[targetIndex]].Conn()
	defer func() { _ = queued.Close() }()
	require.NoError(t, queued.Do(ctx, "MULTI").Err())
	require.Equal(t, "QUEUED", queued.Do(ctx, "LRANGE", v4ProxyList, 0, -1).Val())
	startV4RedisCatalogWatcher(nodes[targetIndex], routes[targetIndex])
	tickUntilV4(t, ctx, runners[leaderIndex], catalog, routes[leaderIndex], func() bool {
		return protectedV4RedisListPromoted(routes[targetIndex], redisList, remoteTarget.Spec.ID)
	})
	items, err := redisClients[leader].LRange(ctx, v4ProxyList, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"seed"}, items, "rejected forwards cannot apply")
	length, err := redisClients[leader].RPush(ctx, v4ProxyList, "retried").Result()
	require.NoError(t, err)
	require.EqualValues(t, 2, length, "the same first hop works once catalogs agree")
	result, err := queued.Do(ctx, "EXEC").Slice()
	require.NoError(t, err)
	require.Equal(t, []any{[]any{"seed", "retried"}}, result)
	enabled, unproven, _, err := kv.InspectPrepareEvidence(ctx, remoteTarget.Store, 0)
	require.NoError(t, err)
	require.True(t, enabled)
	require.False(t, unproven, "a real resolved source lock does not leave an unproven staged lock on the destination")
	assertV4InheritedRedisFence(t, ctx, nodes[targetIndex], decision, retiredFloor)
	assertProtectedV4RedisPromotedList(t, ctx, nodes[targetIndex], routes[targetIndex], redisClients[nodes[targetIndex]], remoteTarget, redisList)
	fenceTS := protectedListFenceTS(t, ctx, routes[targetIndex], remoteTarget, redisList, remoteTarget.Store.LastCommitTS())
	require.Greater(t, fenceTS, decision.Cut.FenceTS)
	snapshotV4RedisWrites(t, ctx, remoteTarget)
	// Stop the destination leader without also stopping the dedicated TSO leader.
	tsoLeader := v4TargetLeader(t, []*clusterbootstrap.GroupRuntime{tso[0].runtime, tso[1].runtime, tso[2].runtime})
	servingTSO := tso[leaderIndex]
	transferV4Leadership(t, ctx, tsoLeader, servingTSO.runtime, servingTSO.identity)
	servingTSOTerm := servingTSO.runtime.Engine.Status().Term
	// The new TSO term revalidates Phase D on its first reservation. Keep
	// the whole membership reachable until that reservation commits.
	require.Equal(t, phaseDFloor, reserveV4DedicatedTimestamp(t, ctx, tso[targetIndex], servingTSO, true))
	require.Equal(t, servingTSOTerm, servingTSO.runtime.Engine.Status().Term)
	previousTerm := remoteTarget.Engine.Status().Term
	require.Equal(t, raftengine.StateLeader, remoteTarget.Engine.State())
	multiEnablementStop(t, []*multiEnablementProcess{nodes[targetIndex]})
	survivors := slices.Delete(slices.Clone(targets), targetIndex, targetIndex+1)
	replacement := v4TargetLeader(t, survivors)
	require.Greater(t, replacement.Engine.Status().Term, previousTerm)
	replacementIndex := slices.Index(targets, replacement)
	waitForV4PrepareDrain(t, ctx, nodes[replacementIndex], phaseDFloor)
	require.Equal(t, servingTSOTerm, servingTSO.runtime.Engine.Status().Term)
	assertV4RedisExecAfterDestinationFailover(t, ctx, redisClients[nodes[replacementIndex]], routes[replacementIndex], replacement, redisList)
	require.Equal(t, servingTSOTerm, servingTSO.runtime.Engine.Status().Term)
	require.Equal(t, raftengine.StateLeader, servingTSO.runtime.Engine.State())
	failoverWriteIndex := replacement.Engine.Status().AppliedIndex

	t.Setenv(mvccRecoveryProvisionDirEnv, provisions[targetIndex])
	reopened, _, reopenedRoutes, reopenedTarget := startV4CatalogPeer(t, base, identities[targetIndex], targetBase, targetIdentities[targetIndex], &tso[targetIndex])
	active = append(active, reopened)
	revalidateReopenedV4PrepareDrain(t, ctx, reopened, reopenedTarget, &tso[targetIndex], phaseDFloor)
	startV4RedisCatalogWatcher(reopened, reopenedRoutes)
	require.Eventually(t, func() bool {
		return reopenedTarget.Engine.Status().AppliedIndex >= failoverWriteIndex &&
			protectedV4RedisListPromoted(reopenedRoutes, redisList, reopenedTarget.Spec.ID)
	}, enablementE2EWait, 20*time.Millisecond, "reopened destination applies the failover write")
	assertProtectedV4RedisGenerationItem(t, ctx, reopenedRoutes, reopenedTarget, redisList, 3, "after-failover")
	require.Equal(t, retiredFloor, v4ReplicaRedisFenceFloor(t, ctx, reopenedTarget))
	require.Equal(t, fenceTS, protectedListFenceTS(t, ctx, reopenedRoutes, reopenedTarget, redisList, fenceTS))
	require.Greater(t, protectedListFenceTS(t, ctx, reopenedRoutes, reopenedTarget, redisList, reopenedTarget.Store.LastCommitTS()), fenceTS)
	transferV4Leadership(t, ctx, replacement, reopenedTarget, targetIdentities[targetIndex])
	waitForV4PrepareDrain(t, ctx, reopened, phaseDFloor)
	reopenedClient := startV4RecoveredRedis(t, reopened, reopenedTarget, nodes, targets, redisClients)
	assertProtectedV4RedisRecoveredList(t, ctx, reopened, reopenedTarget, reopenedClient, redisList)
	nodes[targetIndex], routes[targetIndex], targets[targetIndex] = reopened, reopenedRoutes, reopenedTarget
	reclaimed := assertProtectedV4FenceReclamation(t, ctx, nodes, targets, reopenedRoutes, reopenedTarget, reopenedClient, func() {
		transferV4Leadership(t, ctx, reopenedTarget, replacement, targetIdentities[replacementIndex])
	})
	multiEnablementStop(t, []*multiEnablementProcess{reopened})
	restarted, _, _, restartedTarget := startV4CatalogPeer(t, base, identities[targetIndex], targetBase, targetIdentities[targetIndex], &tso[targetIndex])
	active = append(active, restarted)
	waitForProtectedFencePoints(t, ctx, []*clusterbootstrap.GroupRuntime{restartedTarget}, reclaimed.key, reclaimed.retired, false)
	waitForProtectedFencePoints(t, ctx, []*clusterbootstrap.GroupRuntime{restartedTarget}, reclaimed.key, reclaimed.replacement, true)
	require.GreaterOrEqual(t, v4ReplicaRedisFenceFloor(t, ctx, restartedTarget), reclaimed.retired)
}

// A promoted route must keep its current generation. No source reservation
// may appear before a local history hold can exclude reclamation.
func assertPromotedV4FenceReclamationCutCannotBeReserved(t *testing.T, ctx context.Context,
	client pb.DistributionClient, catalog *distribution.CatalogStore, decision distribution.MigrationDecision, nextGroup uint64,
) {
	t.Helper()
	before, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	_, err = client.StartSplitMigration(ctx, &pb.StartSplitMigrationRequest{
		RouteId: decision.Target().RouteID, ExpectedCatalogVersion: before.Version,
		TargetGroupId: nextGroup, SplitKey: []byte("z"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, distribution.ErrMigrationPromotedSource.Error())
	after, err := catalog.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, before.Version, after.Version, "rejected re-split must leave the catalog cut intact")
}

// Seed the entry emitted before target receipts included the Redis fence floor.
// The source and transfer still use the existing participant RPCs. The target
// PREPARE uses the old command on real Raft, without starting an old binary.
func seedV4PreUpgradePreparation(t *testing.T, ctx context.Context, participants *protectedV4Participants,
	target *clusterbootstrap.GroupRuntime, meta store.RaftControlMetadataStore, cut distribution.MigrationCut, floor uint64,
) (kv.V4SourcePreparation, kv.V4TargetPreparation) {
	t.Helper()
	var hold protectedV4History
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var err error
		hold, err = participants.holdMigrationHistory(ctx, cut)
		require.NoError(c, err)
	}, enablementE2EWait, bootstrapE2EWaitInterval)

	var plan protectedV4SourcePlan
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, participants.request(ctx, cut, cut.Source.GroupID, v4PrepareSource, hold, &plan))
		require.NotZero(c, plan.Source.PrepareEntry.Index)
		require.NotEmpty(c, plan.Brackets)
	}, enablementE2EWait, bootstrapE2EWaitInterval)
	require.Equal(t, floor, plan.Source.RedisFenceFloor)
	require.NotZero(t, floor)

	policy, _, err := store.ReadRoutePolicy(ctx, meta)
	require.NoError(t, err)
	witness, err := policy.Witness()
	require.NoError(t, err)
	command := kv.V4TargetPrepareCommand{
		Cut: cut, Source: plan.Source, Brackets: plan.Brackets, Terminal: plan.Terminal, Witness: witness,
	}
	receipt := applyV4PreUpgradeTargetPreparation(t, ctx, target, command)
	require.Equal(t, receipt, applyV4PreUpgradeTargetPreparation(t, ctx, target, command))
	require.Zero(t, receipt.RedisFenceFloor)
	require.Equal(t, plan.Source.PrepareEntry, receipt.SourcePrepared)
	raw, err := json.Marshal(command)
	require.NoError(t, err)
	require.Equal(t, receipt.Request, sha256.Sum256(raw))
	command.InheritRedisFenceFloor = true
	raw, err = json.Marshal(command)
	require.NoError(t, err)
	require.NotEqual(t, receipt.Request, sha256.Sum256(raw))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, participants.transferBracket(ctx, cut, plan, plan.Brackets[0]))
	}, enablementE2EWait, bootstrapE2EWaitInterval)

	// The new PREPARE cannot replace the old receipt with a different digest.
	err = participants.request(ctx, cut, cut.TargetGroup, v4PrepareTarget, plan, nil)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.ErrorContains(t, err, store.ErrMigrationOwnership.Error())
	raw, err = store.ReadV4TargetPreparation(ctx, meta, cut.JobID)
	require.NoError(t, err)
	var persisted kv.V4TargetPreparation
	require.NoError(t, decodeV4Step(raw, &persisted))
	require.Equal(t, receipt, persisted)
	return plan.Source, receipt
}

func applyV4PreUpgradeTargetPreparation(t *testing.T, ctx context.Context, target *clusterbootstrap.GroupRuntime,
	command kv.V4TargetPrepareCommand,
) kv.V4TargetPreparation {
	t.Helper()
	engine := target.SnapshotEngine()
	proposer := testutil.RequireType[raftengine.TermFencedProposer](t, engine)
	command.Term = engine.Status().Term
	command.CapacityRecords = true
	raw, err := kv.MarshalV4TargetPrepare(command)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "InheritRedisFenceFloor")
	var result *raftengine.ProposalResult
	require.NoError(t, readV4Participant(ctx, target, func(owned context.Context) error {
		applied, err := proposer.ProposeIfTerm(owned, command.Term, raw)
		result = applied
		return err
	}))
	require.NotNil(t, result)
	require.IsType(t, kv.V4TargetPreparation{}, result.Response, "%v", result.Response)
	return testutil.RequireType[kv.V4TargetPreparation](t, result.Response)
}

func activateProtectedV4RedisPrefixFences(t *testing.T, nodes []*multiEnablementProcess, targets []*clusterbootstrap.GroupRuntime) {
	t.Helper()
	for i, node := range nodes {
		runtimes := []*clusterbootstrap.GroupRuntime{node.runtime, targets[i]}
		configureCommitTSFenceActivation(node.coordinate, consistencyFlags{commitTSFence: true, prefixCommitTSFence: true}, runtimes)
		node.eg.Go(func() error {
			node.coordinate.RunHLCLeaseRenewal(node.ctx)
			return nil
		})
	}
	for _, rt := range append([]*clusterbootstrap.GroupRuntime{nodes[0].runtime}, targets...) {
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

// Delay just the target's catalog watcher through publication. The new source
// view routes to the target leader. Its stale view still routes to the source.
func assertV4RedisRejectsReciprocalProxy(t *testing.T, ctx context.Context, source *redis.Client,
	stale *distribution.Engine, sourceGroup uint64, sourceMetrics, targetMetrics *monitoring.Registry,
) {
	t.Helper()
	route, ok := stale.GetRoute([]byte(v4ProxyList))
	require.True(t, ok)
	require.Equal(t, sourceGroup, route.GroupID, "target still routes the key to the source")
	client := source.WithTimeout(2 * time.Second)
	for _, tc := range []struct {
		command string
		call    func(*testing.T) error
	}{
		{"LRANGE", func(*testing.T) error { return client.LRange(ctx, v4ProxyList, 0, -1).Err() }},
		{"EXEC", func(t *testing.T) error {
			conn := client.Conn()
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.Do(ctx, "MULTI").Err())
			require.Equal(t, "QUEUED", conn.Do(ctx, "RPUSH", v4ProxyList, "must-not-execute").Val())
			return conn.Do(ctx, "EXEC").Err()
		}},
		{"RPUSH", func(*testing.T) error { return client.RPush(ctx, v4ProxyList, "must-not-append").Err() }},
		{"LPOP", func(*testing.T) error { return client.LPop(ctx, v4ProxyList).Err() }},
	} {
		t.Run(tc.command, func(t *testing.T) {
			sourceBefore := v4RedisRequestCount(t, sourceMetrics, tc.command)
			targetBefore := v4RedisRequestCount(t, targetMetrics, tc.command)
			require.EqualError(t, tc.call(t), "ERR route cutover pending")
			require.Equal(t, sourceBefore+1, v4RedisRequestCount(t, sourceMetrics, tc.command), "no hop back to the source")
			require.Equal(t, targetBefore+1, v4RedisRequestCount(t, targetMetrics, tc.command), "one hop to the target")
		})
	}
}

func v4RedisRequestCount(t *testing.T, registry *monitoring.Registry, command string) float64 {
	t.Helper()
	families, err := registry.Gatherer().Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != "elastickv_redis_requests_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "command" && label.GetValue() == command {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return total
}

func assertV4RedisExecAfterDestinationFailover(t *testing.T, ctx context.Context, client *redis.Client,
	routes *distribution.Engine, target *clusterbootstrap.GroupRuntime, key string,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		return protectedV4RedisListPromoted(routes, key, target.Spec.ID)
	}, enablementE2EWait, 20*time.Millisecond)
	values, err := client.LRange(ctx, key, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"first", "second", "after"}, values)
	// Let the server finish its EXEC budget. Client retries are disabled.
	txn := client.WithTimeout(35 * time.Second).TxPipeline()
	length := txn.RPush(ctx, key, "after-failover")
	_, err = txn.Exec(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(4), length.Val())
	assertProtectedV4RedisGenerationItem(t, ctx, routes, target, key, 3, "after-failover")
}

func startV4RecoveredRedis(t *testing.T, node *multiEnablementProcess, target *clusterbootstrap.GroupRuntime,
	peers []*multiEnablementProcess, targets []*clusterbootstrap.GroupRuntime, clients map[*multiEnablementProcess]*redis.Client,
) *redis.Client {
	t.Helper()
	addresses := make(map[string]string, 2*len(peers))
	for i, peer := range peers {
		if peer.stopped {
			continue
		}
		addresses[peer.runtime.Spec.Address] = clients[peer].Options().Addr
		addresses[targets[i].Spec.Address] = clients[peer].Options().Addr
	}
	launch, addr, client, _ := bootstrapNetworkPrepareRedis(t, node, addresses)
	addresses[node.runtime.Spec.Address] = addr
	addresses[target.Spec.Address] = addr
	launch()
	return client
}

func assertProtectedV4RedisRecoveredList(t *testing.T, ctx context.Context, node *multiEnablementProcess,
	target *clusterbootstrap.GroupRuntime, client *redis.Client, key string,
) {
	t.Helper()
	require.Equal(t, raftengine.StateLeader, target.Engine.State())
	for _, runtime := range []*clusterbootstrap.GroupRuntime{node.runtime, target} {
		active, err := kv.PrefixCommitTSFenceEnabled(ctx, runtime.Store)
		require.NoError(t, err)
		require.True(t, active, "commit timestamp fence recovered in group %d", runtime.Spec.ID)
	}
	values, err := client.LRange(ctx, key, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"first", "second", "after", "after-failover"}, values)
	ttl, err := client.PTTL(ctx, key).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 5*time.Minute)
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
	assertProtectedV4RedisConcurrentList(t, ctx, client.WithTimeout(35*time.Second))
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

func prepareV4CatalogQuorum(t *testing.T, base, artifacts string, identities []*multiEnablementIdentity) (mvccActivationTrust, uint64) {
	t.Helper()
	legacy := multiEnablementStart(t, base, identities, false)
	multiEnablementPopulate(t, legacy)
	leader := multiEnablementLeader(t, legacy)
	retiredFloor := retireV4BaselineRedisFence(t, legacy, leader)
	clock := kv.NewHLC()
	clock.Observe(leader.runtime.Store.LastCommitTS())
	enablementLegacyPut(t, leader.runtime.Engine, clock.Next(), "v4-moved", "held history")
	cut := leader.runtime.Engine.Status().AppliedIndex
	for _, node := range legacy {
		require.Eventually(t, func() bool { return node.runtime.Engine.Status().LastSnapshotIndex >= cut }, enablementE2EWait, 20*time.Millisecond)
	}
	multiEnablementStop(t, legacy)
	return certifyV4DataBaseline(t, base, artifacts, identities, 1), retiredFloor
}

func assertV4InheritedRedisFence(t *testing.T, ctx context.Context, target *multiEnablementProcess,
	decision distribution.MigrationDecision, floor uint64,
) {
	t.Helper()
	key := []byte(v4BaselineRedisFence)
	owned, finish, err := target.domain.OperationAdmission(ctx, decision.Cut.TargetGroup, kv.AdmissionData)
	require.NoError(t, err)
	defer func() { require.NoError(t, finish(nil)) }()
	present, err := target.shards.CommittedVersionAtAuthoritative(owned, key, floor)
	require.NoError(t, err)
	require.False(t, present, "a retired fence is absent from the export")
	latest, present, err := target.shards.LatestCommitTS(owned, key)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, floor, latest, "the inherited floor survives as virtual OCC evidence")
}

func v4ReplicaRedisFenceFloor(t *testing.T, ctx context.Context, rt *clusterbootstrap.GroupRuntime) uint64 {
	t.Helper()
	reader := testutil.RequireType[store.RedisFenceGCStateReader](t, rt.Store)
	progress, err := reader.RedisFenceGCProgress(ctx)
	require.NoError(t, err)
	return progress.ReadFloor
}

// Carry a floor from a preexisting deployment through the protected baseline.
// The legacy production worker first removes the real fence on every replica.
func retireV4BaselineRedisFence(t *testing.T, legacy []*multiEnablementProcess, leader *multiEnablementProcess) uint64 {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var workers errgroup.Group
	defer func() {
		cancel()
		require.NoError(t, workers.Wait())
	}()
	for _, node := range legacy {
		workers.Go(func() error {
			kv.RunRedisFenceGC(ctx, node.runtime.Spec.ID, node.shard, 0)
			return nil
		})
	}
	reader := testutil.RequireType[store.RedisFenceGCStateReader](t, leader.runtime.Store)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		progress, err := reader.RedisFenceGCProgress(ctx)
		require.NoError(c, err)
		require.Positive(c, progress.Sequence)
	}, enablementE2EWait, 100*time.Millisecond)

	key := []byte(v4BaselineRedisFence)
	start := leader.runtime.Store.LastCommitTS()
	ts := start + 1
	txn := kv.NewTransactionWithProposer(leader.runtime.Engine)
	defer txn.Close()
	_, err := txn.Commit(ctx, []*pb.Request{
		bootstrapMigrationFenceTxn(pb.Phase_NONE, key, nil, []byte(store.RedisFenceValue), start, ts, 0),
	})
	require.NoError(t, err)
	exists, err := leader.runtime.Store.CommittedVersionAt(ctx, key, ts)
	require.NoError(t, err)
	require.True(t, exists, "the marked fence exists before retention is advanced")
	readers := make([]store.RedisFenceGCStateReader, 0, len(legacy))
	for _, node := range legacy {
		testutil.RequireType[store.RetentionController](t, node.runtime.Store).SetMinRetainedTS(ts)
		readers = append(readers, testutil.RequireType[store.RedisFenceGCStateReader](t, node.runtime.Store))
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for i, node := range legacy {
			progress, err := readers[i].RedisFenceGCProgress(ctx)
			require.NoError(c, err)
			require.Equal(c, ts, progress.ReadFloor)
			exists, err := node.runtime.Store.CommittedVersionAt(ctx, key, ts)
			require.NoError(c, err)
			require.False(c, exists)
		}
	}, enablementE2EWait, 100*time.Millisecond)
	return ts
}

func seedV4ResolvedLockHistory(t *testing.T, ctx context.Context, leader *multiEnablementProcess) {
	t.Helper()
	key := []byte(v4AbortedTxnKey)
	var owned context.Context
	var finish func(error) error
	var err error
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		owned, finish, err = leader.domain.OperationAdmission(ctx, leader.runtime.Spec.ID, kv.AdmissionData)
		require.NoError(c, err)
	}, enablementE2EWait, bootstrapE2EWaitInterval)
	start := leader.runtime.Store.LastCommitTS() + 1
	txn := kv.NewTransactionWithProposer(leader.runtime.Engine)
	defer txn.Close()
	for _, phase := range []pb.Phase{pb.Phase_PREPARE, pb.Phase_ABORT} {
		_, err = txn.Commit(owned, []*pb.Request{bootstrapMigrationFenceTxn(phase, key, nil, []byte("aborted"), start, start+1, 0)})
		if err != nil {
			break
		}
	}
	require.NoError(t, finish(err))
	st := leader.runtime.Store
	lock := []byte(v4AbortedTxnLockKey)
	historical, err := st.GetAt(ctx, lock, start)
	require.NoError(t, err)
	require.NotEmpty(t, historical, "the lock is still present in the earlier snapshot")
	_, err = st.GetAt(ctx, lock, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound, "ABORT hides the lock from the current view")
	tombstone, err := st.CommittedVersionAt(ctx, lock, start+1)
	require.NoError(t, err)
	require.True(t, tombstone)
	versions, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
		StartKey: lock, EndKey: store.PrefixScanEnd(lock), MaxCommitTSInclusive: ^uint64(0),
		KeyFamily: distribution.MigrationFamilyTxnLock, MaxVersions: 8, MaxBytes: 1 << 10, MaxScannedBytes: 1 << 10,
	})
	require.NoError(t, err)
	require.True(t, versions.Done)
	require.Empty(t, versions.Versions, "legacy export excludes even explicitly selected historical txn locks")
}

func startV4CatalogPeer(t *testing.T, base string, identity *multiEnablementIdentity,
	targetBase string, targetIdentity *multiEnablementIdentity, tso *v4DedicatedTSOPeer,
) (*multiEnablementProcess, *adapter.DistributionServer, *distribution.Engine, *clusterbootstrap.GroupRuntime) {
	t.Helper()
	rootSpec := noderuntime.GroupSpec{ID: 1, Address: identity.address}
	root, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, rootSpec,
		noderuntime.GroupDataDir(base, identity.id, rootSpec.ID, false), identity.configDir)
	require.NoError(t, err)
	tsoSpec := noderuntime.GroupSpec{ID: noderuntime.DedicatedTSORaftGroupID, Address: tso.identity.address}
	tsoStore, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, tsoSpec, tso.identity.dir, tso.identity.configDir)
	require.NoError(t, err)
	targetGroup := noderuntime.GroupSpec{ID: 2, Address: targetIdentity.address}
	target, err := clusterbootstrap.LoadGroupBootstrapSpec(identity.id, targetGroup, targetIdentity.dir, targetIdentity.configDir)
	require.NoError(t, err)
	specs := []noderuntime.GroupSpec{rootSpec, tsoSpec, targetGroup}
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
	targetRuntime, targetShard := open(targetBase, targetGroup, target)
	runtimes := []*clusterbootstrap.GroupRuntime{rootRuntime, tsoRuntime, targetRuntime}
	shards := map[uint64]*kv.ShardGroup{rootSpec.ID: rootShard, tsoSpec.ID: tsoShard, targetGroup.ID: targetShard}
	p := &multiEnablementProcess{runtime: rootRuntime, shard: rootShard, domain: domain, served: make(chan error, 1)}
	p.ctx, p.cancel = context.WithCancel(t.Context())
	t.Cleanup(p.cancel)
	p.eg, p.ctx = errgroup.WithContext(p.ctx)
	p.cleanup.Add(tsoRuntime.Close)
	p.cleanup.Add(targetRuntime.Close)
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
	registerV4DataReadServices(p.server, rootRuntime, rootShard, p.shards, shards, coordinate)
	targetServer := grpc.NewServer(raftRuntimeServerOptions(targetRuntime.TransportServerOptions, auth)...)
	clusterbootstrap.RuntimeCore(targetRuntime).RegisterGRPC(targetServer)
	registerV4DataReadServices(targetServer, targetRuntime, targetShard, p.shards, shards, coordinate)
	serveV4AdditionalPeer(t, p, targetRuntime, targetServer)
	clusterbootstrap.StartBootstrapActivationWorkers(p.ctx, p.eg, []*clusterbootstrap.GroupRuntime{rootRuntime, targetRuntime}, shards)
	server := adapter.NewDistributionServer(routes, catalog, adapter.WithFixedCatalogStore(rootRuntime.Store),
		adapter.WithDistributionCoordinator(p.coordinate), protectedV4SplitOption(rootRuntime, catalog, runtimes, remoteV4TestToken, nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}.SplitMigrationPeerAuthReadinessGate, routes, p.coordinate))
	pb.RegisterDistributionServer(p.server, server)
	registerProtectedV4Services(p.server, rootRuntime, runtimes, remoteV4TestToken)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", rootSpec.Address)
	require.NoError(t, err)
	go func() { p.served <- p.server.Serve(listener) }()
	return p, server, routes, targetRuntime
}

func registerV4DataReadServices(server *grpc.Server, rt *clusterbootstrap.GroupRuntime, local *kv.ShardGroup,
	shardStore *kv.ShardStore, shards map[uint64]*kv.ShardGroup, coordinate kv.Coordinator,
) {
	pb.RegisterRawKVServer(server, adapter.NewGRPCServer(shardStore, coordinate))
	internalOpts := internalTimestampOptions(coordinate)
	internalOpts = append(internalOpts, internalReadWatermarkOptions(true, rt, shards)...)
	internalOpts = append(internalOpts, dedicatedTimestampCutoverOptions(shards)...)
	internalOpts = append(internalOpts, clusterbootstrap.BootstrapInternalPolicyOptions(rt, local.Proposer())...)
	internalOpts = append(internalOpts, adapter.WithInternalAdminProposer(local.Proposer()),
		adapter.WithInternalStore(rt.Store), adapter.WithInternalPrimaryCommitEvidence(shardStore),
		adapter.WithInternalMigrationExportRouting(rt.Spec.ID, nil))
	pb.RegisterInternalServer(server, adapter.NewInternalWithEngine(nil, rt.Engine, coordinate.Clock(), nil, internalOpts...))
}

func waitForV4Activations(t *testing.T, rootRuntimes, targets []*clusterbootstrap.GroupRuntime) {
	t.Helper()
	for i, root := range rootRuntimes {
		for _, rt := range []*clusterbootstrap.GroupRuntime{root, targets[i]} {
			st := testutil.RequireType[store.MVCCActivationStore](t, rt.Store)
			require.Eventually(t, func() bool {
				_, ok, err := st.ReadMVCCActivation(t.Context())
				return err == nil && ok
			}, enablementE2EWait, 20*time.Millisecond)
		}
	}
}

func provisionV4Replicas(t *testing.T, identities, targetIdentities []*multiEnablementIdentity, provisions []string) {
	t.Helper()
	for i, identity := range identities {
		provisions[i] = t.TempDir()
		for _, peer := range []*multiEnablementIdentity{identity, targetIdentities[i]} {
			require.NoError(t, provisionOfflineMVCCRecovery(t.Context(), peer.dir, provisions[i], peer.id, offlineMVCCKeys{}, peer.configDir))
		}
	}
}

func waitForV4TargetCatchup(t *testing.T, targetLeader *clusterbootstrap.GroupRuntime, targets []*clusterbootstrap.GroupRuntime) {
	t.Helper()
	// Public readiness can precede catch-up to the new leader's term.
	targetApplied := targetLeader.Engine.Status().AppliedIndex
	for _, target := range targets {
		require.Eventually(t, func() bool {
			return target.PublicReady() && target.Engine.Status().AppliedIndex >= targetApplied
		}, enablementE2EWait, 20*time.Millisecond)
	}
}

func snapshotV4RedisWrites(t *testing.T, ctx context.Context, remoteTarget *clusterbootstrap.GroupRuntime) {
	t.Helper()
	require.NoError(t, waitV4RedisSnapshot(ctx, remoteTarget), "snapshot includes Redis writes before restart")
}

func waitV4RedisSnapshot(parent context.Context, target *clusterbootstrap.GroupRuntime) error {
	// Progress entries advance AppliedIndex too. Only the writes before this
	// wait must be in the snapshot used for restart.
	required := target.Engine.Status().AppliedIndex
	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, enablementE2EWait)
	defer cancel()
	attempts := 0
	// An admission can be canceled independently of either deadline. Capture
	// both context errors before cleanup and preserve the proposal error.
	failure := func(err error) error {
		state := target.Engine.Status()
		return errors.Wrapf(err,
			"waiting for Redis snapshot required_index=%d applied_index=%d snapshot_index=%d term=%d progress_attempts=%d elapsed=%s parent_err=%v wait_err=%v",
			required, state.AppliedIndex, state.LastSnapshotIndex, state.Term, attempts, time.Since(started), parent.Err(), ctx.Err())
	}
	if err := checkV4SnapshotMarkers(ctx, target.Store); err != nil {
		return failure(err)
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for target.Engine.Status().LastSnapshotIndex < required {
		select {
		case <-ctx.Done():
			return failure(ctx.Err())
		case <-tick.C:
		}
		if target.Engine.Status().LastSnapshotIndex < required {
			attempts++
			if err := advanceV4RedisSnapshot(ctx, target); err != nil {
				return failure(err)
			}
		}
	}
	return nil
}

func checkV4SnapshotMarkers(ctx context.Context, st store.MVCCStore) error {
	fenced, err := kv.CommitTSFenceEnabled(ctx, st)
	if err != nil {
		return errors.Wrap(err, "read commit timestamp fence")
	}
	if !fenced {
		return errors.New("commit timestamp fence inactive before snapshot")
	}
	active, err := kv.MigrationVersionIdentityEnabled(ctx, st)
	if err != nil {
		return errors.Wrap(err, "read migration version identity")
	}
	if !active {
		return errors.New("migration version identity inactive before snapshot")
	}
	return nil
}

func advanceV4RedisSnapshot(ctx context.Context, target *clusterbootstrap.GroupRuntime) error {
	// Repeating an enabled fence is idempotent, even after the prefix
	// upgrade. Identity activation requires the original fixed catalog.
	owned, finish, err := target.BootstrapDomain.OperationAdmission(ctx, target.Spec.ID, kv.AdmissionData)
	if err != nil {
		return errors.Wrap(err, "admit snapshot progress")
	}
	result, err := target.Engine.Propose(owned, kv.EncodeCommitTSFenceActivation())
	if err := finish(err); err != nil {
		return errors.Wrap(err, "propose snapshot progress")
	}
	if result == nil || result.CommitIndex == 0 {
		return errors.New("snapshot progress missing commit index")
	}
	if result.Response != nil {
		return errors.Errorf("snapshot progress rejected on apply: %v", result.Response)
	}
	return nil
}

func enableV4MVCCQuorum(t *testing.T, rt *clusterbootstrap.GroupRuntime, identities []*multiEnablementIdentity, trust mvccActivationTrust, artifacts string) {
	t.Helper()
	conf, _, ready := testutil.RequireType[scopedMigrationNativeConfiguration](t, rt.Engine).NativeConfigurationSnapshot()
	require.True(t, ready)
	logical := kv.MVCCActivationCommand{Group: trust.Group, Lineage: trust.Lineage, Configuration: conf}
	for _, identity := range identities {
		require.NoError(t, trust.addApproval(&logical, identity.raw.Local, learnerTestSigningKey(t, identity)))
	}
	writeMVCCActivationTestJSON(t, artifacts, fmt.Sprintf("group-%d.request.json", rt.Spec.ID), logical)
	require.NoError(t, watchMVCCActivation(t.Context(), rt, rt.Engine, artifacts))
}

func enableV4HistoryQuorum(t *testing.T, rt *clusterbootstrap.GroupRuntime, identities []*multiEnablementIdentity, trust mvccActivationTrust) error {
	t.Helper()
	conf, _, ready := testutil.RequireType[scopedMigrationNativeConfiguration](t, rt.Engine).NativeConfigurationSnapshot()
	require.True(t, ready)
	if err := waitV4HistoryFences(t.Context(), rt); err != nil {
		return err
	}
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
	return nil
}

func waitV4HistoryFences(parent context.Context, rt *clusterbootstrap.GroupRuntime) error {
	// Bound both idempotent proposals and every retry by one readiness deadline.
	ctx, cancel := context.WithTimeout(parent, enablementE2EWait)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var last error
	for ctx.Err() == nil && time.Now().Before(deadline) {
		// A fatal error can close the arbiter during backoff without
		// canceling the parent. Do not replace the last failed proposal
		// with a new admission error when no retry can run.
		if _, closed := rt.BootstrapDomain.Admission.RotationStatus(); closed != nil {
			break
		}
		last = enableV4HistoryFences(ctx, rt)
		if !retryableV4HistoryFailure(last) {
			break
		}
		// Begin also reports ErrClosed while a catalog is still loading.
		// RotationStatus exposes permanent closure and its latched cause.
		if _, closed := rt.BootstrapDomain.Admission.RotationStatus(); closed != nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(min(35*time.Millisecond, time.Until(deadline))):
		}
	}
	// The retry timer may win the select just as the parent expires.
	// Report the last failed proposal on either exit from the wait.
	ended := ctx.Err()
	if ended == nil && !time.Now().Before(deadline) {
		ended = context.DeadlineExceeded
	}
	// Check again after the wait. The arbiter can latch a failure
	// during backoff or alongside a non-retryable cancellation.
	_, closed := rt.BootstrapDomain.Admission.RotationStatus()
	return errors.Join(ended, last, closed)
}

func retryableV4HistoryFailure(err error) bool {
	return errors.IsAny(err, raftadmission.ErrClosed, raftadmission.ErrStale, raftengine.ErrStaleAdmissionTerm,
		raftengine.ErrLeadershipLost, raftengine.ErrNotLeader, raftengine.ErrLeadershipTransferInProgress,
		raftengine.ErrVersionCASUnavailable)
}

func enableV4HistoryFences(ctx context.Context, rt *clusterbootstrap.GroupRuntime) error {
	owned, finish, err := rt.BootstrapDomain.OperationAdmission(ctx, rt.Spec.ID, kv.AdmissionData)
	if err != nil {
		return errors.Wrap(err, "admit history activation")
	}
	// A recording proposer can call FailNow. Release the admission even
	// when the goroutine exits before either proposal returns.
	completed := false
	defer func() {
		if !completed {
			_ = finish(context.Canceled)
		}
	}()
	err = proposeV4HistoryFence(owned, rt.Engine, "commit timestamp fence", kv.EncodeCommitTSFenceActivation())
	if err == nil {
		state := rt.Engine.Status()
		proof := raftengine.VersionCASProof{Term: state.Term, ConfigurationIndex: state.ConfigurationIndex}
		err = proposeV4HistoryFence(raftengine.WithVersionCASProof(owned, proof), rt.Engine,
			"migration version identity", kv.EncodeMigrationVersionIdentityActivation())
	}
	// An election in another local group can revoke just this admission.
	// Check before finish, which cancels the owned context on every path.
	if errors.Is(err, context.Canceled) && owned.Err() != nil && ctx.Err() == nil {
		err = errors.Join(raftadmission.ErrStale, err)
	}
	completed = true
	return finish(err)
}

func proposeV4HistoryFence(ctx context.Context, proposer raftengine.Proposer, name string, data []byte) error {
	result, err := proposer.Propose(ctx, data)
	if err != nil {
		return errors.Wrap(err, name)
	}
	if result == nil {
		return errors.Errorf("%s: missing result", name)
	}
	if result.CommitIndex == 0 {
		return errors.Errorf("%s: missing commit index", name)
	}
	if result.Response != nil {
		// An FSM rejection is terminal even if it names an admission error.
		return errors.Errorf("%s: rejected on apply: %v", name, result.Response)
	}
	return nil
}

func v4TestBaseline(t *testing.T, dir string, group uint64) raftbootstrap.BaselineManifest {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("group-%d.baseline", group)))
	require.NoError(t, err)
	manifest, err := raftbootstrap.ParseBaselineManifest(raw)
	require.NoError(t, err)
	return manifest
}

func prepareV4TargetQuorum(t *testing.T, base, artifacts string, identities []*multiEnablementIdentity) mvccActivationTrust {
	t.Helper()
	const groupID = 2
	var voters []raftengine.Server
	for i := range identities[0].raw.Members {
		identities[0].raw.Members[i].Groups = []uint64{groupID}
	}
	for _, identity := range identities {
		identity.dir = noderuntime.GroupDataDir(base, identity.id, groupID, false)
		multiEnablementWriteGroupConfig(t, identity, groupID)
		voters = append(voters, raftengine.Server{ID: identity.id, Address: identity.address, Suffrage: noderuntime.VoterSuffrage})
	}
	var legacy []*multiEnablementProcess
	t.Cleanup(func() { multiEnablementStop(t, legacy) })
	for _, identity := range identities {
		legacy = append(legacy, multiEnablementStartGroupMember(t, base, identity, voters, false, groupID))
	}
	multiEnablementPopulateAtCut(t, legacy, false)
	multiEnablementStop(t, legacy)
	return certifyV4DataBaseline(t, base, artifacts, identities, groupID)
}

func certifyV4DataBaseline(t *testing.T, base, artifacts string, identities []*multiEnablementIdentity, groupID uint64) mvccActivationTrust {
	t.Helper()
	manifest := multiEnablementGroupBaseline(t, identities, groupID)
	trust := installLearnerTestTrust(t, artifacts, identities[0], identities[1], manifest)
	key := learnerTestSigningKey(t, identities[2])
	trust.Members[identities[2].raw.Local] = key[ed25519.SeedSize:]
	writeMVCCActivationTestJSON(t, artifacts, fmt.Sprintf("group-%d.trust.json", groupID), trust)
	acks := make([][]byte, 0, len(identities))
	for _, identity := range identities {
		acks = append(acks, multiEnablementPrepareAck(t, identity, manifest))
	}
	payload, err := clusterbootstrap.AssembleBootstrapActivation(manifest, manifest.BaselineContext, acks)
	require.NoError(t, err)
	path := filepath.Join(base, "activation.bin")
	require.NoError(t, os.WriteFile(path, payload, 0o600))
	for _, identity := range identities {
		identity.raw.ActivationFile = path
		multiEnablementWriteGroupConfig(t, identity, groupID)
	}

	// Accept the native bootstrap baseline on all voters before loading the
	// separate MVCC activation trust.
	t.Setenv(mvccProtectedBaselineDirEnv, "")
	t.Setenv(mvccActivationDirEnv, "")
	var protected []*multiEnablementProcess
	t.Cleanup(func() { multiEnablementStop(t, protected) })
	for _, identity := range identities {
		protected = append(protected, multiEnablementStartGroupMember(t, base, identity, nil, true, groupID))
	}
	active := multiEnablementLeader(t, protected)
	clusterbootstrap.StartBootstrapActivationWorkers(active.ctx, active.eg, []*clusterbootstrap.GroupRuntime{active.runtime},
		map[uint64]*kv.ShardGroup{groupID: active.shard})
	multiEnablementAssertActivePolicy(t, protected, manifest)
	multiEnablementStop(t, protected)
	t.Setenv(mvccProtectedBaselineDirEnv, artifacts)
	t.Setenv(mvccActivationDirEnv, artifacts)
	return trust
}

func v4TargetLeader(t *testing.T, runtimes []*clusterbootstrap.GroupRuntime) *clusterbootstrap.GroupRuntime {
	t.Helper()
	var leader *clusterbootstrap.GroupRuntime
	require.Eventually(t, func() bool {
		for _, rt := range runtimes {
			if rt.PublicReady() && rt.Engine.State() == raftengine.StateLeader {
				leader = rt
				return true
			}
		}
		return false
	}, enablementE2EWait, 20*time.Millisecond)
	return leader
}

func waitForV4DataQuorums(t *testing.T, nodes []*multiEnablementProcess, targets []*clusterbootstrap.GroupRuntime) {
	t.Helper()
	for i, node := range nodes {
		for _, rt := range []*clusterbootstrap.GroupRuntime{node.runtime, targets[i]} {
			meta := testutil.RequireType[store.RaftControlMetadataStore](t, rt.Store)
			require.Eventually(t, func() bool {
				_, err := store.ReadRouteActivationRecord(t.Context(), meta)
				return err == nil && rt.PublicReady()
			}, enablementE2EWait, 20*time.Millisecond)
		}
	}
}

// Verify the actual marker in the destination generation, independently
// of the virtual conflict floor inherited from the pre-split owner.
func protectedListFenceTS(t *testing.T, ctx context.Context, routes *distribution.Engine, target *clusterbootstrap.GroupRuntime, list string, ts uint64) uint64 {
	t.Helper()
	route, ok := routes.GetRoute([]byte(list))
	require.True(t, ok)
	key := []byte("!redis|txn-wide-list|" + list)
	binding, err := kv.AppliedGenerationLookup(migrationwire.Codec{})(ctx, target.Store, target.Spec.ID, route.RouteID, key, append(bytes.Clone(key), 0))
	require.NoError(t, err)
	meta := testutil.RequireType[store.RaftControlMetadataStore](t, target.Store)
	record, err := binding.GetAt(ctx, meta, key, ts)
	require.NoError(t, err)
	require.False(t, record.Tombstone)
	require.Equal(t, []byte(store.RedisFenceValue), record.Value)
	return record.TS
}
