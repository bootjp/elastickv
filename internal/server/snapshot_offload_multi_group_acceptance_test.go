package server

import (
	"fmt"
	"math"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/snapshotoffload"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type offloadGroupFixture struct {
	id       uint64
	key      string
	value    string
	writeKey string
}

func TestSnapshotOffloadThreeNodeTwoGroupRecoveryAcceptance(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "4")
	cfg := offloadAcceptanceFlags(t)
	groups := []offloadGroupFixture{
		{id: 1, key: "a-original", value: "source-group-1", writeKey: "a-after-restore"},
		{id: 2, key: "z-original", value: "source-group-2", writeKey: "z-after-restore"},
	}
	groupIDs := []uint64{1, 2}
	sourceDir := t.TempDir()
	endpoints, listeners := allocateBootstrapE2EMultiGroupEndpoints(t, offloadAcceptanceNodeCount, groupIDs)
	t.Cleanup(func() { closeBootstrapE2EMultiGroupListeners(listeners) })
	for i := range endpoints {
		endpoints[i].shardRanges = ":m=1,m:=2"
	}
	source, clients := startOffloadMultiGroupCluster(t, sourceDir, endpoints, listeners, groupIDs, bootstrapGroupPeersArg(endpoints, groupIDs))
	objects, err := snapshotoffload.NewLocalStore(cfg.LocalDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, objects.Close()) })
	stops := make([]func(), len(source))
	for i, node := range source {
		stops[i] = startOffloadAcceptanceWorker(t, cfg, sourceDir, node, true)
	}
	committed := make([]uint64, len(groups))
	for i, group := range groups {
		leader := waitForGroupLeader(t, source, group.id, offloadAcceptanceTimeout, offloadAcceptancePoll)
		committed[i] = putOffloadAcceptanceValue(t, clients[leader], group.key, group.value)
	}
	// The fixture has no concurrent writers. Each checkpoint covers the
	// committed value in its group and publishes through the periodic scheduler.
	manifests := make([]snapshotoffload.Manifest, len(groups))
	digests := make([]string, len(groups))
	for i, group := range groups {
		leader := waitForGroupLeader(t, source, group.id, offloadAcceptanceTimeout, offloadAcceptancePoll)
		manifest := checkpointOffloadAcceptance(t, objects, source[leader], clients[leader], group.id, group.key+"-checkpoint", committed[i])
		manifests[i], digests[i] = waitForApprovedOffloadAcceptanceManifest(t, objects, sourceDir, source, manifest, true)
		t.Logf("source group %d published snapshot %d", group.id, manifests[i].SnapshotIndex)
	}

	// Reserve new addresses while the source still owns its listeners.
	replacements, replacementListeners := allocateBootstrapE2EMultiGroupEndpoints(t, offloadAcceptanceNodeCount, groupIDs)
	t.Cleanup(func() { closeBootstrapE2EMultiGroupListeners(replacementListeners) })
	for i := range replacements {
		replacements[i].id = fmt.Sprintf("replacement-%d", i+1)
	}
	for _, stop := range stops {
		stop()
	}
	closeBootstrapE2ENodes(t, source)
	clear(source)
	require.NoError(t, objects.Close())
	durableObjects, err := snapshotoffload.NewLocalStore(cfg.LocalDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, durableObjects.Close()) })

	destDir := t.TempDir()
	for i, group := range groups {
		restoreOffloadMultiGroupReplicas(t, durableObjects, destDir, replacements, group.id, manifests[i], digests[i])
	}
	// No explicit route seed or bootstrap peers. Startup must load the
	// restored catalog and the per-group peer inventory from disk.
	restored, restartedClients := startOffloadMultiGroupCluster(t, destDir, replacements, replacementListeners, groupIDs, "")
	for i, group := range groups {
		assertOffloadGroupRecovery(t, restored, restartedClients, group.id, group.key, group.value, manifests[i].SnapshotIndex)
	}
	for i, group := range groups {
		leader := waitForGroupLeader(t, restored, group.id, offloadAcceptanceTimeout, offloadAcceptancePoll)
		newValue := "restored-" + group.value
		index := putOffloadAcceptanceValue(t, restartedClients[leader], group.writeKey, newValue)
		require.Greater(t, index, manifests[i].SnapshotIndex)
		assertOffloadGroupRecovery(t, restored, restartedClients, group.id, group.writeKey, newValue, index)
		t.Logf("replacement group %d restored snapshot %d and replicated through %d", group.id, manifests[i].SnapshotIndex, index)
	}
}

func startOffloadMultiGroupCluster(t *testing.T, root string, endpoints []bootstrapE2EMultiGroupEndpoint,
	listeners []bootstrapE2EMultiGroupListeners, groupIDs []uint64, peers string,
) ([]*bootstrapE2ENode, []pb.RawKVClient) {
	t.Helper()
	nodes := make([]*bootstrapE2ENode, len(endpoints))
	t.Cleanup(func() { closeBootstrapE2ENodes(t, nodes) })
	clientEndpoints := make([]bootstrapE2EEndpoint, len(endpoints))
	for i, endpoint := range endpoints {
		node, err := startBootstrapE2EMultiGroupNode(root, endpoint, listeners[i], peers != "", groupIDs, peers, noderuntime.RaftEngineEtcd)
		require.NoError(t, err)
		nodes[i] = node
		clientEndpoints[i].raftAddr = endpoint.raftAddrs[groupIDs[0]]
	}
	waitForMultiGroupBootstrapClusterConfig(t, nodes, endpoints, groupIDs, offloadAcceptanceTimeout, offloadAcceptancePoll)
	clients, conns := rawKVClients(t, clientEndpoints)
	t.Cleanup(func() { closeGRPCConns(conns) })
	return nodes, clients
}

func restoreOffloadMultiGroupReplicas(t *testing.T, objects *snapshotoffload.LocalStore, root string,
	endpoints []bootstrapE2EMultiGroupEndpoint, groupID uint64, manifest snapshotoffload.Manifest, digest string,
) {
	t.Helper()
	require.Equal(t, groupID, manifest.GroupID)
	peers := make([]etcdraftengine.Peer, 0, len(endpoints))
	for _, endpoint := range endpoints {
		peers = append(peers, etcdraftengine.Peer{
			NodeID: etcdraftengine.DeriveNodeID(endpoint.id), ID: endpoint.id, Address: endpoint.raftAddrs[groupID],
			Suffrage: etcdraftengine.SuffrageVoter,
		})
	}
	for _, endpoint := range endpoints {
		dest := noderuntime.GroupDataDir(root, endpoint.id, groupID, true)
		restoreOffloadAcceptanceReplica(t, objects, manifest, digest, dest, peers)
	}
}

func assertOffloadGroupRecovery(t *testing.T, nodes []*bootstrapE2ENode, clients []pb.RawKVClient,
	groupID uint64, key, value string, minimumIndex uint64,
) {
	t.Helper()
	for i, node := range nodes {
		route, found := node.distEngine.GetRoute([]byte(key))
		require.True(t, found)
		require.Equal(t, groupID, route.GroupID, "restored catalog on %s", node.id)
		runtime := clusterbootstrap.FindDefaultGroupRuntime(node.runtimes, groupID)
		require.NotNil(t, runtime)
		reader, ok := runtime.StateMachine.(raftengine.AppliedIndexReader)
		require.True(t, ok)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			require.GreaterOrEqual(c, runtime.Engine.Status().AppliedIndex, minimumIndex)
			applied, present, err := reader.LastAppliedIndex()
			require.NoError(c, err)
			require.True(c, present)
			require.GreaterOrEqual(c, applied, minimumIndex)
			got, err := runtime.Store.GetAt(t.Context(), []byte(key), math.MaxUint64)
			require.NoError(c, err)
			require.Equal(c, value, string(got))
		}, offloadAcceptanceTimeout, offloadAcceptancePoll, "group %d on %s", groupID, node.id)
		requireOffloadAcceptanceValues(t, clients[i], map[string]string{key: value})
	}
}
