package server

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestOfflineMVCCMigrationRestartsThreeReplicaGroup(t *testing.T) {
	baseDir, endpoints, nodes := startBootstrapE2ECluster(t, t.TempDir(), 3, 5, noderuntime.RaftEngineEtcd)
	t.Cleanup(func() { closeBootstrapE2ENodes(t, nodes) })
	clients, conns := rawKVClients(t, endpoints)
	key, value := []byte("offline-mvcc-key"), []byte("offline-mvcc-value")
	leader := waitForSingleLeader(t, nodes)
	require.Eventually(t, func() bool { return rawPutWithTimeout(clients[leader], key, value) == nil },
		bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	waitForValueOnAllClients(t, clients, key, value, 20*time.Second, bootstrapE2EWaitInterval, bootstrapE2ERPCRequestTimeout)
	closeGRPCConns(conns)
	closeBootstrapE2ENodes(t, nodes)

	for _, ep := range endpoints {
		groupDir := noderuntime.GroupDataDir(baseDir, ep.id, 1, false)
		owner, err := etcd.AcquireOfflineBaselineOwnership(groupDir)
		require.NoError(t, err)
		commit, digest, err := etcd.ReadOfflineMVCCMigrationCut(t.Context(), groupDir, owner)
		require.NoError(t, err)
		_, err = store.MigratePebbleStoreOffline(t.Context(), filepath.Join(groupDir, "fsm.db"),
			store.MemComparableMigrationCut{AppliedIndex: commit, RaftDigest: digest})
		require.NoError(t, err)
		require.NoError(t, owner.Close())
	}

	t.Setenv("ELASTICKV_REQUIRE_OFFLINE_MVCC_V2", "1")
	for i, ep := range endpoints {
		listeners := bindBootstrapE2EEndpointListeners(t, ep)
		node, err := startBootstrapE2ENode(baseDir, ep, listeners, false, "", noderuntime.RaftEngineEtcd)
		require.NoError(t, err)
		nodes[i] = node
	}
	clients, conns = rawKVClients(t, endpoints)
	defer closeGRPCConns(conns)
	waitForValueOnAllClients(t, clients, key, value, 20*time.Second, bootstrapE2EWaitInterval, bootstrapE2ERPCRequestTimeout)
}
