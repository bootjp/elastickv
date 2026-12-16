package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestServerRejectsLegacyFSMBeforeRaftStartup(t *testing.T) {
	baseDir := t.TempDir()
	ep := bootstrapE2EEndpoint{id: "n1", raftAddr: "127.0.0.1:30001", redisAddr: "127.0.0.1:30002"}
	groupDir := noderuntime.GroupDataDir(baseDir, ep.id, 1, false)
	require.NoError(t, os.MkdirAll(groupDir, 0o700))
	legacy, err := store.NewPebbleStore(filepath.Join(groupDir, "fsm.db"))
	require.NoError(t, err)
	require.NoError(t, legacy.Close())

	_, err = startBootstrapE2ENode(baseDir, ep, bootstrapE2EListeners{}, false, "", noderuntime.RaftEngineEtcd)
	require.ErrorContains(t, err, "/elastickv-mvcc-migrate -group-dir")
	require.ErrorContains(t, err, groupDir)
}

func TestMemComparableThreeReplicaRestart(t *testing.T) {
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
