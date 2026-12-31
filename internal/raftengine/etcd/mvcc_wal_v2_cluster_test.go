package etcd

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2ThreeVoterRestart(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) { checkObservedVoterRestart(t, mode == "async") })
	}
}

func checkObservedVoterRestart(t *testing.T, async bool) {
	t.Helper()
	cluster, replicas := openInspectedCluster(t)
	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, async)
	checkVoterWritesAndRestart(t, cluster, replicas, async)
}

func openInspectedCluster(t *testing.T) (*v2MVCCCluster, []mvccWALV2ClusterReplica) {
	t.Helper()
	cluster := newV2MVCCCluster(t, 1)
	cluster.withActivation = true
	cluster.open(true, store.MVCCActivation{}, [32]byte{})
	leader := waitForLeaderNode(t, cluster.nodes)
	proposeWALV2TestValue(t, leader.engine, 1, "before activation")
	activation, _ := cluster.activate(leader)
	cluster.waitForAllApplied(activation.Index)
	cluster.close()

	replicas := make([]mvccWALV2ClusterReplica, len(cluster.nodes))
	activationEntry := raftengine.AppliedEntryIdentity{
		Index: activation.Index, Term: activation.Term, Digest: activation.EntryDigest,
	}
	for i, node := range cluster.nodes {
		replicas[i].provision = t.TempDir()
		owner, err := AcquireRaftDirectoryOwnership(node.dir)
		require.NoError(t, err)
		replicas[i].owner = owner
		t.Cleanup(func() {
			if replicas[i].owner != nil {
				require.NoError(t, replicas[i].owner.Close())
			}
		})
		require.NoError(t, ProvisionMVCCRecovery(t.Context(), node.dir, replicas[i].provision, owner,
			cluster.groupID, node.peer.NodeID, activation.Lineage, activationEntry, MVCCRecoveryEncryption{}))
	}
	t.Cleanup(cluster.close)
	return cluster, replicas
}

func checkVoterWritesAndRestart(t *testing.T, cluster *v2MVCCCluster, replicas []mvccWALV2ClusterReplica, async bool) {
	t.Helper()
	first := cluster.requireLeader(0)
	firstCommit := proposeWALV2TestValue(t, first.engine, 2, "first v2 write")
	cluster.waitForAllApplied(firstCommit)
	second := cluster.requireLeader(1)
	lastApplied := proposeWALV2TestValue(t, second.engine, 3, "after leadership transfer")
	cluster.waitForAllApplied(lastApplied)
	cluster.requireWALV2TestValue(3, "after leadership transfer")
	cluster.close()
	requireWALV2TestCommits(t, replicas, lastApplied)

	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, async)
	cluster.requireWALV2TestValue(2, "first v2 write")
	cluster.requireWALV2TestValue(3, "after leadership transfer")
	leader := waitForLeaderNode(t, cluster.nodes)
	afterReopen := proposeWALV2TestValue(t, leader.engine, 4, "after reopen")
	cluster.waitForAllApplied(afterReopen)
	cluster.requireWALV2TestValue(4, "after reopen")
	cluster.close()
	requireWALV2TestCommits(t, replicas, afterReopen)
}

type mvccWALV2ClusterReplica struct {
	provision           string
	owner               *RaftDirectoryOwnership
	journal             *mvccWALJournal
	readbacks           int
	useConvertedStartup bool
}

func (c *v2MVCCCluster) reopenWALV2TestStores() {
	c.t.Helper()
	for i, st := range c.stores {
		require.NoError(c.t, st.Close())
		c.stores[i] = nil
	}
	c.reopenStores()
}

func (c *v2MVCCCluster) openWALV2TestEngines(replicas []mvccWALV2ClusterReplica, async bool) {
	c.t.Helper()
	var group errgroup.Group
	for i, node := range c.nodes {
		replica := &replicas[i]
		group.Go(func() error {
			recovery, err := OpenMVCCRecovery(node.dir, replica.provision, c.groupID, node.peer.NodeID, replica.owner)
			if err != nil {
				return err
			}
			replica.journal = recovery.journal
			if replica.useConvertedStartup {
				if err := recovery.EnableConvertedWAL(false, false); err != nil {
					return err
				}
			} else {
				replica.journal.experimentalV2 = true
			}

			verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
				return recovery.VerifyStartup(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
			})
			e, err := Open(c.ctx, OpenConfig{
				NodeID: node.peer.NodeID, LocalID: node.peer.ID, LocalAddress: node.peer.Address,
				DataDir: node.dir, Peers: c.peers, GroupID: c.groupID, Transport: node.transport,
				StateMachine: kv.NewKvFSMWithHLC(c.stores[i], kv.NewHLC(), kv.WithRouteHistory(nil, c.groupID),
					kv.WithAuthenticatedMVCCActivationReplay(recovery.AuthorizeReplay), verify),
				PhaseObservers:   raftengine.PhaseObservers{WALReadback: func(float64) { replica.readbacks++ }},
				asyncMVCCStorage: async, directoryOwnership: replica.owner, mvccWALJournal: replica.journal,
			})
			if err != nil {
				return err
			}
			node.engine = e
			node.adminEngine.Store(e)
			return nil
		})
	}
	require.NoError(c.t, group.Wait())
	for _, node := range c.nodes {
		require.Equal(c.t, async, node.engine.storagePipeline != nil)
	}
}

func (c *v2MVCCCluster) requireWALV2TestValue(timestamp uint64, expected string) {
	c.t.Helper()
	for i, st := range c.stores {
		got, err := st.GetAt(c.ctx, []byte("wal-v2"), timestamp)
		require.NoError(c.t, err, "replica %d", i+1)
		require.Equal(c.t, expected, string(got), "replica %d", i+1)
	}
}

func proposeWALV2TestValue(t *testing.T, engine *Engine, timestamp uint64, value string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: timestamp,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("wal-v2"), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	// The async voter can win an election while reservePipelineProposal
	// still refuses bulk work. Retry only that pre-enqueue refusal.
	for {
		result, err := engine.Propose(ctx, payload)
		if !errors.Is(err, errStorageWorkBackpressure) {
			require.NoError(t, err)
			return result.CommitIndex
		}
		select {
		case <-ctx.Done():
			t.Fatalf("proposal admission did not resume: %v: %v", ctx.Err(), err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func requireWALV2TestCommits(t *testing.T, replicas []mvccWALV2ClusterReplica, minCommit uint64) {
	t.Helper()
	for i, replica := range replicas {
		require.Equal(t, mvccWALV2, replica.journal.current.Version, "replica %d", i+1)
		require.GreaterOrEqual(t, replica.journal.current.Boundary.Commit, minCommit, "replica %d", i+1)
		require.Positive(t, replica.journal.current.Sequence, "replica %d", i+1)
		require.Zero(t, replica.readbacks, "ordinary save invoked readback on replica %d", i+1)
	}
}

func TestMVCCWALV2MixedVoterRestart(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	cluster, replicas := openInspectedCluster(t)
	for i := range replicas {
		replicas[i].useConvertedStartup = true
	}
	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, true)
	cluster.requireLeader(0)
	cluster.close()
	requireMixedWALVoterCommits(t, replicas, -1, 1)

	const converted = 1
	convertMixedWALVoter(t, cluster, replicas, converted)
	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, true)
	v1Leader := cluster.requireLeader(0)
	cluster.waitForAllApplied(proposeWALV2TestValue(t, v1Leader.engine, 2, "v1 leader"))
	v2Leader := cluster.requireLeader(converted)
	index := proposeWALV2TestValue(t, v2Leader.engine, 3, "v2 leader")
	cluster.waitForAllApplied(index)
	cluster.requireWALV2TestValue(3, "v2 leader")
	cluster.close()
	requireMixedWALVoterCommits(t, replicas, converted, index)

	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, true)
	cluster.requireWALV2TestValue(2, "v1 leader")
	cluster.requireWALV2TestValue(3, "v2 leader")
	leader := cluster.requireLeader(2)
	index = proposeWALV2TestValue(t, leader.engine, 4, "after mixed restart")
	cluster.waitForAllApplied(index)
	cluster.requireWALV2TestValue(4, "after mixed restart")
	cluster.close()
	requireMixedWALVoterCommits(t, replicas, converted, index)
}

func convertMixedWALVoter(t *testing.T, cluster *v2MVCCCluster, replicas []mvccWALV2ClusterReplica, index int) {
	t.Helper()
	replica, node := &replicas[index], cluster.nodes[index]
	// The transport fixture opens the engine directly. Add the same marker
	// that the server installs before opening a native group.
	require.NoError(t, os.WriteFile(filepath.Join(node.dir, "raft-engine"), []byte("etcd\n"), 0o600))
	require.NoError(t, replica.owner.Close())
	replica.owner = nil
	require.NoError(t, ConvertWALJournal(t.Context(), node.dir, replica.provision,
		cluster.groupID, node.peer.NodeID, WALJournalUpgrade, func(io.Reader) error { return nil }))
	owner, err := AcquireRaftDirectoryOwnership(node.dir)
	require.NoError(t, err)
	replica.owner = owner
}

func requireMixedWALVoterCommits(t *testing.T, replicas []mvccWALV2ClusterReplica, converted int, minCommit uint64) {
	t.Helper()
	for i, replica := range replicas {
		version := uint8(0)
		if i == converted {
			version = mvccWALV2
		}
		require.False(t, replica.journal.experimentalV2)
		require.Equal(t, version, replica.journal.current.Version, "replica %d", i)
		require.GreaterOrEqual(t, replica.journal.current.Boundary.Commit, minCommit, "replica %d", i)
	}
}
