package etcd

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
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

func TestMVCCV2WithDivergentGCProgressAcrossLeaderSwitch(t *testing.T) {
	const groupID = uint64(1)
	cluster := newV2MVCCCluster(t, groupID)
	cluster.withActivation = true
	cluster.open(true, store.MVCCActivation{}, [32]byte{})
	leader := waitForLeaderNode(t, cluster.nodes)
	proposeMVCCValue(t, leader.engine, "a", "old", 1)
	proposeMVCCValue(t, leader.engine, "a", "anchor", 2)
	activation, configuration := cluster.activate(leader)

	const startupDigestByte = byte(7)
	startupDigest := [32]byte{startupDigestByte}
	cluster.verifyReplicas(activation, configuration, startupDigest)
	cluster.open(false, activation, startupDigest)
	leader = cluster.requireLeader(0)

	// Let one v2 replica physically collect the old version before the group
	// establishes a replicated hold. The leader and the other v2 replica
	// still retain it, so applying one exact cleanup plan must tolerate both
	// local physical states.
	require.NoError(t, cluster.stores[1].Compact(cluster.ctx, 2))
	cluster.requireVersionPresence(1, []bool{true, false, true}, "before hold")

	hold, _ := cluster.prepareAndConfirmHold(leader, activation.Index)
	cleanupPayload, plan := cluster.planCleanup(hold)
	cluster.applyCleanup(leader, cleanupPayload, plan)
	cluster.releaseHold(hold)
}

func TestNativeV2HistoryWithoutMigrationAuthority(t *testing.T) {
	cluster := newV2MVCCCluster(t, 1)
	cluster.open(true, store.MVCCActivation{}, [32]byte{})
	leader := cluster.requireLeader(0)
	proposeMVCCValue(t, leader.engine, "a", "old", 1)
	proposeMVCCValue(t, leader.engine, "a", "anchor", 2)
	cluster.waitForAllApplied(leader.engine.AppliedIndex())
	cluster.requireVersionPresence(2, []bool{true, true, true}, "before GC")
	require.NoError(t, cluster.stores[1].Compact(cluster.ctx, 2))
	hold, _ := cluster.prepareAndConfirmHold(leader, leader.engine.AppliedIndex())
	payload, plan := cluster.planCleanup(hold)
	cluster.applyCleanup(leader, payload, plan)
	cluster.releaseHold(hold)
}

type v2MVCCCluster struct {
	withActivation bool
	t              *testing.T
	ctx            context.Context
	groupID        uint64
	nodes          []*transportTestNode
	peers          []Peer
	stores         []store.MVCCStore
}

func newV2MVCCCluster(t *testing.T, groupID uint64) *v2MVCCCluster {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	return newV2MVCCClusterWithPeers(t, groupID, nodes, peers)
}

func newV2MVCCClusterWithPeers(t *testing.T, groupID uint64, nodes []*transportTestNode, peers []Peer) *v2MVCCCluster {
	t.Helper()
	startTransportTestServers(nodes, peers)
	c := &v2MVCCCluster{t: t, ctx: t.Context(), groupID: groupID, nodes: nodes, peers: peers}
	c.stores = make([]store.MVCCStore, len(nodes))
	for i, node := range nodes {
		var err error
		c.stores[i], err = store.NewPebbleStore(filepath.Join(node.dir, "fsm.db"))
		require.NoError(t, err)
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *v2MVCCCluster) cleanup() {
	c.close()
	for i := range c.stores {
		if c.stores[i] != nil {
			require.NoError(c.t, c.stores[i].Close())
		}
	}
	for _, node := range c.nodes {
		node.server.Stop()
		_ = node.lis.Close()
		require.NoError(c.t, node.transport.Close())
	}
}

func (c *v2MVCCCluster) close() {
	for _, node := range c.nodes {
		if node.engine != nil {
			require.NoError(c.t, node.engine.Close())
			node.engine = nil
			node.adminEngine.Store(nil)
		}
	}
}

func (c *v2MVCCCluster) open(bootstrap bool, activation store.MVCCActivation, digest [32]byte) {
	var eg errgroup.Group
	for i, node := range c.nodes {
		eg.Go(func() error {
			opts := []kv.FSMOption{kv.WithRouteHistory(nil, c.groupID)}
			if c.withActivation {
				opts = append(opts, testMVCCActivationAuthorizer())
			}
			if activation.Index != 0 {
				opts = append(opts, kv.WithAuthenticatedMVCCStartup(func(_ context.Context, got store.MVCCActivation, index uint64) ([32]byte, error) {
					if got != activation || index < activation.Index {
						return [32]byte{}, fmt.Errorf("unexpected MVCC startup cut: activation=%+v index=%d", got, index)
					}
					return digest, nil
				}))
			}
			engine, err := Open(c.ctx, OpenConfig{
				NodeID: node.peer.NodeID, LocalID: node.peer.ID, LocalAddress: node.peer.Address,
				DataDir: node.dir, Peers: c.peers, Bootstrap: bootstrap, Transport: node.transport,
				StateMachine: kv.NewKvFSMWithHLC(c.stores[i], kv.NewHLC(), opts...), GroupID: c.groupID,
			})
			if err != nil {
				return err
			}
			node.engine = engine
			node.adminEngine.Store(engine)
			return nil
		})
	}
	require.NoError(c.t, eg.Wait())
}

func (c *v2MVCCCluster) activate(leader *transportTestNode) (store.MVCCActivation, raftengine.NativeConfiguration) {
	configuration, _, ok := leader.engine.NativeConfigurationSnapshot()
	require.True(c.t, ok)
	payload, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{
		Group: c.groupID, Lineage: [16]byte{1}, Configuration: configuration,
		Authorization: []byte("test-all-members-and-drained-jobs"),
	})
	require.NoError(c.t, err)
	result, err := leader.engine.Propose(c.ctx, payload)
	require.NoError(c.t, err)
	activation, ok := result.Response.(store.MVCCActivation)
	require.True(c.t, ok, "activation response: %v", result.Response)
	return activation, configuration
}

func (c *v2MVCCCluster) waitForAllApplied(index uint64) {
	c.t.Helper()
	for _, node := range c.nodes {
		require.Eventually(c.t, func() bool { return node.engine.AppliedIndex() >= index },
			5*time.Second, 20*time.Millisecond, "replica %d did not apply index %d", node.peer.NodeID, index)
	}
}

func (c *v2MVCCCluster) verifyReplicas(activation store.MVCCActivation, configuration raftengine.NativeConfiguration, digest [32]byte) {
	// Propose returns after local apply. Stopping a lagging follower here
	// would leave its startup cut before the activation entry.
	c.waitForAllApplied(activation.Index)
	c.close()
	for i := range c.stores {
		reader := requireCapability[raftengine.AppliedIndexReader](c.t, c.stores[i])
		index, present, err := reader.LastAppliedIndex()
		require.NoError(c.t, err)
		require.True(c.t, present)

		migrator := requireCapability[store.MVCCStartupMigrator](c.t, c.stores[i])
		require.NoError(c.t, migrator.CompleteMVCCStartupMigration(c.ctx, store.MVCCStartupCut{
			Activation: activation, Commit: index, ConfigurationIndex: configuration.Index, WALDigest: digest,
		}))
		require.NoError(c.t, c.stores[i].Close())
		c.stores[i] = nil
	}
	c.reopenStores()
	for _, node := range c.nodes {
		require.FileExists(c.t, filepath.Join(node.dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))
	}
}

func (c *v2MVCCCluster) reopenStores() {
	for i, node := range c.nodes {
		var err error
		c.stores[i], err = store.OpenRecoveredRaftPebbleStore(filepath.Join(node.dir, "fsm.db"))
		require.NoError(c.t, err)
	}
}

func (c *v2MVCCCluster) requireLeader(index int) *transportTestNode {
	leader := waitForLeaderNode(c.t, c.nodes)
	target := c.nodes[index]
	if leader != target {
		require.NoError(c.t, leader.engine.TransferLeadershipToServer(c.ctx, target.peer.ID, target.peer.Address))
		require.Eventually(c.t, func() bool { return target.engine.State() == raftengine.StateLeader }, 5*time.Second, 20*time.Millisecond)
	}
	return target
}

func (c *v2MVCCCluster) requireVersionPresence(timestamp uint64, wants []bool, phase string) {
	for i, want := range wants {
		present, err := c.stores[i].CommittedVersionAt(c.ctx, []byte("a"), timestamp)
		require.NoError(c.t, err)
		require.Equal(c.t, want, present, "version on replica %d %s", i+1, phase)
	}
}

func (c *v2MVCCCluster) prepareAndConfirmHold(leader *transportTestNode, sourceIndex uint64) (store.MVCCHistoryHold, []kv.MVCCHistoryAcknowledgment) {
	configuration, _, ok := leader.engine.NativeConfigurationSnapshot()
	require.True(c.t, ok)
	hold := store.MVCCHistoryHold{
		Source:             store.MigrationCaptureIdentity{JobID: 9, SourceGroupID: c.groupID, Generation: 1, Index: sourceIndex, Lineage: [32]byte{2}},
		ConfigurationIndex: configuration.Index, Start: []byte("a"), End: []byte("b"),
	}
	payload, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryPrepare})
	require.NoError(c.t, err)
	result, err := leader.engine.Propose(c.ctx, payload)
	require.NoError(c.t, err)
	require.IsType(c.t, store.MVCCHistoryWatermarks{}, result.Response)
	hold.PrepareIndex = result.CommitIndex
	acks := c.readHoldAcknowledgments(configuration, hold, result.CommitIndex)
	require.Equal(c.t, uint64(2), acks[1].Watermarks.Committed, "replica 2 must report its divergent GC floor")
	require.Zero(c.t, acks[0].Watermarks.Committed)
	require.Zero(c.t, acks[2].Watermarks.Committed)
	hold.Floor = 2
	payload, err = kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: hold.Floor, Acknowledgments: acks,
	})
	require.NoError(c.t, err)
	result, err = leader.engine.Propose(c.ctx, payload)
	require.NoError(c.t, err)
	require.IsType(c.t, store.MVCCHistoryWatermarks{}, result.Response)
	return hold, acks
}

func (c *v2MVCCCluster) readHoldAcknowledgments(configuration raftengine.NativeConfiguration, hold store.MVCCHistoryHold, commitIndex uint64) []kv.MVCCHistoryAcknowledgment {
	replicas := append(slices.Clone(configuration.Voters), configuration.Learners...)
	slices.Sort(replicas)
	acks := make([]kv.MVCCHistoryAcknowledgment, 0, len(replicas))
	for _, replica := range replicas {
		i := int(replica - 1)
		require.Eventually(c.t, func() bool { return c.nodes[i].engine.AppliedIndex() >= commitIndex }, 5*time.Second, 20*time.Millisecond)
		retainer := requireCapability[store.MVCCHistoryRetainer](c.t, c.stores[i])
		got, watermarks, present, err := retainer.ReadMVCCHistoryHold(c.ctx)
		require.NoError(c.t, err)
		require.True(c.t, present)
		require.Equal(c.t, hold, got)
		acks = append(acks, kv.MVCCHistoryAcknowledgment{Replica: replica, PrepareIndex: hold.PrepareIndex, Watermarks: watermarks})
	}
	return acks
}

func (c *v2MVCCCluster) planCleanup(hold store.MVCCHistoryHold) ([]byte, store.MVCCCleanupPlan) {
	planner := requireCapability[store.MVCCCleanupPlanner](c.t, c.stores[0])
	plan, err := planner.PlanMVCCCleanup(c.ctx, store.CleanupVersionsOptions{
		JobID: hold.Source.JobID, StartKey: hold.Start, EndKey: hold.End, MaxVersions: 2, MaxBytes: 1024,
		AcceptVersion: func(_, _ []byte) bool { return true },
	}, hold, nil)
	require.NoError(c.t, err)
	require.True(c.t, plan.Done)
	require.Len(c.t, plan.Versions, 1)
	require.Equal(c.t, []byte("a"), plan.Versions[0].Key)
	require.Equal(c.t, uint64(1), plan.Versions[0].CommitTS)
	require.Equal(c.t, uint64(2), plan.Versions[0].AnchorTS)
	payload, err := kv.PlanMigrationCleanup(c.ctx, c.stores[0], &pb.CleanupMigrationRequest{
		JobId: hold.Source.JobID, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: hold.Start, RangeEnd: hold.End, MaxVersions: 2, MaxBytes: 1024, KeyFamily: 1,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: hold.ConfigurationIndex,
	}, hold)
	require.NoError(c.t, err)
	cleanupGroup, matched, err := kv.MigrationHistoryPayloadScope(payload)
	require.NoError(c.t, err)
	require.True(c.t, matched, "production migration-history admission guard must recognize cleanup payload")
	require.Equal(c.t, c.groupID, cleanupGroup)
	return payload, plan
}

func (c *v2MVCCCluster) applyCleanup(leader *transportTestNode, payload []byte, plan store.MVCCCleanupPlan) {
	// The v2 replica already lacks the selected version, but must still apply
	// the leader's exact plan while the other replicas delete it.
	target := c.nodes[1]
	require.NoError(c.t, leader.engine.TransferLeadershipToServer(c.ctx, target.peer.ID, target.peer.Address))
	require.Eventually(c.t, func() bool { return target.engine.State() == raftengine.StateLeader }, 5*time.Second, 20*time.Millisecond)
	result, err := target.engine.Propose(c.ctx, payload)
	require.NoError(c.t, err)
	require.Equal(c.t, store.CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: plan.Versions[0].Bytes}, result.Response)
	c.waitForAllApplied(result.CommitIndex)
	c.requireVersionPresence(1, []bool{false, false, false}, "after cleanup")
	c.requireVersionPresence(2, []bool{true, true, true}, "after cleanup")
}

func (c *v2MVCCCluster) releaseHold(hold store.MVCCHistoryHold) {
	payload, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: store.MVCCHistoryRelease})
	require.NoError(c.t, err)
	result, err := c.nodes[1].engine.Propose(c.ctx, payload)
	require.NoError(c.t, err)
	require.IsType(c.t, store.MVCCHistoryWatermarks{}, result.Response)
	for i := range c.stores {
		retainer := requireCapability[store.MVCCHistoryRetainer](c.t, c.stores[i])
		require.Eventually(c.t, func() bool {
			if c.nodes[i].engine.AppliedIndex() < result.CommitIndex {
				return false
			}
			_, _, present, readErr := retainer.ReadMVCCHistoryHold(c.ctx)
			return readErr == nil && !present
		}, 5*time.Second, 20*time.Millisecond)
	}
}

func requireCapability[T any](t *testing.T, value any) T {
	t.Helper()
	capability, ok := value.(T)
	require.True(t, ok, "value %T does not implement required capability", value)
	return capability
}

func proposeMVCCValue(t *testing.T, engine *Engine, key, value string, timestamp uint64) {
	t.Helper()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: timestamp,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte(key), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	_, err = engine.Propose(t.Context(), payload)
	require.NoError(t, err)
}
