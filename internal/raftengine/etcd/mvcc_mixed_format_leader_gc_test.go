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

func TestMixedMVCCFormatsWithDivergentGCProgressAcrossLeaderSwitch(t *testing.T) {
	const groupID = uint64(1)
	ctx := t.Context()
	nodes, peers := newTransportTestNodes(t, 3)
	startTransportTestServers(nodes, peers)

	stores := make([]store.MVCCStore, len(nodes))
	for i, node := range nodes {
		var err error
		stores[i], err = store.NewPebbleStore(filepath.Join(node.dir, "fsm.db"))
		require.NoError(t, err)
	}
	closeCluster := func() {
		for _, node := range nodes {
			if node.engine != nil {
				require.NoError(t, node.engine.Close())
				node.engine = nil
				node.adminEngine.Store(nil)
			}
		}
	}
	t.Cleanup(func() {
		closeCluster()
		for i := range stores {
			if stores[i] != nil {
				require.NoError(t, stores[i].Close())
			}
		}
		for _, node := range nodes {
			node.server.Stop()
			_ = node.lis.Close()
			require.NoError(t, node.transport.Close())
		}
	})

	openCluster := func(bootstrap bool, activation store.MVCCActivation, digest [32]byte) {
		var eg errgroup.Group
		for i, node := range nodes {
			i, node := i, node
			eg.Go(func() error {
				opts := []kv.FSMOption{kv.WithRouteHistory(nil, groupID), testMVCCActivationAuthorizer()}
				if i != 0 && activation.Index != 0 {
					opts = append(opts, kv.WithAuthenticatedMVCCStartup(func(_ context.Context, got store.MVCCActivation, index uint64) ([32]byte, error) {
						if got != activation || index < activation.Index {
							return [32]byte{}, fmt.Errorf("unexpected MVCC startup cut: activation=%+v index=%d", got, index)
						}
						return digest, nil
					}))
				}
				engine, err := Open(ctx, OpenConfig{
					NodeID: node.peer.NodeID, LocalID: node.peer.ID, LocalAddress: node.peer.Address,
					DataDir: node.dir, Peers: peers, Bootstrap: bootstrap, Transport: node.transport,
					StateMachine: kv.NewKvFSMWithHLC(stores[i], kv.NewHLC(), opts...), GroupID: groupID,
				})
				if err != nil {
					return err
				}
				node.engine = engine
				node.adminEngine.Store(engine)
				return nil
			})
		}
		require.NoError(t, eg.Wait())
	}

	openCluster(true, store.MVCCActivation{}, [32]byte{})
	leader := waitForLeaderNode(t, nodes)
	proposeMVCCValue(t, leader.engine, "a", "old", 1)
	proposeMVCCValue(t, leader.engine, "a", "anchor", 2)

	configuration, _, ok := leader.engine.NativeConfigurationSnapshot()
	require.True(t, ok)
	activationPayload, err := kv.MarshalMVCCActivationCommand(kv.MVCCActivationCommand{
		Group: groupID, Lineage: [16]byte{1}, Configuration: configuration,
		Authorization: []byte("test-all-members-and-drained-jobs"),
	})
	require.NoError(t, err)
	activationResult, err := leader.engine.Propose(ctx, activationPayload)
	require.NoError(t, err)
	activation, ok := activationResult.Response.(store.MVCCActivation)
	require.True(t, ok, "activation response: %v", activationResult.Response)

	closeCluster()
	const startupDigestByte = byte(7)
	startupDigest := [32]byte{startupDigestByte}
	for i := range stores {
		reader := stores[i].(raftengine.AppliedIndexReader)
		index, present, err := reader.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		if i != 0 {
			migrator := stores[i].(store.MVCCStartupMigrator)
			require.NoError(t, migrator.CompleteMVCCStartupMigration(ctx, store.MVCCStartupCut{
				Activation: activation, Commit: index, ConfigurationIndex: configuration.Index, WALDigest: startupDigest,
			}))
		}
		require.NoError(t, stores[i].Close())
		stores[i] = nil
	}
	for i, node := range nodes {
		stores[i], err = store.OpenRecoveredRaftPebbleStore(filepath.Join(node.dir, "fsm.db"))
		require.NoError(t, err)
	}
	require.NoFileExists(t, filepath.Join(nodes[0].dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))
	require.FileExists(t, filepath.Join(nodes[1].dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))
	require.FileExists(t, filepath.Join(nodes[2].dir, "fsm.db", "ELASTICKV-MVCC-FORMAT"))

	openCluster(false, activation, startupDigest)
	leader = waitForLeaderNode(t, nodes)
	if leader != nodes[0] {
		require.NoError(t, leader.engine.TransferLeadershipToServer(ctx, nodes[0].peer.ID, nodes[0].peer.Address))
		require.Eventually(t, func() bool {
			return nodes[0].engine.State() == raftengine.StateLeader
		}, 5*time.Second, 20*time.Millisecond)
	}
	leader = nodes[0]

	// Let one v2 replica physically collect the old version before the group
	// establishes a replicated hold. The v1 leader and the other v2 replica
	// still retain it, so applying one exact cleanup plan must tolerate both
	// local physical states.
	require.NoError(t, stores[1].Compact(ctx, 2))

	for i, want := range []bool{true, false, true} {
		present, readErr := stores[i].CommittedVersionAt(ctx, []byte("a"), 1)
		require.NoError(t, readErr)
		require.Equal(t, want, present, "old version on replica %d before hold", i+1)
	}

	configuration, _, ok = leader.engine.NativeConfigurationSnapshot()
	require.True(t, ok)
	hold := store.MVCCHistoryHold{
		Source: store.MigrationCaptureIdentity{
			JobID: 9, SourceGroupID: groupID, Generation: 1, Index: activation.Index, Lineage: [32]byte{2},
		},
		ConfigurationIndex: configuration.Index, Start: []byte("a"), End: []byte("b"),
	}
	preparePayload, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryPrepare,
	})
	require.NoError(t, err)
	prepareResult, err := leader.engine.Propose(ctx, preparePayload)
	require.NoError(t, err)
	require.IsType(t, store.MVCCHistoryWatermarks{}, prepareResult.Response)
	hold.PrepareIndex = prepareResult.CommitIndex

	replicas := append(slices.Clone(configuration.Voters), configuration.Learners...)
	slices.Sort(replicas)
	acks := make([]kv.MVCCHistoryAcknowledgment, 0, len(replicas))
	for _, replica := range replicas {
		i := int(replica - 1)
		require.Eventually(t, func() bool {
			return nodes[i].engine.AppliedIndex() >= prepareResult.CommitIndex
		}, 5*time.Second, 20*time.Millisecond)
		retainer := stores[i].(store.MVCCHistoryRetainer)
		got, watermarks, present, readErr := retainer.ReadMVCCHistoryHold(ctx)
		require.NoError(t, readErr)
		require.True(t, present)
		require.Equal(t, hold, got)
		acks = append(acks, kv.MVCCHistoryAcknowledgment{
			Replica: replica, PrepareIndex: hold.PrepareIndex, Watermarks: watermarks,
		})
	}
	require.Equal(t, uint64(2), acks[1].Watermarks.Committed, "replica 2 must report its divergent GC floor")
	require.Zero(t, acks[0].Watermarks.Committed)
	require.Zero(t, acks[2].Watermarks.Committed)

	hold.Floor = 2
	confirmPayload, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryConfirm, OldestRequiredTS: hold.Floor, Acknowledgments: acks,
	})
	require.NoError(t, err)
	confirmResult, err := leader.engine.Propose(ctx, confirmPayload)
	require.NoError(t, err)
	require.IsType(t, store.MVCCHistoryWatermarks{}, confirmResult.Response)

	planner := stores[0].(store.MVCCCleanupPlanner)
	plan, err := planner.PlanMVCCCleanup(ctx, store.CleanupVersionsOptions{
		JobID: hold.Source.JobID, StartKey: hold.Start, EndKey: hold.End, MaxVersions: 2, MaxBytes: 1024,
		AcceptVersion: func(_, _ []byte) bool { return true },
	}, hold, nil)
	require.NoError(t, err)
	require.True(t, plan.Done)
	require.Len(t, plan.Versions, 1)
	require.Equal(t, []byte("a"), plan.Versions[0].Key)
	require.Equal(t, uint64(1), plan.Versions[0].CommitTS)
	require.Equal(t, uint64(2), plan.Versions[0].AnchorTS)
	cleanupPayload, err := kv.PlanMigrationCleanup(ctx, stores[0], &pb.CleanupMigrationRequest{
		JobId: hold.Source.JobID, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: hold.Start, RangeEnd: hold.End, MaxVersions: 2, MaxBytes: 1024, KeyFamily: 1,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: hold.ConfigurationIndex,
	}, hold)
	require.NoError(t, err)
	cleanupGroup, matched, err := kv.MigrationHistoryPayloadScope(cleanupPayload)
	require.NoError(t, err)
	require.True(t, matched, "production migration-history admission guard must recognize cleanup payload")
	require.Equal(t, groupID, cleanupGroup)

	// Switch to the v2 replica which already lacks the selected version. It
	// must still replicate and apply the v1 leader's exact cleanup plan, while
	// the other replicas physically delete that version.
	require.NoError(t, leader.engine.TransferLeadershipToServer(ctx, nodes[1].peer.ID, nodes[1].peer.Address))
	require.Eventually(t, func() bool {
		return nodes[1].engine.State() == raftengine.StateLeader
	}, 5*time.Second, 20*time.Millisecond)
	cleanupResult, err := nodes[1].engine.Propose(ctx, cleanupPayload)
	require.NoError(t, err)
	require.Equal(t, store.CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: plan.Versions[0].Bytes}, cleanupResult.Response)

	for i := range stores {
		require.Eventually(t, func() bool {
			return nodes[i].engine.AppliedIndex() >= cleanupResult.CommitIndex
		}, 5*time.Second, 20*time.Millisecond)
		present, readErr := stores[i].CommittedVersionAt(ctx, []byte("a"), 1)
		require.NoError(t, readErr)
		require.False(t, present, "old version on replica %d after cleanup", i+1)
		present, readErr = stores[i].CommittedVersionAt(ctx, []byte("a"), 2)
		require.NoError(t, readErr)
		require.True(t, present, "anchor version on replica %d after cleanup", i+1)
	}

	releasePayload, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{
		Hold: hold, Phase: store.MVCCHistoryRelease,
	})
	require.NoError(t, err)
	releaseResult, err := nodes[1].engine.Propose(ctx, releasePayload)
	require.NoError(t, err)
	require.IsType(t, store.MVCCHistoryWatermarks{}, releaseResult.Response)
	for i := range stores {
		require.Eventually(t, func() bool {
			if nodes[i].engine.AppliedIndex() < releaseResult.CommitIndex {
				return false
			}
			_, _, present, readErr := stores[i].(store.MVCCHistoryRetainer).ReadMVCCHistoryHold(ctx)
			return readErr == nil && !present
		}, 5*time.Second, 20*time.Millisecond)
	}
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
