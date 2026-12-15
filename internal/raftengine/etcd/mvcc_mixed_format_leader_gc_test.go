package etcd

import (
	"context"
	"fmt"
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
	targetIndex := 0
	if leader == nodes[0] {
		targetIndex = 1
	}
	target, targetStore := nodes[targetIndex], stores[targetIndex]
	require.NoError(t, targetStore.Compact(ctx, 2))

	_, err = targetStore.GetAt(ctx, []byte("a"), 1)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)
	for i, node := range nodes {
		if node == target {
			continue
		}
		value, readErr := stores[i].GetAt(ctx, []byte("a"), 1)
		require.NoError(t, readErr)
		require.Equal(t, []byte("old"), value)
	}

	require.NoError(t, leader.engine.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	require.Eventually(t, func() bool {
		return target.engine.State() == raftengine.StateLeader
	}, 5*time.Second, 20*time.Millisecond)
	proposeMVCCValue(t, target.engine, "a", "after-switch", 3)

	for i := range stores {
		require.Eventually(t, func() bool {
			value, readErr := stores[i].GetAt(ctx, []byte("a"), 3)
			return readErr == nil && string(value) == "after-switch"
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
