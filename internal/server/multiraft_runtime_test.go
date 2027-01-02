package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestBuildShardGroupOwnsDirectoryBeforeRecoveringFSM(t *testing.T) {
	dir := t.TempDir()
	group := noderuntime.GroupSpec{ID: 1, Address: "127.0.0.1:17001"}
	dataDir := noderuntime.GroupDataDir(dir, "n1", group.ID, false)
	storeDir := filepath.Join(dataDir, "fsm.db")
	st, err := store.NewPebbleStore(storeDir)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("from-backup"), 1, 0))
	require.NoError(t, st.Close())
	backup := storeDir + "-restore-backup-interrupted"
	require.NoError(t, os.Rename(storeDir, backup))

	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	open := func() ([]*clusterbootstrap.GroupRuntime, error) {
		runtimes, _, err := buildShardGroups("n1", dir, []noderuntime.GroupSpec{group}, false, true,
			noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
		return runtimes, err
	}
	owner, err := etcdraftengine.AcquireRaftDirectoryOwnership(dataDir)
	require.NoError(t, err)
	runtimes, err := open()
	require.ErrorContains(t, err, "lock Raft directory before recovering FSM")
	require.Empty(t, runtimes)
	require.NoDirExists(t, storeDir)
	require.DirExists(t, backup)
	require.NoError(t, owner.Close())

	runtimes, err = open()
	require.NoError(t, err)
	require.Len(t, runtimes, 1)
	require.NoDirExists(t, backup)
	value, err := runtimes[0].Store.GetAt(t.Context(), []byte("key"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("from-backup"), value)
	_, err = etcdraftengine.AcquireRaftDirectoryOwnership(dataDir)
	require.Error(t, err)
	runtimes[0].Close()
	owner, err = etcdraftengine.AcquireRaftDirectoryOwnership(dataDir)
	require.NoError(t, err)
	require.NoError(t, owner.Close())
}

func TestBuildShardGroupsWithDedicatedTSOPreservesSingleDataGroupDir(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	raftID := "n1"
	legacyDir := filepath.Join(baseDir, raftID)
	require.NoError(t, os.MkdirAll(legacyDir, noderuntime.RaftDirPerm))
	legacyMarker := filepath.Join(legacyDir, "legacy.marker")
	require.NoError(t, os.WriteFile(legacyMarker, []byte("keep"), 0o600))

	groups := []noderuntime.GroupSpec{
		{ID: noderuntime.DedicatedTSORaftGroupID, Address: "127.0.0.1:17000"},
		{ID: 1, Address: "127.0.0.1:17001"},
	}
	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte(""), nil, 1)
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)

	runtimes, shardGroups, err := buildShardGroups(
		raftID,
		baseDir,
		groups,
		true,
		true,
		noderuntime.BootstrapConfig{},
		factory,
		nil,
		kv.NewHLC(),
		nil,
		nil,
		nil,
		"",
		encryptionwiring.WriteWiring{},
		engine,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, rt := range runtimes {
			rt.Close()
		}
	})
	require.Contains(t, shardGroups, uint64(noderuntime.DedicatedTSORaftGroupID))
	require.Contains(t, shardGroups, uint64(1))
	require.Nil(t, shardGroups[noderuntime.DedicatedTSORaftGroupID].Store)
	require.IsType(t, &kv.TSOStateMachine{}, runtimes[0].StateMachine)
	require.Nil(t, runtimes[0].Store)
	require.DirExists(t, filepath.Join(legacyDir, "fsm.db"))
	require.DirExists(t, filepath.Join(legacyDir, "group-0"))
	require.NoDirExists(t, filepath.Join(legacyDir, "group-0", "fsm.db"))
	require.NoDirExists(t, filepath.Join(legacyDir, "group-1"), "group 1 should stay in legacy dir")
	got, err := os.ReadFile(legacyMarker)
	require.NoError(t, err)
	require.Equal(t, []byte("keep"), got)
}

func TestBuildShardGroupsWithDedicatedTSOPreservesLegacyGroupZeroStore(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	legacyStoreDir := filepath.Join(baseDir, "n1", "group-0", "fsm.db")
	require.NoError(t, os.MkdirAll(legacyStoreDir, noderuntime.RaftDirPerm))
	legacyMarker := filepath.Join(legacyStoreDir, "legacy.marker")
	require.NoError(t, os.WriteFile(legacyMarker, []byte("preserve"), 0o600))

	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	runtimes, shardGroups, err := buildShardGroups(
		"n1",
		baseDir,
		[]noderuntime.GroupSpec{{ID: noderuntime.DedicatedTSORaftGroupID, Address: "127.0.0.1:17002"}},
		true,
		true,
		noderuntime.BootstrapConfig{},
		factory,
		nil,
		kv.NewHLC(),
		kv.NewActiveTimestampTracker(),
		nil,
		nil,
		"",
		encryptionwiring.WriteWiring{},
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() { closeRaftGroupRuntimes(runtimes) })
	require.Nil(t, shardGroups[noderuntime.DedicatedTSORaftGroupID].Store)
	require.Nil(t, runtimes[0].Store)

	got, err := os.ReadFile(legacyMarker)
	require.NoError(t, err)
	require.Equal(t, []byte("preserve"), got)
}

func TestBuildShardGroupsClosesEarlierStoresWhenLaterGroupFails(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	badGroupDir := noderuntime.GroupDataDir(baseDir, "n1", 2, true)
	require.NoError(t, os.MkdirAll(badGroupDir, noderuntime.RaftDirPerm))
	require.NoError(t, os.WriteFile(
		filepath.Join(badGroupDir, noderuntime.RaftEngineMarkerFile),
		[]byte("unsupported\n"),
		noderuntime.RaftEngineMarkerPerm,
	))

	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	runtimes, shardGroups, err := buildShardGroups(
		"n1",
		baseDir,
		[]noderuntime.GroupSpec{
			{ID: 1, Address: "127.0.0.1:17011"},
			{ID: 2, Address: "127.0.0.1:17012"},
		},
		true,
		true,
		noderuntime.BootstrapConfig{},
		factory,
		nil,
		kv.NewHLC(),
		kv.NewActiveTimestampTracker(),
		nil,
		nil,
		"",
		encryptionwiring.WriteWiring{},
		nil,
	)
	require.ErrorIs(t, err, noderuntime.ErrUnsupportedRaftEngine)
	require.Nil(t, runtimes)
	require.Nil(t, shardGroups)

	// Reopening the first group's Pebble directory proves the error path ran
	// raftGroupRuntime.Close, which owns both engine and store cleanup.
	reopened, err := store.NewPebbleStore(filepath.Join(
		noderuntime.GroupDataDir(baseDir, "n1", 1, true),
		"fsm.db",
	))
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestDedicatedTSOGroupContinuesAfterLegacyEncryptionEntry(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	clock := kv.NewHLC()
	runtimes, _, err := buildShardGroups(
		"n1",
		baseDir,
		[]noderuntime.GroupSpec{{ID: noderuntime.DedicatedTSORaftGroupID, Address: "127.0.0.1:17020"}},
		true,
		true,
		noderuntime.BootstrapConfig{},
		factory,
		nil,
		clock,
		kv.NewActiveTimestampTracker(),
		nil,
		nil,
		"",
		encryptionwiring.WriteWiring{},
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() { closeRaftGroupRuntimes(runtimes) })

	legacyEntry := append([]byte{fsmwire.OpRegistration}, fsmwire.EncodeRegistration(
		fsmwire.RegistrationPayload{DEKID: 1, FullNodeID: 2, LocalEpoch: 3},
	)...)
	result, err := runtimes[0].Engine.ProposeAdmin(context.Background(), legacyEntry)
	require.NoError(t, err)
	legacyErr, ok := result.Response.(error)
	require.Truef(t, ok, "legacy response type = %T, want error", result.Response)
	require.ErrorIs(t, legacyErr, kv.ErrTSOLegacyEncryptionEntryRejected)

	const ceilingMs = int64(1_700_000_123_456)
	coordinator := kv.NewCoordinatorWithEngine(nil, runtimes[0].Engine)
	t.Cleanup(func() { require.NoError(t, coordinator.Close()) })
	require.NoError(t, coordinator.ProposeHLCLease(context.Background(), ceilingMs))
	require.Equal(t, ceilingMs, clock.PhysicalCeiling())
}

func TestBuildShardGroupsWithEtcdEngineRoutesAcrossGroups(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	groups := []noderuntime.GroupSpec{
		{ID: 1, Address: "127.0.0.1:15001"},
		{ID: 2, Address: "127.0.0.1:15002"},
	}

	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	clock := kv.NewHLC()
	runtimes, shardGroups, err := buildShardGroups("n1", baseDir, groups, true, true, noderuntime.BootstrapConfig{},
		factory, nil, clock, kv.NewActiveTimestampTracker(), nil, nil, "", encryptionwiring.WriteWiring{}, nil)
	require.NoError(t, err)
	for _, group := range groups {
		markerPath := filepath.Join(noderuntime.GroupDataDir(baseDir, "n1", group.ID, true), noderuntime.RaftEngineMarkerFile)
		marker, present, err := noderuntime.ReadRaftEngineMarkerFence(markerPath)
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, noderuntime.RaftEngineMarker{Engine: noderuntime.RaftEngineEtcd, Fenced: true}, marker)
	}

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	shardStore := kv.NewShardStore(engine, shardGroups)
	t.Cleanup(func() {
		require.NoError(t, shardStore.Close())
		for _, rt := range runtimes {
			rt.Close()
		}
	})

	coord := kv.NewShardedCoordinator(engine, shardGroups, 1, clock, shardStore)
	_, err = coord.Dispatch(context.Background(), &kv.OperationGroup[kv.OP]{
		Elems: []*kv.Elem[kv.OP]{
			{Op: kv.Put, Key: []byte("b"), Value: []byte("left")},
			{Op: kv.Put, Key: []byte("x"), Value: []byte("right")},
		},
	})
	require.NoError(t, err)

	readTS := shardStore.LastCommitTS()
	value, err := shardStore.GetAt(context.Background(), []byte("b"), readTS)
	require.NoError(t, err)
	require.Equal(t, []byte("left"), value)

	value, err = shardStore.GetAt(context.Background(), []byte("x"), readTS)
	require.NoError(t, err)
	require.Equal(t, []byte("right"), value)

	_, err = shardGroups[1].Store.GetAt(context.Background(), []byte("x"), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = shardGroups[2].Store.GetAt(context.Background(), []byte("b"), readTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestBuildShardGroupsWithEtcdEngineRestartsAcrossGroups(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	groups := []noderuntime.GroupSpec{
		{ID: 1, Address: "127.0.0.1:16001"},
		{ID: 2, Address: "127.0.0.1:16002"},
	}

	engine := distribution.NewEngine()
	engine.UpdateRoute([]byte("a"), []byte("m"), 1)
	engine.UpdateRoute([]byte("m"), nil, 2)

	sharedClock := kv.NewHLC()
	openShardStore := func(bootstrap bool) ([]*clusterbootstrap.GroupRuntime, map[uint64]*kv.ShardGroup, *kv.ShardStore) {
		factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
		require.NoError(t, err)
		runtimes, shardGroups, err := buildShardGroups("n1", baseDir, groups, true, bootstrap,
			noderuntime.BootstrapConfig{}, factory, nil, sharedClock, kv.NewActiveTimestampTracker(), nil, nil, "",
			encryptionwiring.WriteWiring{}, nil)
		require.NoError(t, err)
		shardStore := kv.NewShardStore(engine, shardGroups)
		return runtimes, shardGroups, shardStore
	}

	runtimes, shardGroups, shardStore := openShardStore(true)
	coord := kv.NewShardedCoordinator(engine, shardGroups, 1, sharedClock, shardStore)

	_, err := coord.Dispatch(context.Background(), &kv.OperationGroup[kv.OP]{
		Elems: []*kv.Elem[kv.OP]{
			{Op: kv.Put, Key: []byte("b"), Value: []byte("left")},
			{Op: kv.Put, Key: []byte("x"), Value: []byte("right")},
		},
	})
	require.NoError(t, err)
	require.NoError(t, shardStore.Close())
	for _, rt := range runtimes {
		rt.Close()
	}

	runtimes, shardGroups, shardStore = openShardStore(false)
	t.Cleanup(func() {
		require.NoError(t, shardStore.Close())
		for _, rt := range runtimes {
			rt.Close()
		}
	})
	coord = kv.NewShardedCoordinator(engine, shardGroups, 1, kv.NewHLC(), shardStore)

	readTS := shardStore.LastCommitTS()

	value, err := shardStore.GetAt(context.Background(), []byte("b"), readTS)
	require.NoError(t, err)
	require.Equal(t, []byte("left"), value)

	value, err = shardStore.GetAt(context.Background(), []byte("x"), readTS)
	require.NoError(t, err)
	require.Equal(t, []byte("right"), value)

	_, err = coord.Dispatch(context.Background(), &kv.OperationGroup[kv.OP]{
		Elems: []*kv.Elem[kv.OP]{
			{Op: kv.Put, Key: []byte("c"), Value: []byte("again-left")},
			{Op: kv.Put, Key: []byte("z"), Value: []byte("again-right")},
		},
	})
	require.NoError(t, err)
}

func TestServerRaftPhaseMetrics(t *testing.T) {
	const addr = "127.0.0.1:17001"
	registry := monitoring.NewRegistry("n1", addr)
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, registry)
	require.NoError(t, err)
	groups := []noderuntime.GroupSpec{{ID: 1, Address: addr}}
	runtimes, _, err := buildShardGroups("n1", t.TempDir(), groups, false, true, noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { closeRaftGroupRuntimes(runtimes) })
	gather := func() map[string]uint64 {
		families, err := registry.Gatherer().Gather()
		require.NoError(t, err)
		counts := map[string]uint64{}
		for _, family := range families {
			if family.GetName() != "elastickv_raft_phase_duration_seconds" {
				continue
			}
			for _, metric := range family.GetMetric() {
				labels := map[string]string{}
				for _, l := range metric.GetLabel() {
					labels[l.GetName()] = l.GetValue()
				}
				require.Equal(t, "n1", labels["node_id"])
				require.Equal(t, addr, labels["node_address"])
				counts[labels["phase"]] = metric.GetHistogram().GetSampleCount()
			}
		}
		return counts
	}
	engine := runtimes[0].Engine
	raftenginetest.WaitForLeader(t, 15*time.Second, engine)
	before := gather()
	require.Len(t, before, 4)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	require.NoError(t, engine.VerifyLeader(ctx))
	verified := gather()
	require.Greater(t, verified["read_index"], before["read_index"])
	require.Equal(t, before["applied_wait"], verified["applied_wait"])

	_, err = engine.LinearizableRead(ctx)
	require.NoError(t, err)
	after := gather()
	for _, phase := range []string{"read_index", "applied_wait"} {
		require.Greater(t, after[phase], verified[phase])
	}
}
