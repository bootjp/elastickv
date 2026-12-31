package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMVCCProvisionedGroupMigratesOnServerStartup(t *testing.T) {
	for _, async := range []string{"0", "1"} {
		t.Run("async="+async, func(t *testing.T) {
			t.Setenv("ELASTICKV_MVCC_ASYNC_STORAGE", async)
			checkMVCCProvisionedGroupStartup(t)
		})
	}
}

type provisionedMVCCGroupFixture struct {
	id, root, dir, provisionDir string
	group                       noderuntime.GroupSpec
}

func checkMVCCProvisionedGroupStartup(t *testing.T) {
	t.Helper()
	f := seedProvisionedMVCCGroup(t, true)
	id, root, dir, group := f.id, f.root, f.dir, f.group
	fsmDir := filepath.Join(dir, "fsm.db")
	for _, async := range []string{"0", "1"} {
		t.Setenv("ELASTICKV_MVCC_ASYNC_STORAGE", async)
		factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
		require.NoError(t, err)
		runtimes, _, err := buildShardGroups(id, root, []noderuntime.GroupSpec{group}, false, false,
			noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		require.FileExists(t, filepath.Join(fsmDir, "ELASTICKV-MVCC-FORMAT"))
		value, err := runtimes[0].Store.GetAt(t.Context(), []byte("persisted-key"), 55)
		require.NoError(t, err)
		require.Equal(t, "persisted-value", string(value))
		runtimes[0].Close()
	}

	commit := filepath.Join(dir, "mvcc-wal.commit")
	recovered := commit + ".preserved"
	require.NoError(t, os.Rename(commit, recovered))
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	_, _, err = buildShardGroups(id, root, []noderuntime.GroupSpec{group}, false, false,
		noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
	require.ErrorContains(t, err, "read authenticated WAL commit")
	require.NoFileExists(t, commit)
	require.FileExists(t, recovered)
}

func seedProvisionedMVCCGroup(t *testing.T, checkHistory bool) provisionedMVCCGroupFixture {
	t.Helper()
	// Even at the shortest checkpoint interval, initial provisioning needs
	// the original activation entry in the WAL.
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	root := t.TempDir()
	provisionDir := t.TempDir()
	activationDir := t.TempDir()
	group := noderuntime.GroupSpec{ID: 7, Address: "127.0.0.1:12345"}
	var listener net.Listener
	if checkHistory {
		var err error
		listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		group.Address = listener.Addr().String()
	}
	const id = "n1"
	dir := noderuntime.GroupDataDir(root, id, group.ID, false)
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	member := raftengine.DeriveNodeID(id)
	trust := mvccActivationTrust{Group: group.ID, Lineage: [16]byte{7}, Members: map[uint64][]byte{member: pub}}
	writeArtifact := func(name string, value any) {
		t.Helper()
		body, err := json.Marshal(value)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(activationDir, name), body, 0o600))
	}
	writeArtifact("group-7.trust.json", trust)
	t.Setenv(mvccActivationDirEnv, activationDir)
	factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
	require.NoError(t, err)
	runtimes, _, err := buildShardGroups(id, root, []noderuntime.GroupSpec{group}, false, true,
		noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
	require.NoError(t, err)
	require.Len(t, runtimes, 1)
	runtime := runtimes[0]
	t.Cleanup(runtime.Close)
	configuration, ok := runtime.Engine.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	require.True(t, ok)
	native, _, authoritative := configuration.NativeConfigurationSnapshot()
	require.True(t, authoritative)
	if checkHistory {
		checkNativeCleanupDuringHistoryHold(t, runtime, native.Index)
	}
	cmd := kv.MVCCActivationCommand{Group: group.ID, Lineage: trust.Lineage, Configuration: native}
	writeArtifact("group-7.request.json", cmd)
	issued, err := submitMVCCActivation(t.Context(), runtime, runtime.Engine, activationDir, &trust)
	require.ErrorIs(t, err, kv.ErrMVCCActivationUnauthorized)
	require.False(t, issued)
	statement, err := mvccActivationStatement(cmd, member)
	require.NoError(t, err)
	cmd.Authorization, err = json.Marshal([]mvccActivationApproval{{Member: member, Signature: ed25519.Sign(key, statement)}})
	require.NoError(t, err)
	writeArtifact("group-7.request.json", cmd)
	require.NoError(t, watchMVCCActivation(t.Context(), runtime, runtime.Engine, activationDir))
	activationStore, ok := runtime.Store.(store.MVCCActivationStore)
	require.True(t, ok)
	activation, exists, err := activationStore.ReadMVCCActivation(t.Context())
	require.NoError(t, err)
	require.True(t, exists)
	require.NotZero(t, activation.Index)
	if checkHistory {
		checkMVCCHistoryRoundTrip(t, runtime, listener)
	}
	require.Less(t, runtime.Engine.Status().LastSnapshotIndex, activation.Index)
	require.NoError(t, runtime.Store.PutAt(t.Context(), []byte("persisted-key"), []byte("persisted-value"), 55, 0))
	runtime.Close()

	args := []string{"provision-mvcc-recovery", "--raft-data-dir", dir, "--provision-dir", provisionDir, "--raft-id", id}
	var output bytes.Buffer
	handled, err := DispatchMVCCMigration(args, &output, io.Discard)
	require.True(t, handled)
	require.NoError(t, err)
	require.Empty(t, output.Bytes())
	t.Setenv(mvccRecoveryProvisionDirEnv, provisionDir)
	return provisionedMVCCGroupFixture{id, root, dir, provisionDir, group}
}

func checkNativeCleanupDuringHistoryHold(t *testing.T, runtime *clusterbootstrap.GroupRuntime, configuration uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const jobID = 8
	start := distribution.MigrationStagedDataKeyPrefix(jobID)
	end := store.PrefixScanEnd(start)
	key := distribution.MigrationStagedDataKey(jobID, []byte("held"))
	require.NoError(t, runtime.Store.PutAt(ctx, key, []byte("value"), 10, 0))
	hold := store.MVCCHistoryHold{
		Source: store.MigrationCaptureIdentity{JobID: jobID, SourceGroupID: runtime.Spec.ID, Generation: 1,
			Index: configuration, Lineage: [32]byte{1}},
		ConfigurationIndex: configuration, Start: start, End: end,
	}
	proposeHold := func(phase store.MVCCHistoryHoldPhase) {
		t.Helper()
		cmd, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{Hold: hold, Phase: phase})
		require.NoError(t, err)
		result, err := runtime.Engine.Propose(ctx, cmd)
		require.NoError(t, err)
		require.IsType(t, store.MVCCHistoryWatermarks{}, result.Response)
		hold.PrepareIndex = result.CommitIndex
	}
	proposeHold(store.MVCCHistoryPrepare)
	cleanup, err := kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: jobID,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, RangeStart: start, RangeEnd: end,
		MaxCommitTs: 10, KeyFamily: 1, RequireConfigurationIndex: true, ExpectedConfigurationIndex: configuration})
	require.NoError(t, err)
	result, err := runtime.Engine.Propose(ctx, cleanup)
	require.NoError(t, err, "a replicated hold conflict must advance Raft apply")
	verdict, ok := result.Response.(error)
	require.True(t, ok)
	require.ErrorIs(t, verdict, store.ErrMVCCHistoryHeld)
	value, err := runtime.Store.GetAt(ctx, key, 10)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)
	proposeHold(store.MVCCHistoryRelease)
	result, err = runtime.Engine.Propose(ctx, cleanup)
	require.NoError(t, err)
	require.IsType(t, store.CleanupVersionsResult{}, result.Response)
	_, err = runtime.Store.GetAt(ctx, key, 10)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func checkMVCCHistoryRoundTrip(t *testing.T, runtime *clusterbootstrap.GroupRuntime, listener net.Listener) {
	t.Helper()
	cert, key := writeSelfSignedCert(t)
	require.NoError(t, internalutil.ConfigureGRPCTLS(cert, cert, key))
	defer func() { require.NoError(t, internalutil.ConfigureGRPCTLS("", "", "")) }()
	path := filepath.Join(t.TempDir(), "migration-token")
	const token = "mvcc-history-test-token"
	require.NoError(t, os.WriteFile(path, []byte(token), 0o600))
	_, auth, err := configureAdminService(nodeauth.Flags{SplitMigrationTokenFile: path, SplitMigrationPeerAuthEnforced: true},
		false, adapter.NodeIdentity{}, nil, nil)
	require.NoError(t, err)
	auth.MigrationReady = func(context.Context) error { return nil }
	server := grpc.NewServer(raftGRPCServerOptions(auth)...)
	pb.RegisterInternalServer(server, adapter.NewInternalWithEngine(nil, runtime.Engine, kv.NewHLC(), nil,
		adapter.WithInternalStore(runtime.Store), adapter.WithInternalMigrationExportRouting(runtime.Spec.ID, nil),
		adapter.WithInternalMigrationProposer(runtime.Engine), adapter.WithMVCCHistoryPeers(token)))
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	defer func() { server.Stop(); require.NoError(t, <-served) }()
	conn, err := kv.NewGRPCClient(listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	client := pb.NewInternalClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := adapter.MVCCHistoryHoldRequest{Hold: store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{
		SourceGroupID: runtime.Spec.ID, JobID: 9, Generation: 1, Lineage: [32]byte{9},
	}}, OldestRequiredTS: 55}
	payload, err := json.Marshal(input)
	require.NoError(t, err)
	request := &pb.CleanupMigrationRequest{JobId: 9, MvccHistoryHold: payload}
	_, err = client.CleanupMigration(ctx, request)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	authorized := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
	response, err := client.CleanupMigration(authorized, request)
	require.NoError(t, err)
	var hold store.MVCCHistoryHold
	require.NoError(t, json.Unmarshal(response.GetMvccHistoryHold(), &hold))
	require.NotZero(t, hold.PrepareIndex)
	require.Equal(t, uint64(1), hold.Floor)
	response, err = client.CleanupMigration(authorized, request)
	require.NoError(t, err)
	require.JSONEq(t, string(response.GetMvccHistoryHold()), mustMarshalHistoryForTest(t, hold))
	input.Release = true
	request.MvccHistoryHold = []byte(mustMarshalHistoryForTest(t, input))
	_, err = client.CleanupMigration(authorized, request)
	require.NoError(t, err)
}

func mustMarshalHistoryForTest(t *testing.T, value any) string {
	t.Helper()
	b, err := json.Marshal(value)
	require.NoError(t, err)
	return string(b)
}

func TestNativeV2RestartWithoutOfflinePreparation(t *testing.T) {
	root := t.TempDir()
	group := noderuntime.GroupSpec{ID: 1, Address: "127.0.0.1:17001"}
	dir := noderuntime.GroupDataDir(root, "n1", group.ID, false)
	open := func(bootstrap bool) *clusterbootstrap.GroupRuntime {
		t.Helper()
		factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, nil)
		require.NoError(t, err)
		runtimes, _, err := buildShardGroups("n1", root, []noderuntime.GroupSpec{group}, false, bootstrap,
			noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, "", encryptionwiring.WriteWiring{}, nil)
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		t.Cleanup(runtimes[0].Close)
		return runtimes[0]
	}
	node := open(true)
	value := []byte("stored by Raft")
	key := []byte("versions\x00\xff")
	command := &pb.RaftCommand{Requests: []*pb.Request{{Ts: 101, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: key, Value: value}}}}}
	payload, err := proto.Marshal(command)
	require.NoError(t, err)
	_, err = node.Engine.Propose(t.Context(), payload)
	require.NoError(t, err)
	handled, err := DispatchMVCCMigration([]string{"prepare-mvcc-v2", "--raft-data-dir", dir}, io.Discard, io.Discard)
	require.NoError(t, err)
	require.False(t, handled)
	node.Close()
	node = open(false)
	got, err := node.Store.GetAt(t.Context(), key, 101)
	require.NoError(t, err)
	require.Equal(t, value, got)
}
