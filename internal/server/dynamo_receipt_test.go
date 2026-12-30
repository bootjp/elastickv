package server

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/raftmembership"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDynamoReceiptDirectoryStartup(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	owner, err := etcdraftengine.AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	recovery := dataGroupMVCCStartup{owner: owner}
	require.Error(t, recovery.prepareGroupFormats(dir, "1", ""))
	require.NoError(t, noderuntime.PrepareFreshRaftEngineMarkerFence(dir))
	path := filepath.Join(dir, raftbootstrap.MarkerFile)
	read := func() string { raw, err := os.ReadFile(path); require.NoError(t, err); return string(raw) }
	require.NoError(t, recovery.prepareGroupFormats(dir, "", ""))
	require.Equal(t, raftbootstrap.MarkerLegacyFenced, read())
	require.Error(t, recovery.prepareGroupFormats(dir, "typo", ""))
	require.Error(t, (dataGroupMVCCStartup{}).prepareGroupFormats(dir, "1", ""))
	require.Equal(t, raftbootstrap.MarkerLegacyFenced, read())
	require.NoError(t, recovery.prepareGroupFormats(dir, "1", ""))
	require.Equal(t, "etcd+m1b+ddi1\n", read())
	require.NoError(t, recovery.prepareGroupFormats(dir, "0", ""))
	require.Equal(t, "etcd+m1b+ddi1\n", read())
}

func TestDynamoReceiptCapabilityBoundToGroupAndMember(t *testing.T) {
	t.Parallel()
	dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
	required := receiptTestEngine{required: true}
	ctx := t.Context()
	id := raftengine.DeriveNodeID("n1")
	auth := withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, required, 7, "n1")
	address := startDistributionTestServer(t, dist, raftGRPCServerOptions(auth)...)
	require.NoError(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 7, id))
	require.Error(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 8, id))
	require.Error(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 7, id+1))
	for _, legacy := range []nodeauth.AdminGRPCInterceptors{
		withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, receiptTestEngine{}, 7, "n1"),
		withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, required, 0, "n1"),
		withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, required, 7, ""),
	} {
		require.Empty(t, legacy.Unary)
	}
}

type receiptTestEngine struct {
	raftengine.Engine
	required bool
}

func (e receiptTestEngine) RequiresDynamoItemReceipts() bool { return e.required }

func TestDynamoReceiptPreJoinCapabilities(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fail := func(context.Context, any) (any, error) {
		t.Fatal("entered public handler before joining")
		return nil, nil
	}
	request := &pb.GetSplitMigrationCapabilityRequest{}
	gate := &clusterbootstrap.StartupPublicKVGate{Joining: true}
	for _, required := range []bool{false, true} {
		dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
		info := &grpc.UnaryServerInfo{Server: dist, FullMethod: pb.Distribution_GetSplitMigrationCapability_FullMethodName}
		auth := withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, receiptTestEngine{required: required}, 7, "n1")
		probe := func(g *clusterbootstrap.StartupPublicKVGate) (any, error) {
			handler := func(ctx context.Context, req any) (any, error) { return g.UnaryInterceptor(ctx, req, info, fail) }
			if len(auth.Unary) == 0 {
				return handler(ctx, request)
			}
			return auth.Unary[0](ctx, request, info, handler)
		}
		_, err := probe(&clusterbootstrap.StartupPublicKVGate{})
		require.Equal(t, codes.Unavailable, status.Code(err))
		result, err := probe(gate)
		require.NoError(t, err)
		resp, ok := result.(*pb.GetSplitMigrationCapabilityResponse)
		require.True(t, ok)
		require.False(t, resp.MigrationCapable)
		want := []string{adapter.TxnAttemptCapabilityV1}
		if required {
			want = append(want, adapter.DynamoReceiptCapability(7, raftengine.DeriveNodeID("n1")))
		}
		require.Equal(t, want, resp.Capabilities)
		for _, method := range []string{pb.Internal_Forward_FullMethodName, pb.Distribution_StartSplitMigration_FullMethodName, pb.RaftAdmin_AddLearner_FullMethodName} {
			info.FullMethod = method
			_, err := gate.UnaryInterceptor(ctx, nil, info, fail)
			require.Equal(t, codes.Unavailable, status.Code(err))
		}
	}
}

func TestDynamoReceiptKeepsCatalogServer(t *testing.T) {
	t.Parallel()
	dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
	id := raftengine.DeriveNodeID("n1")
	for _, required := range []bool{false, true} {
		seen := make(chan any, 1)
		gate := &clusterbootstrap.StartupPublicKVGate{Joining: true}
		check := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			select {
			case seen <- info.Server:
			default:
			}
			return gate.UnaryInterceptor(ctx, req, info, next)
		}
		original := nodeauth.AdminGRPCInterceptors{Unary: []grpc.UnaryServerInterceptor{check}}
		auth := withReceiptCapabilities(original, receiptTestEngine{required: required}, 7, "n1")
		require.Len(t, original.Unary, 1)
		address := startDistributionTestServer(t, dist, raftGRPCServerOptions(auth)...)
		err := adapter.ProbeDynamoReceiptPeer(t.Context(), address, 7, id)
		if required {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
		select {
		case server := <-seen:
			require.Same(t, dist, server, "protected split gates require the original concrete server")
		default:
			t.Fatal("startup gate did not run")
		}
	}
}

type ownerModeTestEngine struct{ receiptTestEngine }

func (ownerModeTestEngine) RequiresTxnOwners() bool { return true }

func TestTxnOwnerRejectsReceiptOnlyMembership(t *testing.T) {
	t.Parallel()
	dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
	id := raftengine.DeriveNodeID("n1")
	for _, alsoDynamo := range []bool{false, true} {
		engine := ownerModeTestEngine{receiptTestEngine{required: alsoDynamo}}
		auth := withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, engine, 7, "n1")
		address := startDistributionTestServer(t, dist, raftGRPCServerOptions(auth)...)
		require.Error(t, adapter.ProbeDynamoReceiptPeer(t.Context(), address, 7, id))
		features := raftengine.RequiredFeatures{TxnOwners: true, DynamoReceipts: alsoDynamo}
		require.NoError(t, adapter.ProbeGroupFormatPeer(t.Context(), address, features, 7, id))
		require.ErrorIs(t, adapter.ProbeGroupFormatPeer(t.Context(), address, features, 8, id), kv.ErrTxnOwnerInactive)
		require.Error(t, adapter.ProbeGroupFormatPeer(t.Context(), address, features, 7, id+1))
		features.DynamoReceipts = !alsoDynamo
		require.Error(t, adapter.ProbeGroupFormatPeer(t.Context(), address, features, 7, id))
	}
}

func TestTxnOwnerMarkerMonotone(t *testing.T) {
	t.Parallel()
	for _, firstOwner := range []bool{false, true} {
		dir := t.TempDir()
		owner, err := etcdraftengine.AcquireRaftDirectoryOwnership(dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, owner.Close()) })
		recovery := dataGroupMVCCStartup{owner: owner}
		require.NoError(t, noderuntime.PrepareFreshRaftEngineMarkerFence(dir))
		require.Error(t, recovery.prepareGroupFormats(dir, "1", "typo"))
		path := filepath.Join(dir, raftbootstrap.MarkerFile)
		read := func() string { data, err := os.ReadFile(path); require.NoError(t, err); return string(data) }
		require.Equal(t, raftbootstrap.MarkerLegacyFenced, read())
		if firstOwner {
			require.NoError(t, recovery.prepareGroupFormats(dir, "", "1"))
			require.Equal(t, "etcd+m1b+own1\n", read())
			require.NoError(t, recovery.prepareGroupFormats(dir, "1", "0"))
		} else {
			require.NoError(t, recovery.prepareGroupFormats(dir, "1", "0"))
			require.NoError(t, recovery.prepareGroupFormats(dir, "0", "1"))
		}
		require.NoError(t, recovery.prepareGroupFormats(dir, "", ""))
		require.Equal(t, "etcd+m1b+ddi1+own1\n", read())
	}
}

func TestDynamoReceiptRequiredMembership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	engine := receiptTestEngine{required: true}
	runtime := &clusterbootstrap.GroupRuntime{GroupRuntime: &noderuntime.GroupRuntime{Store: st, Engine: engine}}
	runtime.Spec.ID = 7
	gate, ok := migrationMembershipInterceptor(runtime, nil, &capabilityConfigEngine{}, t.Name(), nil).(raftmembership.Gate)
	require.True(t, ok)
	require.IsType(t, &adapter.MigrationNamespaceMembershipGate{}, gate.Next)
	var adds, promotes int
	gate.Next = migrationMembershipNext{add: func() { adds++ }, promote: func() { promotes++ }}
	start := func(group uint64) string {
		t.Helper()
		dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
		auth := withReceiptCapabilities(nodeauth.AdminGRPCInterceptors{}, engine, group, "n1")
		return startDistributionTestServer(t, dist, raftGRPCServerOptions(auth)...)
	}
	legacy, wrong, matching := start(0), start(8), start(7)
	require.NoError(t, adapter.ProbeTxnAttemptCapabilityPeerWithDial(ctx, legacy))
	for _, check := range []func(context.Context, string, string) error{gate.PreAddMember, gate.PrePromoteMember} {
		require.Error(t, check(ctx, "n1", legacy))
		require.Error(t, check(ctx, "n1", wrong))
		require.Error(t, check(ctx, "n2", matching))
	}
	require.Zero(t, adds)
	require.Zero(t, promotes)
	require.NoError(t, gate.PreAddMember(ctx, "n1", matching))
	require.NoError(t, gate.PrePromoteMember(ctx, "n1", matching))
	require.Equal(t, 1, adds)
	require.Equal(t, 1, promotes)
}

func TestDynamoReceiptGroupSelection(t *testing.T) {
	for _, tc := range []struct {
		option, groups string
		group          uint64
		want           string
	}{
		{"1", "7, 9", 7, "1"}, {"1", "7, 9", 8, "0"}, {"1", "", 8, "1"}, {"0", "", 7, "0"},
	} {
		got, err := dynamoReceiptOptionForGroup(tc.option, tc.groups, tc.group)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	for _, invalid := range []string{"0", "7,", "7,unexpected"} {
		_, err := dynamoReceiptOptionForGroup("1", invalid, 7)
		require.Error(t, err)
	}
	for _, disabled := range []string{"0", ""} {
		got, err := dynamoReceiptOptionForGroup(disabled, "7", 7)
		require.NoError(t, err)
		require.Equal(t, disabled, got)
	}
}

func TestDynamoReceiptStartupAcceptsCopiedLegacyMarker(t *testing.T) {
	t.Setenv(dynamoReceiptEnv, "0")
	t.Setenv(dynamoReceiptGroupsEnv, "")
	for _, tc := range []struct {
		marker string
		mode   os.FileMode
	}{
		{raftbootstrap.MarkerLegacyFenced, 0o644},
		{" ETCD \n", 0o640},
	} {
		dir := t.TempDir()
		marker := filepath.Join(dir, raftbootstrap.MarkerFile)
		require.NoError(t, os.WriteFile(marker, []byte(tc.marker), 0o600))
		require.NoError(t, os.Chmod(marker, tc.mode))
		builder := shardGroupBuilder{}
		st, err := builder.openDataGroupFSMStore(dir, 7, dataGroupMVCCStartup{})
		require.NoError(t, err)
		require.NoError(t, st.Close())
		retained, err := os.Stat(marker)
		require.NoError(t, err)
		require.Equal(t, tc.mode, retained.Mode().Perm())
		content, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.Equal(t, tc.marker, string(content))
		required, err := raftbootstrap.DynamoReceiptFence(dir)
		require.NoError(t, err)
		require.False(t, required)
	}
}

func TestDynamoReceiptStartupHonorsGroupSelection(t *testing.T) {
	t.Setenv(dynamoReceiptEnv, "1")
	t.Setenv(dynamoReceiptGroupsEnv, "7")
	builder := shardGroupBuilder{}
	for _, group := range []uint64{7, 8} {
		dir := t.TempDir()
		owner, err := etcdraftengine.AcquireRaftDirectoryOwnership(dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, owner.Close()) })
		st, err := builder.openDataGroupFSMStore(dir, group, dataGroupMVCCStartup{owner: owner})
		require.NoError(t, err)
		require.NoError(t, st.Close())
		required, err := raftbootstrap.DynamoReceiptFence(dir)
		require.NoError(t, err)
		require.Equal(t, group == 7, required, "group %d", group)

		t.Setenv(dynamoReceiptEnv, "")
		st, err = builder.openDataGroupFSMStore(dir, group, dataGroupMVCCStartup{owner: owner})
		require.NoError(t, err)
		require.NoError(t, st.Close())
		required, err = raftbootstrap.DynamoReceiptFence(dir)
		require.NoError(t, err)
		require.Equal(t, group == 7, required, "group %d after restart", group)
		t.Setenv(dynamoReceiptEnv, "1")
	}
}

func TestDynamoReceiptWorkerActivatesSelectedNondefaultGroup(t *testing.T) {
	t.Setenv(dynamoReceiptEnv, "1")
	t.Setenv(dynamoReceiptGroupsEnv, "7")
	ids := []uint64{1, 7}
	endpoints, listeners := allocateBootstrapE2EMultiGroupEndpoints(t, 2, ids)
	peers := bootstrapGroupPeersArg(endpoints, ids)
	ctx, cancel := context.WithCancel(t.Context())
	var nodes []*bootstrapE2ENode
	t.Cleanup(func() {
		cancel()
		closeBootstrapE2ENodes(t, nodes)
	})
	var groups map[uint64]*kv.ShardGroup
	for i, endpoint := range endpoints {
		node, err := startBootstrapE2EMultiGroupNode(t.TempDir(), endpoint, listeners[i], true, ids, peers, noderuntime.RaftEngineEtcd)
		require.NoError(t, err)
		nodes = append(nodes, node)
		groups = make(map[uint64]*kv.ShardGroup, len(node.runtimes))
		for _, runtime := range node.runtimes {
			groups[runtime.Spec.ID] = &kv.ShardGroup{Engine: runtime.Engine, Store: runtime.Store}
		}
		runner := runtimeServerRunner{ctx: ctx, eg: node.eg, runtimes: node.runtimes, shardGroups: groups}
		runner.startTxnAttemptActivationWorkers()
	}
	require.Eventually(t, func() bool {
		return groups[1].CheckTxnAttempt(ctx) == nil && groups[7].CheckTxnAttempt(ctx) == nil
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	key := []byte(store.ReplicatedControlPrefix + "dynamodb-item-receipt-v1")
	readControl := store.WithInternalControlRead(ctx, key)
	require.Eventually(t, func() bool {
		value, err := groups[7].Store.GetAt(readControl, key, math.MaxUint64)
		group, valid := raftengine.DynamoReceiptActivationGroup(value)
		return err == nil && valid && group == 7
	}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	_, err := groups[1].Store.GetAt(readControl, key, math.MaxUint64)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
