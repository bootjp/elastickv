package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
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
	require.Error(t, recovery.prepareDynamoReceipts(dir, "1"))
	require.NoError(t, noderuntime.PrepareFreshRaftEngineMarkerFence(dir))
	path := filepath.Join(dir, raftbootstrap.MarkerFile)
	read := func() string { raw, err := os.ReadFile(path); require.NoError(t, err); return string(raw) }
	require.NoError(t, recovery.prepareDynamoReceipts(dir, ""))
	require.Equal(t, raftbootstrap.MarkerLegacyFenced, read())
	require.Error(t, recovery.prepareDynamoReceipts(dir, "typo"))
	require.Error(t, (dataGroupMVCCStartup{}).prepareDynamoReceipts(dir, "1"))
	require.Equal(t, raftbootstrap.MarkerLegacyFenced, read())
	require.NoError(t, recovery.prepareDynamoReceipts(dir, "1"))
	require.Equal(t, "etcd+m1b+ddi1\n", read())
	require.NoError(t, recovery.prepareDynamoReceipts(dir, "0"))
	require.Equal(t, "etcd+m1b+ddi1\n", read())
}

func TestDynamoReceiptCapabilityBoundToGroupAndMember(t *testing.T) {
	t.Parallel()
	dist := adapter.NewDistributionServer(distribution.NewEngine(), nil)
	required := receiptTestEngine{required: true}
	ctx := t.Context()
	id := raftengine.DeriveNodeID("n1")
	on := receiptDistributionServer(dist, required, 7, "n1")
	resp, err := on.GetSplitMigrationCapability(ctx, &pb.GetSplitMigrationCapabilityRequest{})
	require.NoError(t, err)
	require.False(t, resp.MigrationCapable)
	require.Contains(t, resp.Capabilities, adapter.TxnAttemptCapabilityV1)
	address := startSplitMigrationCapabilityTestServer(t, resp)
	require.NoError(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 7, id))
	require.Error(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 8, id))
	require.Error(t, adapter.ProbeDynamoReceiptPeer(ctx, address, 7, id+1))
	for _, srv := range []pb.DistributionServer{
		receiptDistributionServer(dist, receiptTestEngine{}, 7, "n1"),
		receiptDistributionServer(dist, required, 0, "n1"),
	} {
		legacy, err := srv.GetSplitMigrationCapability(ctx, &pb.GetSplitMigrationCapabilityRequest{})
		require.NoError(t, err)
		require.Equal(t, []string{adapter.TxnAttemptCapabilityV1}, legacy.Capabilities)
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
		peer := receiptDistributionServer(nil, receiptTestEngine{required: required}, 7, "n1")
		info := &grpc.UnaryServerInfo{Server: peer, FullMethod: pb.Distribution_GetSplitMigrationCapability_FullMethodName}
		plain := &clusterbootstrap.StartupPublicKVGate{}
		_, err := plain.UnaryInterceptor(ctx, request, info, fail)
		require.Equal(t, codes.Unavailable, status.Code(err))
		result, err := gate.UnaryInterceptor(ctx, request, info, fail)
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
