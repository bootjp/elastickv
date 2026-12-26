package server

import (
	"context"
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
