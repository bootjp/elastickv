package internal

import (
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPeerTLSMethodCoverage(t *testing.T) {
	t.Parallel()
	for _, group := range []struct {
		clientAccess bool
		services     []*grpc.ServiceDesc
	}{
		{true, []*grpc.ServiceDesc{
			&pb.RawKV_ServiceDesc, &pb.TransactionalKV_ServiceDesc, &pb.Distribution_ServiceDesc,
			&pb.RaftAdmin_ServiceDesc, &pb.Admin_ServiceDesc, &pb.EncryptionAdmin_ServiceDesc,
			&pb.LegacyRedisFenceGC_ServiceDesc, &pb.RedisTxnCleanup_ServiceDesc,
		}},
		{false, []*grpc.ServiceDesc{
			&pb.EtcdRaft_ServiceDesc, &pb.Internal_ServiceDesc, &pb.S3BlobFetch_ServiceDesc,
			&pb.AdminForward_ServiceDesc, &pb.MigrationV4_ServiceDesc, &pb.MigrationV4Peer_ServiceDesc,
		}},
	} {
		for _, svc := range group.services {
			check := func(method string) {
				t.Helper()
				name := "/" + svc.ServiceName + "/" + method
				want := group.clientAccess && name != pb.Distribution_AttestMigrationOwnership_FullMethodName
				require.Equal(t, want, clientGRPCMethod(name), name)
			}
			for _, rpc := range svc.Methods {
				check(rpc.MethodName)
			}
			for _, rpc := range svc.Streams {
				check(rpc.StreamName)
			}
		}
	}
	for _, method := range []string{"/grpc.health.v1.Health/Check", "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"} {
		require.NoError(t, requirePeerTLS(t.Context(), method))
	}
	for _, method := range []string{"/NewService/Method", "/Distribution/NewMethod", "/RawKV/NewMethod", pb.Internal_CleanupMigration_FullMethodName} {
		require.Equal(t, codes.Unauthenticated, status.Code(requirePeerTLS(t.Context(), method)), method)
	}
}

// Measure only the per-RPC method lookup. TLS handshakes and the
// connection's certificate validation occur outside this benchmark.
func BenchmarkPeerTLSMethod(b *testing.B) {
	for _, tc := range []struct {
		name, method string
		public       bool
	}{
		{"raw", pb.RawKV_RawGet_FullMethodName, true},
		{"raft", pb.EtcdRaft_Send_FullMethodName, false},
		{"forward", pb.Internal_Forward_FullMethodName, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if clientGRPCMethod(tc.method) != tc.public {
					b.Fatal("unexpected peer method classification")
				}
			}
		})
	}
}
