package server

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/nodeauth"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func peerTLSFlags(t *testing.T, args ...string) *Flags {
	t.Helper()
	fs := flag.NewFlagSet("peer-tls", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlags(fs)
	require.NoError(t, fs.Parse(args))
	return f
}

func TestGRPCPeerTLSRequiresCompleteConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"unknown", []string{"--grpcTLSPeerAuth=typo"}, "grpcTLSPeerAuth"},
		{"required", []string{"--grpcTLSPeerAuth=required"}, "grpcTLSCAFile"},
		{"optional", []string{"--grpcTLSPeerAuth=optional"}, "grpcTLSCAFile"},
		{"name without TLS", []string{"--grpcTLSServerName=server.test"}, "certificate and key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := peerTLSFlags(t, tc.args...)
			require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(f.nodeAuth), tc.want)
		})
	}
}

// All cases that install credentials run serially. Each listener and dial
// captures its own startup policy, including across a rolling upgrade.
func nodeCertificateFiles(t *testing.T, pki bootstrapGatePKI, cert tls.Certificate) nodeauth.Flags {
	t.Helper()
	dir := t.TempDir()
	caPath, certPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pki.ca.Raw}), 0o600))
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))
	return nodeauth.Flags{GRPCTLSCAFile: caPath, GRPCTLSCertFile: certPath, GRPCTLSKeyFile: keyPath}
}

func peerTLSNode(t *testing.T, pki bootstrapGatePKI, serial int64, mode string) nodeauth.Flags {
	t.Helper()
	cert, _ := pki.certificate(t, serial)
	f := nodeCertificateFiles(t, pki, cert)
	f.GRPCTLSPeerAuth = mode
	f.GRPCTLSServerName = "server.test"
	return f
}

func resetPeerTLS(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, internalutil.ConfigureGRPCTLS("", "", "")) })
}

// Exercise the production credential, admin and blob gates. Stop the request
// just before dispatch so the test never executes a maintenance operation.
func peerTLSListener(t *testing.T, f nodeauth.Flags) string {
	t.Helper()
	require.NoError(t, nodeauth.ConfigureGRPCTransport(f))
	adminUnary, adminStream := adapter.AdminTokenAuth(peerTestAdmin)
	blobUnary, blobStream := adapter.S3BlobPeerTokenAuth(peerTestBlob)
	opts := raftGRPCServerOptions(nodeauth.AdminGRPCInterceptors{
		Unary:  []grpc.UnaryServerInterceptor{adminUnary, blobUnary},
		Stream: []grpc.StreamServerInterceptor{adminStream, blobStream},
	})
	reached := status.Error(codes.Aborted, "reached test handler")
	srv := grpc.NewServer(append(opts,
		grpc.ChainUnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) { return nil, reached }),
		grpc.ChainStreamInterceptor(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error { return reached }),
	)...)
	pb.RegisterEtcdRaftServer(srv, pb.UnimplementedEtcdRaftServer{})
	pb.RegisterInternalServer(srv, pb.UnimplementedInternalServer{})
	pb.RegisterS3BlobFetchServer(srv, pb.UnimplementedS3BlobFetchServer{})
	pb.RegisterDistributionServer(srv, pb.UnimplementedDistributionServer{})
	pb.RegisterLegacyRedisFenceGCServer(srv, pb.UnimplementedLegacyRedisFenceGCServer{})
	pb.RegisterRedisTxnCleanupServer(srv, pb.UnimplementedRedisTxnCleanupServer{})
	pb.RegisterRawKVServer(srv, pb.UnimplementedRawKVServer{})
	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop(); require.NoError(t, <-done) })
	return lis.Addr().String()
}

const (
	peerTestAdmin = "test-admin"
	peerTestBlob  = "test-blob"
)

func dialPeerTLS(t *testing.T, address string, f nodeauth.Flags) *grpc.ClientConn {
	t.Helper()
	require.NoError(t, nodeauth.ConfigureGRPCTransport(f))
	conn, err := grpc.NewClient(address, internalutil.GRPCDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func peerRPCCode(t *testing.T, conn *grpc.ClientConn, method, token string, streaming bool) codes.Code {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	}
	if !streaming {
		return status.Code(conn.Invoke(ctx, method, &emptypb.Empty{}, &emptypb.Empty{}))
	}
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, method)
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())
	return status.Code(stream.RecvMsg(&emptypb.Empty{}))
}

func TestGRPCPeerTLSRollingTransition(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	for _, mode := range []string{"off", "optional", "required"} {
		t.Run(mode, func(t *testing.T) {
			address := peerTLSListener(t, peerTLSNode(t, pki, 2, mode))
			for _, dialMode := range []string{"off", "optional", "required"} {
				t.Run(dialMode, func(t *testing.T) {
					conn := dialPeerTLS(t, address, peerTLSNode(t, pki, 3, dialMode))
					want := codes.Aborted
					if mode == "required" && dialMode == "off" {
						want = codes.Unauthenticated
					}
					for _, method := range []string{pb.EtcdRaft_Send_FullMethodName, pb.Internal_Forward_FullMethodName, pb.Distribution_AttestMigrationOwnership_FullMethodName} {
						require.Equal(t, want, peerRPCCode(t, conn, method, "", false), method)
					}
					require.Equal(t, want, peerRPCCode(t, conn, pb.Internal_ForwardLeaseRead_FullMethodName, peerTestAdmin, false))
					require.Equal(t, want, peerRPCCode(t, conn, pb.EtcdRaft_SendStream_FullMethodName, "", true))
					require.Equal(t, want, peerRPCCode(t, conn, pb.S3BlobFetch_PushChunkBlob_FullMethodName, peerTestBlob, true))
					require.Equal(t, codes.Unauthenticated, peerRPCCode(t, conn, pb.S3BlobFetch_FetchChunkBlob_FullMethodName, "", true))
					require.Equal(t, codes.Unauthenticated, peerRPCCode(t, conn, pb.Internal_ForwardLeaseRead_FullMethodName, "", false))
				})
			}
		})
	}
}

func TestGRPCPeerTLSSharedOperatorAccess(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	address := peerTLSListener(t, peerTLSNode(t, pki, 2, "required"))
	conn := dialPeerTLS(t, address, peerTLSNode(t, pki, 3, "off"))
	for _, method := range []string{pb.LegacyRedisFenceGC_Inspect_FullMethodName, pb.LegacyRedisFenceGC_Apply_FullMethodName,
		pb.LegacyRedisFenceGC_Progress_FullMethodName, pb.RedisTxnCleanup_Inspect_FullMethodName, pb.RedisTxnCleanup_Apply_FullMethodName} {
		require.Equal(t, codes.Aborted, peerRPCCode(t, conn, method, peerTestAdmin, false), method)
		require.Equal(t, codes.Unauthenticated, peerRPCCode(t, conn, method, "", false), method)
	}
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.RawKV_RawGet_FullMethodName, "", false))
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.Distribution_ListRoutes_FullMethodName, "", false))
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.Distribution_WatchCatalog_FullMethodName, "", true))
	require.Equal(t, codes.Unauthenticated, peerRPCCode(t, conn, pb.Internal_CleanupMigration_FullMethodName, peerTestAdmin, false))
}

func TestGRPCPeerTLSRejectsStartupBeforeReplacement(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	address := peerTLSListener(t, peerTLSNode(t, pki, 2, "required"))
	client := peerTLSNode(t, pki, 3, "optional")
	require.NoError(t, nodeauth.ConfigureGRPCTransport(client))

	// A failed configuration must leave this caller's working pair in place.
	other := peerTLSNode(t, newBootstrapGatePKI(t), 4, "required")
	other.GRPCTLSCAFile = client.GRPCTLSCAFile
	require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(other), "trusted")
	wrongName := client
	wrongName.GRPCTLSServerName = "wrong.invalid"
	require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(wrongName), "grpcTLSServerName")

	for _, arg := range []string{"--grpcTLSPeerAuth=optional", "--grpcTLSPeerAuth=required", "--grpcTLSServerName=server.test"} {
		f := peerTLSFlags(t, "--raftBootstrapPeerConfigDir=/test/protected", arg)
		_, _, _, _, err := resolveNetworkRuntimeInputs(f)
		require.ErrorContains(t, err, "raftBootstrapPeerConfigDir")
	}
	// Auth and TLS errors take precedence over an absent Raft identity.
	incomplete := peerTLSFlags(t, "--grpcTLSPeerAuth=required")
	_, _, _, _, tlsErr := resolveNetworkRuntimeInputs(incomplete)
	require.ErrorContains(t, tlsErr, "grpcTLSCAFile")
	invalid := peerTLSFlags(t, "--versionCAS")
	_, _, _, _, err := resolveNetworkRuntimeInputs(invalid)
	require.ErrorContains(t, err, "commitTSFence")
	require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(nodeauth.Flags{SplitMigrationPeerAuthEnforced: true}), "splitMigrationTokenFile")

	conn, err := grpc.NewClient(address, internalutil.GRPCDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.EtcdRaft_Send_FullMethodName, "", false))
}

func TestGRPCPeerTLSRequiresBothCertificateUsages(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		cert, _ := pki.certificate(t, 11)
		cert.Leaf.ExtKeyUsage = []x509.ExtKeyUsage{usage}
		der, err := x509.CreateCertificate(rand.Reader, cert.Leaf, pki.ca, cert.Leaf.PublicKey, pki.key)
		require.NoError(t, err)
		cert.Certificate[0] = der
		f := nodeCertificateFiles(t, pki, cert)
		f.GRPCTLSPeerAuth = "optional"
		require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(f), "both client and server")
	}
}

func TestGRPCPeerTLSIntermediateChain(t *testing.T) {
	resetPeerTLS(t)
	root := newBootstrapGatePKI(t)
	issuer := newBootstrapGatePKI(t)
	template := *issuer.ca
	template.SerialNumber = big.NewInt(20)
	template.Subject.CommonName = "peer test intermediate"
	template.SubjectKeyId = nil
	der, err := x509.CreateCertificate(rand.Reader, &template, root.ca, issuer.key.Public(), root.key)
	require.NoError(t, err)
	issuer.ca, err = x509.ParseCertificate(der)
	require.NoError(t, err)
	leaf, _ := issuer.certificate(t, 21)
	node := nodeCertificateFiles(t, root, leaf)
	node.GRPCTLSPeerAuth = "required"
	node.GRPCTLSServerName = "server.test"

	// The operator provisions only the root in the trust store. The node
	// must send its intermediate to both its clients and its servers.
	require.ErrorContains(t, nodeauth.ConfigureGRPCTransport(node), "trusted")
	chain := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Certificate[0]})
	chain = append(chain, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	require.NoError(t, os.WriteFile(node.GRPCTLSCertFile, chain, 0o600))

	other := peerTLSNode(t, root, 22, "required")
	for _, pair := range [][2]nodeauth.Flags{{node, other}, {other, node}} {
		addr := peerTLSListener(t, pair[0])
		conn := dialPeerTLS(t, addr, pair[1])
		require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.EtcdRaft_Send_FullMethodName, "", false))
	}
}

func TestGRPCPeerTLSPrepareKeepsOneCredentialSnapshot(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	address := peerTLSListener(t, peerTLSNode(t, pki, 2, "required"))
	// Keep the existing listener, but remove its client credentials so a
	// no-op install cannot accidentally authenticate with the server's pair.
	require.NoError(t, internalutil.ConfigureGRPCTLS("", "", ""))
	client := peerTLSNode(t, pki, 3, "optional")
	install, err := nodeauth.PrepareGRPCTransport(client)
	require.NoError(t, err)
	before, err := grpc.NewClient(address, internalutil.GRPCDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, before.Close()) })
	require.Equal(t, codes.Unavailable, peerRPCCode(t, before, pb.EtcdRaft_Send_FullMethodName, "", false))

	// Replacing files after preparation must not mix trust roots and keys.
	for _, file := range []string{client.GRPCTLSCAFile, client.GRPCTLSCertFile, client.GRPCTLSKeyFile} {
		require.NoError(t, os.Rename(file, file+".previous"))
	}
	install()
	conn, err := grpc.NewClient(address, internalutil.GRPCDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.EtcdRaft_Send_FullMethodName, "", false))
}

func TestGRPCPeerTLSRuntimePublishesCredentials(t *testing.T) {
	resetPeerTLS(t)
	pki := newBootstrapGatePKI(t)
	address := peerTLSListener(t, peerTLSNode(t, pki, 2, "required"))
	require.NoError(t, internalutil.ConfigureGRPCTLS("", "", ""))
	f := peerTLSFlags(t, "--raftId=node1")
	f.nodeAuth = peerTLSNode(t, pki, 3, "optional")
	_, _, _, _, err := resolveNetworkRuntimeInputs(f)
	require.NoError(t, err)
	conn, err := grpc.NewClient(address, internalutil.GRPCDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.Equal(t, codes.Aborted, peerRPCCode(t, conn, pb.EtcdRaft_Send_FullMethodName, "", false))
}
