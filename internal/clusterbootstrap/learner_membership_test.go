package clusterbootstrap

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestProtectedLearnerControllerBindsRequestAndPins(t *testing.T) {
	const token = "controller-test-token"
	cluster := raftbootstrap.UUID{1}
	candidate := peersession.Node{Cluster: cluster, Member: etcd.DeriveNodeID("learner"), Key: raftbootstrap.Digest{2}, Address: "localhost:7070"}
	cfg := &BootstrapPeerConfig{Local: peersession.Node{Cluster: cluster, Member: 1}, LearnerControllerToken: token}
	resolve := protectedLearnerCandidate(cfg, map[uint64]peersession.Node{candidate.Member: candidate})
	method := pb.RaftAdmin_AddLearner_FullMethodName
	req := &pb.RaftAdminAddLearnerRequest{Id: "learner", Address: candidate.Address, PreviousIndex: 3}
	ctx := grpc.NewContextWithServerTransportStream(t.Context(), controllerMethodStream{method})
	handler := func(owned context.Context, _ any) (any, error) {
		_, err := resolve(owned, req.Id, req.Address, req.PreviousIndex+1)
		require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
		return resolve(owned, req.Id, req.Address, req.PreviousIndex)
	}
	auth := &peersession.ServerAuthInfo{TLSInfo: credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}}}
	mtls := peer.NewContext(ctx, &peer.Peer{AuthInfo: auth})
	controller := metadata.NewIncomingContext(mtls, metadata.Pairs(LearnerControllerHeader, token))
	startup := metadata.NewIncomingContext(mtls, metadata.Pairs(BootstrapControlHeader, "peer-startup-token"))
	noMTLS := metadata.NewIncomingContext(ctx, metadata.Pairs(LearnerControllerHeader, token))
	for _, tc := range []struct {
		name, configured string
		ctx              context.Context
	}{
		{name: "no client certificate", configured: token, ctx: noMTLS},
		{name: "startup credential only", configured: token, ctx: startup},
		{name: "controller disabled", ctx: controller},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handlerCalled := false
			_, handled, err := handleProtectedLearnerController(tc.ctx, tc.configured, method, req, func(context.Context, any) (any, error) {
				handlerCalled = true
				return nil, nil
			})
			require.True(t, handled)
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			require.False(t, handlerCalled)
		})
	}

	boundStartup := raftengine.WithProtectedLearnerControllerRequest(startup, req.Id, req.Address, req.PreviousIndex)
	_, err := resolve(boundStartup, req.Id, req.Address, req.PreviousIndex)
	require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
	result, handled, err := handleProtectedLearnerController(controller, token, method, req, handler)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.Member{ID: candidate.Member, Address: candidate.Address, PublicKeyDigest: candidate.Key}, result)
}

func TestLearnerControllerTokenSeparation(t *testing.T) {
	dir := t.TempDir()
	controllerPath := filepath.Join(dir, "controller-token")
	servicePath := filepath.Join(dir, "service-token")
	require.NoError(t, os.WriteFile(controllerPath, []byte("startup-only"), 0o600))
	cfg := &BootstrapPeerConfig{StartupToken: "startup-only"}
	require.ErrorContains(t, cfg.loadLearnerControllerToken(filepath.Join(dir, "missing-token")), "load protected learner controller token")
	require.ErrorContains(t, cfg.loadLearnerControllerToken(controllerPath), "must differ from the startup token")

	const controllerToken = "controller-only"
	require.NoError(t, os.WriteFile(controllerPath, []byte(controllerToken), 0o600))
	require.NoError(t, cfg.loadLearnerControllerToken(controllerPath))
	require.Equal(t, controllerToken, cfg.LearnerControllerToken)
	require.NoError(t, os.WriteFile(servicePath, []byte(controllerToken), 0o600))
	specs := map[uint64]*GroupBootstrapSpec{1: {Config: cfg}}
	require.ErrorContains(t, attachBootstrapDomain(specs, &BootstrapDomain{}, []string{servicePath}), "must differ from Admin")

	require.NoError(t, attachBootstrapDomain(specs, &BootstrapDomain{}, nil))
	specs[2] = &GroupBootstrapSpec{Config: &BootstrapPeerConfig{StartupToken: cfg.StartupToken}}
	require.ErrorContains(t, attachBootstrapDomain(specs, &BootstrapDomain{}, nil), "matching learner controller configuration")
}

type controllerMethodStream struct{ method string }

func (s controllerMethodStream) Method() string             { return s.method }
func (controllerMethodStream) SetHeader(metadata.MD) error  { return nil }
func (controllerMethodStream) SendHeader(metadata.MD) error { return nil }
func (controllerMethodStream) SetTrailer(metadata.MD) error { return nil }
