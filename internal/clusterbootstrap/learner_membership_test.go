package clusterbootstrap

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func TestProtectedLearnerControllerBindsRequestAndPins(t *testing.T) {
	const token = "controller-test-token"
	cluster := raftbootstrap.UUID{1}
	candidate := peersession.Node{Cluster: cluster, Member: etcd.DeriveNodeID("learner"), Key: raftbootstrap.Digest{2}, Address: "localhost:7070"}
	cfg := &BootstrapPeerConfig{Local: peersession.Node{Cluster: cluster, Member: 1}, StartupToken: token}
	resolve := protectedLearnerCandidate(cfg, map[uint64]peersession.Node{candidate.Member: candidate})
	method := pb.RaftAdmin_AddLearner_FullMethodName
	req := &pb.RaftAdminAddLearnerRequest{Id: "learner", Address: candidate.Address, PreviousIndex: 3}
	ctx := grpc.NewContextWithServerTransportStream(t.Context(), controllerMethodStream{method})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(BootstrapControlHeader, token))
	handler := func(owned context.Context, _ any) (any, error) {
		_, err := resolve(owned, req.Id, req.Address, req.PreviousIndex+1)
		require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
		return resolve(owned, req.Id, req.Address, req.PreviousIndex)
	}
	_, handled, err := handleProtectedLearnerController(ctx, token, method, req, handler)
	require.True(t, handled)
	require.Error(t, err)
	auth := &peersession.ServerAuthInfo{TLSInfo: credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}}}
	ctx = peer.NewContext(ctx, &peer.Peer{AuthInfo: auth})
	result, handled, err := handleProtectedLearnerController(ctx, token, method, req, handler)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.Member{ID: candidate.Member, Address: candidate.Address, PublicKeyDigest: candidate.Key}, result)
}

type controllerMethodStream struct{ method string }

func (s controllerMethodStream) Method() string             { return s.method }
func (controllerMethodStream) SetHeader(metadata.MD) error  { return nil }
func (controllerMethodStream) SendHeader(metadata.MD) error { return nil }
func (controllerMethodStream) SetTrailer(metadata.MD) error { return nil }
