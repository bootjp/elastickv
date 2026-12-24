package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const bootstrapNetworkTestGroup = 17

type bootstrapNetworkFixture struct {
	network           *clusterbootstrap.BootstrapNetwork
	sender, receiver  *clusterbootstrap.BootstrapDomain
	config            *clusterbootstrap.BootstrapPeerConfig
	address           string
	cache             *kv.GRPCConnCache
	service           *bootstrapGateService
	private, ordinary atomic.Int64
}

func bootstrapNetworkTestPolicy(t *testing.T, server, client peersession.Node) raftbootstrap.PolicyRecord {
	t.Helper()
	configuration := raftbootstrap.Configuration{Index: 1, State: raftbootstrap.ConfState{Voters: []uint64{server.Member, client.Member}}, Members: []raftbootstrap.Member{
		{ID: server.Member, Address: server.Address, PublicKeyDigest: server.Key}, {ID: client.Member, Address: client.Address, PublicKeyDigest: client.Key}}}
	digest, err := raftbootstrap.ConfigurationDigest(configuration)
	require.NoError(t, err)
	return raftbootstrap.PolicyRecord{Version: raftbootstrap.PolicyVersion, Identity: raftbootstrap.Identity{Cluster: server.Cluster, Group: bootstrapNetworkTestGroup},
		BaselineDigest: digest, Minimum: raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1}, ActivationIndex: 1, Generation: 1, LastConfigurationIndex: 1, Configuration: configuration}
}

func bootstrapNetworkTestDomain(t *testing.T, local peersession.Node, provisions []peersession.Provision, policy raftbootstrap.PolicyRecord) *clusterbootstrap.BootstrapDomain {
	t.Helper()
	methods := append(clusterbootstrap.BootstrapSharedGRPCMethods(bootstrapNetworkTestGroup), clusterbootstrap.BootstrapPeerProbeMethods(bootstrapNetworkTestGroup)...)
	methods = append(methods, clusterbootstrap.MigrationHistoryPeerMethod(bootstrapNetworkTestGroup))
	owner, err := peersession.NewOwner(peersession.Config{Local: local, Provisioned: provisions, Versions: policy.Minimum, Methods: methods})
	require.NoError(t, err)
	t.Cleanup(owner.Close)
	digest, err := raftbootstrap.PolicyDigest(policy)
	require.NoError(t, err)
	require.NoError(t, owner.UpdateGroup(peersession.Group{ID: bootstrapNetworkTestGroup, Generation: 1, Configuration: policy.Configuration, Policy: digest,
		Floor: raftbootstrap.Floor{ActivationIndex: 1, Generation: 1}, Minimum: policy.Minimum, State: peersession.Intact, Stage: peersession.ControlReady, Pending: peersession.PendingClear, MarkerReady: true}))
	a, err := raftadmission.New(raftadmission.Config{Cluster: policy.Identity.Cluster, DefaultGroup: bootstrapNetworkTestGroup, Groups: []uint64{bootstrapNetworkTestGroup}, ValidatePayload: clusterbootstrap.BootstrapPayloadValidator(policy.Identity.Cluster)})
	require.NoError(t, err)
	t.Cleanup(a.Close)
	require.NoError(t, a.WithNative(t.Context(), bootstrapNetworkTestGroup, func(scope raftengine.NativeScope) error {
		scope.Observe(raftengine.NativeState{Term: 1, Role: raftengine.StateLeader, LeaderID: 1, ConfigurationIndex: 1})
		return nil
	}))
	ticket, err := a.Ticket(bootstrapNetworkTestGroup)
	require.NoError(t, err)
	require.NoError(t, a.PublishRecovery(ticket, policy, 1, raftadmission.RegistrationNotConfigured))
	return &clusterbootstrap.BootstrapDomain{Admission: a, Owners: map[uint64]*peersession.Owner{bootstrapNetworkTestGroup: owner}, StartupToken: bootstrapGateTestToken}
}

func newBootstrapNetworkFixture(t *testing.T, wrongSPKI bool, listenerOptions ...func(bootstrapGatePKI, tls.Certificate, []grpc.ServerOption) []grpc.ServerOption) *bootstrapNetworkFixture {
	return newBootstrapNetworkFixtureWithLearner(t, wrongSPKI, false, listenerOptions...)
}

func newBootstrapNetworkFixtureWithLearner(t *testing.T, wrongSPKI, learner bool, listenerOptions ...func(bootstrapGatePKI, tls.Certificate, []grpc.ServerOption) []grpc.ServerOption) *bootstrapNetworkFixture {
	t.Helper()
	pki := newBootstrapGatePKI(t)
	serverCert, serverKey := pki.certificate(t, 2)
	clientCert, clientKey := pki.certificate(t, 3)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := peersession.Node{Cluster: raftbootstrap.UUID{1}, Member: 1, Address: listener.Addr().String(), Key: serverKey}
	client := peersession.Node{Cluster: server.Cluster, Member: 2, Address: "client.test:9001", Key: clientKey}
	provisions := []peersession.Provision{{Node: server, Groups: []uint64{bootstrapNetworkTestGroup}}, {Node: client, Groups: []uint64{bootstrapNetworkTestGroup}}}
	policy := func(voter peersession.Node) raftbootstrap.PolicyRecord {
		policy := bootstrapNetworkTestPolicy(t, voter, client)
		if learner {
			policy.Configuration.State.Voters = []uint64{voter.Member}
			policy.Configuration.State.Learners = []uint64{client.Member}
		}
		return policy
	}
	receiver := bootstrapNetworkTestDomain(t, server, provisions, policy(server))
	expected := server
	if wrongSPKI {
		_, expected.Key = pki.certificate(t, 4)
	}
	clientProvisions := []peersession.Provision{{Node: expected, Groups: []uint64{bootstrapNetworkTestGroup}}, {Node: client, Groups: []uint64{bootstrapNetworkTestGroup}}}
	sender := bootstrapNetworkTestDomain(t, client, clientProvisions, policy(expected))
	config := &clusterbootstrap.BootstrapPeerConfig{Local: client, Provisions: clientProvisions, StartupToken: bootstrapGateTestToken,
		ClientTLS: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: "server.test", Certificates: []tls.Certificate{clientCert}, RootCAs: pki.roots}}
	f := &bootstrapNetworkFixture{sender: sender, receiver: receiver, config: config, address: server.Address, service: &bootstrapGateService{}}
	f.service.action = func(ctx context.Context) error {
		if peersession.CapturedReceipt(ctx) != nil {
			f.private.Add(1)
			return nil
		}
		f.ordinary.Add(1)
		md, _ := metadata.FromIncomingContext(ctx)
		for _, header := range []string{clusterbootstrap.BootstrapControlHeader, "x-elastickv-peer-session", "x-elastickv-peer-proof"} {
			if len(md.Get(header)) != 0 {
				return errors.New("private metadata leaked onto ordinary transport")
			}
		}
		if values := md.Get("authorization"); len(values) != 1 || values[0] != "Bearer ordinary-test-auth" {
			return errors.New("ordinary authorization was lost")
		}
		return nil
	}
	options, err := receiver.Owners[bootstrapNetworkTestGroup].ServerOptions(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pki.roots})
	require.NoError(t, err)
	for _, configure := range listenerOptions {
		options = configure(pki, serverCert, options)
	}
	gate := &clusterbootstrap.StartupPublicKVGate{Domain: receiver}
	gate.MarkReady()
	serverGRPC := grpc.NewServer(append(options, grpc.ChainUnaryInterceptor(clusterbootstrap.BootstrapRegistrationReceiverInterceptor(bootstrapNetworkTestGroup), gate.UnaryInterceptor), grpc.ChainStreamInterceptor(gate.StreamInterceptor))...)
	receiver.Owners[bootstrapNetworkTestGroup].Register(serverGRPC)
	pb.RegisterRawKVServer(serverGRPC, f.service)
	pb.RegisterDistributionServer(serverGRPC, f.service)
	pb.RegisterInternalServer(serverGRPC, f.service)
	pb.RegisterEncryptionAdminServer(serverGRPC, f.service)
	pb.RegisterRaftAdminServer(serverGRPC, versionCASProbeTestServer{service: f.service})
	done := make(chan struct{})
	go func() { defer close(done); _ = serverGRPC.Serve(listener) }()
	t.Cleanup(func() { serverGRPC.Stop(); _ = listener.Close(); <-done })
	f.network, err = clusterbootstrap.NewBootstrapNetwork(t.Context(), sender, map[uint64]*clusterbootstrap.BootstrapPeerConfig{bootstrapNetworkTestGroup: config})
	require.NoError(t, err)
	t.Cleanup(f.network.Close)
	f.cache = kv.NewGRPCConnCache(f.network.DialOptions)
	t.Cleanup(func() { require.NoError(t, f.cache.Close()) })
	return f
}

func TestBootstrapNetworkLearnerCompletionSealsProposal(t *testing.T) {
	f := newBootstrapNetworkFixtureWithLearner(t, false, true)
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()

	proof := raftengine.LearnerSnapshotCompletion{
		Request: raftengine.LearnerSnapshotRequest{Group: bootstrapNetworkTestGroup, Peer: f.config.Local.Member,
			Lineage: f.config.Local.Cluster, AddedIndex: 2, Minimum: 2, Participation: [32]byte{3}},
		Index: 2, Term: 1, FSMGeneration: [16]byte{4}, Signature: []byte("fixture"),
	}
	payload, err := kv.MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	changed := proof
	changed.FSMGeneration[0]++
	modified, err := kv.MarshalMVCCLearnerCompletion(changed)
	require.NoError(t, err)
	f.service.action = func(ctx context.Context) error {
		if _, err := f.receiver.Admission.BindProposal(ctx, bootstrapNetworkTestGroup, modified); err == nil {
			return errors.New("changed completion passed proposal admission")
		}
		owned, err := f.receiver.Admission.BindProposal(ctx, bootstrapNetworkTestGroup, payload)
		if err != nil {
			return err
		}
		return f.receiver.Admission.WithNative(owned, bootstrapNetworkTestGroup, func(scope raftengine.NativeScope) error {
			return scope.Check(owned, raftengine.NativeRequest{Operation: raftengine.NativeProposal, PayloadDigest: sha256.Sum256(payload)})
		})
	}
	const method = pb.Internal_ForwardAdminProposal_FullMethodName
	var reply pb.ForwardAdminProposalResponse
	req := &pb.ForwardAdminProposalRequest{Payload: payload}
	require.NoError(t, f.network.Control.Invoke(ctx, bootstrapNetworkTestGroup, f.address, method, req, &reply))
	require.EqualValues(t, 1, reply.GetCommitIndex())

	req.ForceEntry = true
	require.Error(t, f.network.Control.Invoke(ctx, bootstrapNetworkTestGroup, f.address, method, req, &reply))
	req.ForceEntry = false
	proof.Request.Peer++
	req.Payload, err = kv.MarshalMVCCLearnerCompletion(proof)
	require.NoError(t, err)
	require.Error(t, f.network.Control.Invoke(ctx, bootstrapNetworkTestGroup, f.address, method, req, &reply))
}

func TestBootstrapRuntimeListenerPreservesPeerCredentialsWithGlobalTLS(t *testing.T) {
	// Serial: startup TLS configuration is process-global.
	f := newBootstrapNetworkFixture(t, false, func(pki bootstrapGatePKI, cert tls.Certificate, transport []grpc.ServerOption) []grpc.ServerOption {
		dir := t.TempDir()
		caPath, certPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
		key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pki.ca.Raw}), 0o600))
		require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0o600))
		require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))
		require.NoError(t, internalutil.ConfigureGRPCTLS(caPath, certPath, keyPath))
		t.Cleanup(func() { require.NoError(t, internalutil.ConfigureGRPCTLS("", "", "")) })
		return raftRuntimeServerOptions(transport, nodeauth.AdminGRPCInterceptors{})
	})
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()
	var reply pb.RawLatestCommitTSResponse
	handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.RawKV_RawLatestCommitTS_FullMethodName,
		&pb.RawLatestCommitTSRequest{GroupId: bootstrapNetworkTestGroup}, &reply)
	require.True(t, handled)
	require.NoError(t, err, "the shared production listener must retain owner-minted TLS AuthInfo")
	require.EqualValues(t, 1, f.private.Load())
	require.Zero(t, f.ordinary.Load())
}

func (f *bootstrapNetworkFixture) ready(t *testing.T) {
	t.Helper()
	for _, domain := range []*clusterbootstrap.BootstrapDomain{f.sender, f.receiver} {
		ticket, err := domain.Admission.Ticket(bootstrapNetworkTestGroup)
		require.NoError(t, err)
		require.NoError(t, domain.CatalogLoaded(ticket))
	}
	require.True(t, f.network.DataReady())
}

func bootstrapNetworkCallContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer ordinary-test-auth"), cancel
}

func TestBootstrapNetworkTLSStartupToOrdinary(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()
	conn, err := f.cache.ConnFor(f.address)
	require.NoError(t, err)
	request := &pb.RawLatestCommitTSRequest{GroupId: bootstrapNetworkTestGroup}
	_, err = pb.NewRawKVClient(conn).RawLatestCommitTS(ctx, request)
	require.Equal(t, codes.Unavailable, status.Code(err), "TLS alone cannot open DataReady")
	var reply pb.RawLatestCommitTSResponse
	handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.RawKV_RawLatestCommitTS_FullMethodName, request, &reply)
	require.True(t, handled)
	require.NoError(t, err)
	require.EqualValues(t, 1, f.private.Load())
	require.Zero(t, f.ordinary.Load())
	f.ready(t)
	handled, err = f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.RawKV_RawLatestCommitTS_FullMethodName, request, &reply)
	require.False(t, handled, "full process readiness chooses the original public path before sending")
	require.NoError(t, err)
	_, err = pb.NewRawKVClient(conn).RawLatestCommitTS(ctx, request)
	require.NoError(t, err)
	require.EqualValues(t, 1, f.private.Load())
	require.EqualValues(t, 1, f.ordinary.Load())
}

func TestBootstrapNetworkKeepsPrepareControlTypedAfterDataReady(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()
	inspect := func() {
		t.Helper()
		var reply pb.PrepareEvidenceStateResponse
		request := &pb.PrepareEvidenceStateRequest{CapabilityOnly: true}
		handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address,
			pb.Internal_GetPrepareEvidenceState_FullMethodName, request, &reply)
		require.True(t, handled)
		if errors.Is(err, peersession.ErrDenied) {
			// DataReady revokes the cached startup session. The retry must
			// open a new typed session for the new admission generation.
			handled, err = f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address,
				pb.Internal_GetPrepareEvidenceState_FullMethodName, request, &reply)
			require.True(t, handled)
		}
		require.NoError(t, err)
		require.True(t, reply.GetSupported())
	}
	inspect()
	f.ready(t)
	inspect()
	for _, payload := range [][]byte{kv.EncodePrepareEvidenceFence(42), kv.EncodePrepareEvidenceSeal(), kv.EncodePrepareEvidenceRelease(42)} {
		var reply pb.ForwardAdminProposalResponse
		handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address,
			pb.Internal_ForwardAdminProposal_FullMethodName, &pb.ForwardAdminProposalRequest{Payload: payload}, &reply)
		require.True(t, handled)
		require.NoError(t, err)
		require.Positive(t, reply.GetCommitIndex())
	}
	var reply pb.ForwardAdminProposalResponse
	handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.Internal_ForwardAdminProposal_FullMethodName,
		&pb.ForwardAdminProposalRequest{Payload: kv.EncodePrepareEvidenceSeal(), ForceEntry: true}, &reply)
	require.True(t, handled)
	require.Error(t, err, "rejected typed controls cannot fall back to the public lane")
	handled, err = f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.Internal_ForwardAdminProposal_FullMethodName,
		&pb.ForwardAdminProposalRequest{Payload: kv.EncodeWatermarkAdvance(42), ForceEntry: true}, &reply)
	require.False(t, handled, "ordinary watermark operations use the public lane")
	require.NoError(t, err)
	require.EqualValues(t, 5, f.private.Load())
	require.Zero(t, f.ordinary.Load())
}

func TestBootstrapNetworkTLSRejectsUnknownAndWrongSPKI(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, true)
	f.ready(t)
	_, err := f.cache.ConnFor("unprovisioned.test:1")
	require.ErrorIs(t, err, peersession.ErrDenied)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	conn, err := f.cache.ConnFor(f.address)
	require.NoError(t, err)
	_, err = pb.NewRawKVClient(conn).RawLatestCommitTS(ctx, &pb.RawLatestCommitTSRequest{GroupId: bootstrapNetworkTestGroup}, grpc.WaitForReady(false))
	require.Error(t, err, "a CA-valid wrong SPKI must not authenticate for the configured address")
	require.Zero(t, f.service.calls.Load())
}

func TestBootstrapNetworkPrivateFailureNeverFallsBack(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	f.sender.StartupToken = "wrong-dedicated-credential"
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()
	var reply pb.RawLatestCommitTSResponse
	handled, err := f.network.Startup(ctx, bootstrapNetworkTestGroup, f.address, pb.RawKV_RawLatestCommitTS_FullMethodName,
		&pb.RawLatestCommitTSRequest{GroupId: bootstrapNetworkTestGroup}, &reply)
	require.True(t, handled)
	require.Error(t, err)
	require.Zero(t, f.ordinary.Load())
	require.Zero(t, f.service.calls.Load())
}

func TestBootstrapNetworkOrdinaryCallsConcurrentAndCloseJoins(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	f.ready(t)
	entered := make(chan struct{}, 2)
	f.service.action = func(ctx context.Context) error {
		entered <- struct{}{}
		<-ctx.Done()
		return errors.WithStack(ctx.Err())
	}
	ctx, cancel := bootstrapNetworkCallContext(t)
	defer cancel()
	conn, err := f.cache.ConnFor(f.address)
	require.NoError(t, err)
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := pb.NewRawKVClient(conn).RawLatestCommitTS(ctx, &pb.RawLatestCommitTSRequest{GroupId: bootstrapNetworkTestGroup})
			results <- err
		}()
	}
	for range 2 {
		awaitBootstrapGateResult(t, ctx, entered, "ordinary calls were serialized")
	}
	f.network.Close()
	for range 2 {
		require.Error(t, awaitBootstrapGateResult(t, ctx, results, "network Close did not join ordinary call"))
	}
	_, err = f.cache.ConnFor(f.address)
	require.Error(t, err)
	f.network.Close()
}

func TestBootstrapNetworkMissingInstallationFailsClosed(t *testing.T) {
	t.Parallel()
	cache := clusterbootstrap.NewBootstrapRuntimeConnCache([]*clusterbootstrap.GroupRuntime{{GroupRuntime: &noderuntime.GroupRuntime{}, BootstrapDomain: &clusterbootstrap.BootstrapDomain{}}})
	t.Cleanup(func() { require.NoError(t, cache.Close()) })
	_, err := cache.ConnFor("127.0.0.1:1")
	require.ErrorContains(t, err, "network was not installed")
}

func TestBootstrapNetworkSuccessThenRevocationIsUnknown(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	interceptor := f.network.Unary(f.address)
	err := interceptor(t.Context(), pb.RawKV_RawLatestCommitTS_FullMethodName, nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			f.network.Control.Cancel()
			return nil
		})
	require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
}

type bootstrapNetworkTestStream struct {
	grpc.ClientStream
	ctx context.Context
}

func (s bootstrapNetworkTestStream) Context() context.Context { return s.ctx }

func TestBootstrapNetworkCloseCancelsAndJoinsOrdinaryStream(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	stream, err := f.network.Stream(f.address)(t.Context(), &grpc.StreamDesc{}, nil, "ordinary-stream",
		func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
			return bootstrapNetworkTestStream{ctx: ctx}, nil
		})
	require.NoError(t, err)
	closed := make(chan struct{})
	go func() { f.network.Close(); close(closed) }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	awaitBootstrapGateResult(t, ctx, closed, "network Close did not join ordinary stream cancellation")
	require.Error(t, stream.Context().Err())
}

func TestBootstrapNetworkPrepareControlInheritsAllocatorBeforeDataReady(t *testing.T) {
	t.Parallel()
	f := newBootstrapNetworkFixture(t, false)
	a := f.sender.Admission
	require.False(t, f.network.DataReady())
	parent, finishParent, err := a.Enter(t.Context(), raftadmission.Allocator, bootstrapNetworkTestGroup)
	require.NoError(t, err)
	child, finishChild, err := f.sender.OperationAdmission(parent, bootstrapNetworkTestGroup, kv.AdmissionControl)
	require.NoError(t, err)
	payload := kv.EncodePrepareEvidenceSeal()
	bound, err := a.BindProposal(child, bootstrapNetworkTestGroup, payload)
	require.NoError(t, err)
	require.NoError(t, a.WithNative(bound, bootstrapNetworkTestGroup, func(scope raftengine.NativeScope) error {
		return scope.Check(bound, raftengine.NativeRequest{Operation: raftengine.NativeProposal, PayloadDigest: sha256.Sum256(payload)})
	}))
	require.NoError(t, finishChild(nil))
	require.NoError(t, finishParent(nil))
}

func TestBootstrapRuntimeMigrationHistoryProbeUsesPeerSession(t *testing.T) {
	f := newBootstrapNetworkFixture(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticket, err := f.receiver.Admission.Ticket(bootstrapNetworkTestGroup)
	require.NoError(t, err)
	require.NoError(t, f.receiver.Admission.MarkCatalogLoaded(ticket))
	const token = "test-migration-token"
	var wrongIndex atomic.Bool
	f.service.historyProbe = func(ctx context.Context, req *pb.ProbeMigrationStateRequest) (*pb.ProbeMigrationStateResponse, error) {
		receipt := peersession.CapturedReceipt(ctx)
		if receipt == nil || receipt.Message().From != 2 || receipt.Message().To != 1 {
			return nil, status.Error(codes.PermissionDenied, "typed history session required")
		}
		if auth := metadata.ValueFromIncomingContext(ctx, "authorization"); len(auth) != 1 || auth[0] != "Bearer "+token {
			return nil, status.Error(codes.PermissionDenied, "migration authorization missing")
		}
		hold, digest, err := kv.MigrationV4HistoryProbe(req, bootstrapNetworkTestGroup)
		if err != nil || receipt.Message().Declaration != digest {
			return nil, status.Error(codes.InvalidArgument, "history declaration mismatch")
		}
		index := hold.PrepareIndex
		if wrongIndex.Load() {
			index++
		}
		return &pb.ProbeMigrationStateResponse{Ready: true, MvccHistoryReplica: 1,
			AppliedConfigurationIndex: hold.ConfigurationIndex, MvccHistoryPrepareIndex: index}, nil
	}
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: bootstrapNetworkTestGroup, JobID: 7, Generation: 1},
		ConfigurationIndex: 1, PrepareIndex: 4, Start: []byte("m")}
	raw, err := json.Marshal(hold)
	require.NoError(t, err)
	req := &pb.ProbeMigrationStateRequest{JobId: hold.Source.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD, MvccHistoryHold: raw}

	ordinary, err := f.cache.ConnFor(f.address)
	require.NoError(t, err)
	_, err = pb.NewInternalClient(ordinary).ProbeMigrationState(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	got, err := f.network.Control.ProbeMigrationHistory(ctx, bootstrapNetworkTestGroup, f.address, token, req)
	require.NoError(t, err)
	require.Equal(t, hold.PrepareIndex, got.GetMvccHistoryPrepareIndex())
	wrongIndex.Store(true)
	_, err = f.network.Control.ProbeMigrationHistory(ctx, bootstrapNetworkTestGroup, f.address, token, req)
	require.ErrorIs(t, err, peersession.ErrDenied)
}

type versionCASProbeTestServer struct {
	pb.UnimplementedRaftAdminServer
	service *bootstrapGateService
}

func (s versionCASProbeTestServer) Status(ctx context.Context, _ *pb.RaftAdminStatusRequest) (*pb.RaftAdminStatusResponse, error) {
	if err := s.service.run(ctx); err != nil {
		return nil, err
	}
	return &pb.RaftAdminStatusResponse{Term: 1, ConfigurationIndex: 1, SupportsFixedGroupCas: true, SupportsScopedCas: true}, nil
}

func TestVersionCASStatusProofExpiresWithProtectedSession(t *testing.T) {
	f := newBootstrapNetworkFixture(t, false)
	f.ready(t)
	conn, err := f.cache.ConnFor(f.address)
	require.NoError(t, err)
	public, err := pb.NewRaftAdminClient(conn).Status(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer ordinary-test-auth"), &pb.RaftAdminStatusRequest{})
	require.NoError(t, err)
	require.True(t, public.GetSupportsScopedCas())
	f.service.action = func(ctx context.Context) error {
		require.NotNil(t, peersession.CapturedReceipt(ctx))
		return nil
	}
	reply, done, err := f.network.Control.ProbeVersionCASStatus(t.Context(), bootstrapNetworkTestGroup, f.address, 1)
	require.NoError(t, err)
	require.True(t, reply.GetSupportsScopedCas())
	require.NotNil(t, done)
	proof := raftengine.VersionCASProof{Term: reply.GetTerm(), ConfigurationIndex: reply.GetConfigurationIndex(), PeerSessions: []<-chan struct{}{done}}
	require.True(t, proof.PeerSessionsCurrent())

	_, _, err = f.network.Control.ProbeVersionCASStatus(t.Context(), bootstrapNetworkTestGroup, f.address, 2)
	require.ErrorIs(t, err, peersession.ErrDenied)
	f.sender.Owners[bootstrapNetworkTestGroup].SuspendGroup(bootstrapNetworkTestGroup)
	require.False(t, proof.PeerSessionsCurrent())
}
