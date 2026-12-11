package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"io"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type rosterSnapshotFSM struct {
	recoveryProofFSM
	applied uint64
}

func (f *rosterSnapshotFSM) LastAppliedIndex() (uint64, bool, error) {
	return f.applied, f.applied != 0, nil
}
func (f *rosterSnapshotFSM) SetDurableAppliedIndex(i uint64) error { f.applied = i; return nil }

func persistProtectedRosterFixture(t *testing.T, peers []Peer, identity *WALIdentity) string {
	t.Helper()
	dir := t.TempDir()
	local := peers[0]
	cfg := OpenConfig{
		DataDir: dir, LocalID: local.ID, LocalAddress: local.Address, NodeID: local.NodeID,
		Peers: peers, NativeIdentity: identity, NativeAdmission: fixtureNativeAdmission{}, GroupID: 1,
		Bootstrap: true, StateMachine: &rosterSnapshotFSM{},
	}
	boot, err := prepareOpenState(cfg)
	require.NoError(t, err)
	e := &Engine{
		groupID: cfg.GroupID, dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName),
		persist: boot.disk.Persist, storage: boot.disk.Storage, recoveredIdentity: boot.disk.VerifiedIdentity,
		nodeID: local.NodeID, localID: local.ID, localAddress: local.Address, peers: map[uint64]Peer{},
	}
	defer func() { require.NoError(t, e.persist.Close()) }()
	for _, p := range peers {
		e.peers[p.NodeID] = p
	}
	voters := []uint64{local.NodeID, peers[2].NodeID}
	slices.Sort(voters)
	fsm := &rosterSnapshotFSM{}
	require.NoError(t, fsm.RecordAppliedNamespaceConfiguration(10, voters))
	image, err := fsm.Snapshot()
	require.NoError(t, err)
	var data bytes.Buffer
	_, err = image.WriteTo(&data)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	snap := raftTestSnapshot(10, 2, voters, data.Bytes())
	state := testHardState(2, 10)
	selected, err := e.receivedInstallPeers(snap.Metadata.ConfState)
	require.NoError(t, err)
	payload, err := pinReceivedPayload(e.fsmSnapDir, &snap)
	require.NoError(t, err)
	defer payload.close()
	record, wal, err := e.prepareReceivedRecord(&snap, &state, payload, selected)
	require.NoError(t, err)
	require.NoError(t, e.persistReceivedCut(record, wal, &snap, &state))
	return dir
}

type rosterSessions struct {
	nodes      map[uint64]peersession.Node
	certs      map[uint64]tls.Certificate
	roots      *x509.CertPool
	provisions []peersession.Provision
	group      peersession.Group
}

func newRosterSessions(t *testing.T, peers []Peer) *rosterSessions {
	t.Helper()
	s := &rosterSessions{nodes: map[uint64]peersession.Node{}, certs: map[uint64]tls.Certificate{}, roots: x509.NewCertPool(),
		group: peersession.Group{ID: 1, Generation: 1, Minimum: raftbootstrap.Versions{Entry: 1, Session: 1, Snapshot: 1}, Stage: peersession.IdentityReady, State: peersession.Intact, Pending: peersession.PendingClear, MarkerReady: true, Floor: raftbootstrap.Floor{ActivationIndex: 1, Generation: 1}, Configuration: raftbootstrap.Configuration{Index: 10}}}
	for i, p := range peers {
		cert, leaf := queueCertificate(t, int64(i+1))
		n := peersession.Node{Cluster: raftbootstrap.UUID{1}, Member: p.NodeID, Address: p.Address, Key: sha256.Sum256(leaf.RawSubjectPublicKeyInfo)}
		s.nodes[p.NodeID], s.certs[p.NodeID] = n, cert
		s.roots.AddCert(leaf)
		s.provisions = append(s.provisions, peersession.Provision{Node: n, Groups: []uint64{1}})
		if i != 1 {
			s.group.Configuration.State.Voters = append(s.group.Configuration.State.Voters, p.NodeID)
			s.group.Configuration.Members = append(s.group.Configuration.Members, raftbootstrap.Member{ID: n.Member, Address: n.Address, PublicKeyDigest: n.Key})
		}
	}
	slices.Sort(s.group.Configuration.State.Voters)
	return s
}

func (s *rosterSessions) configure(t *testing.T, p Peer, tr *GRPCTransport) (*peersession.Owner, []grpc.ServerOption) {
	t.Helper()
	owner, err := peersession.NewOwner(peersession.Config{Local: s.nodes[p.NodeID], Versions: s.group.Minimum, Provisioned: s.provisions,
		MethodFactory: func(o *peersession.Owner) ([]peersession.Method, error) { return PeerSessionMethodsForOwner(1, o), nil }})
	require.NoError(t, err)
	t.Cleanup(owner.Close)
	tlsConfig := &tls.Config{Certificates: []tls.Certificate{s.certs[p.NodeID]}, RootCAs: s.roots, ServerName: "peer.test", MinVersion: tls.VersionTLS13}
	require.NoError(t, tr.ConfigurePeerSessions(owner, 1, tlsConfig, s.nodes))
	tr.SetSendStreamEnabled(false)
	opts, err := owner.ServerOptions(&tls.Config{Certificates: tlsConfig.Certificates, ClientCAs: s.roots, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13})
	require.NoError(t, err)
	return owner, opts
}

func TestFinalizationFactoryProtectedSelectedRosterRoundTrip(t *testing.T) {
	smallReceivedWAL(t)
	nodes, peers := newTransportTestNodes(t, 3)
	for i := range peers {
		peers[i].NodeID = DeriveNodeID(peers[i].ID)
		t.Cleanup(func() { _ = nodes[i].lis.Close() })
	}
	identity := identityFixture()
	identity.NodeID, identity.Identity.Group = peers[0].NodeID, 1
	dir := persistProtectedRosterFixture(t, peers, identity)
	sessions := newRosterSessions(t, peers)
	factory := NewFactory(FactoryConfig{TickInterval: time.Hour, BootstrapStartup: func(_ raftengine.FactoryConfig, tr *GRPCTransport) (*BootstrapStartup, error) {
		_, err := tr.peerFor(peers[1].NodeID)
		require.NoError(t, err, "transport starts with predecessor inventory")
		owner, opts := sessions.configure(t, peers[0], tr)
		return &BootstrapStartup{NativeAdmission: fixtureNativeAdmission{}, NativeIdentity: identity, ServerOptions: opts, Register: owner.Register, Close: func() {}, PublicReady: func() bool { return true },
			AdmissionChanged: func() { owner.SuspendGroup(1) }, ValidateReceivedSnapshot: func([]Peer, SnapshotCut, io.Reader) error { return nil }, ValidateRecovered: func(RecoveredState) error { return nil },
			RecoveredAdmission: func(state RecoveredState) error {
				if !slices.Equal(state.ConfState().GetVoters(), sessions.group.Configuration.State.Voters) {
					return peersession.ErrDenied
				}
				group := sessions.group
				if previous, ok := owner.GroupProjection(group.ID); ok {
					group.Generation = previous.Generation + 1
				}
				return owner.UpdateGroup(group)
			}}, nil
	}})
	result, err := factory.Create(raftengine.FactoryConfig{GroupID: 1, LocalID: peers[0].ID, LocalAddress: peers[0].Address, DataDir: dir, StateMachine: &rosterSnapshotFSM{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, result.Engine.Close()); require.NoError(t, result.Close()) })
	server := grpc.NewServer(result.ServerOptions...)
	result.RegisterTransport(server)
	go func() { _ = server.Serve(nodes[0].lis) }()
	t.Cleanup(server.Stop)
	selected := NewGRPCTransport(peers)
	t.Cleanup(func() { require.NoError(t, selected.Close()) })
	owner, opts := sessions.configure(t, peers[2], selected)
	require.NoError(t, owner.UpdateGroup(sessions.group))
	peerServer := grpc.NewServer(opts...)
	owner.Register(peerServer)
	selected.Register(peerServer)
	replies := make(chan *raftpb.Message, 1)
	selected.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
		receipt := peersession.CapturedReceipt(ctx)
		if receipt == nil {
			return peersession.ErrDenied
		}
		return receipt.WithAdmission(ctx, func() error { replies <- proto.CloneOf(&msg); return nil })
	})
	go func() { _ = peerServer.Serve(nodes[2].lis) }()
	t.Cleanup(peerServer.Stop)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(peers[2].NodeID), To: proto.Uint64(peers[0].NodeID), Term: proto.Uint64(2), Commit: proto.Uint64(10)}
	// Installing the first leader revokes the startup session. Its unary RPC
	// may lose its acknowledgment even though the new session carries the reply.
	msg.Context = []byte("install leader")
	if err := selected.Dispatch(ctx, msg); err != nil {
		require.Contains(t, []codes.Code{codes.Unavailable, codes.Canceled}, status.Code(err))
	}
	first := testutil.Recv(t, replies, 5*time.Second, "heartbeat installing leader")
	require.Equal(t, msg.Context, first.Context)
	msg.Context = []byte("fresh round")
	require.NoError(t, selected.Dispatch(ctx, msg))
	got := testutil.Recv(t, replies, 5*time.Second, "protected heartbeat response")
	require.Equal(t, raftpb.MsgHeartbeatResp, got.GetType())
	require.Equal(t, msg.Context, got.Context)
	require.Equal(t, peers[0].NodeID, got.GetFrom())
	e, ok := result.Engine.(*Engine)
	require.True(t, ok)
	_, err = e.transport.peerFor(peers[1].NodeID)
	require.Error(t, err)
}
