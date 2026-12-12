package clusterbootstrap

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"math/big"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestControlReadyBeforeReceivedSnapshotHandoff(t *testing.T) {
	for _, abort := range []bool{false, true} {
		t.Run(map[bool]string{false: "publish", true: "abort"}[abort], func(t *testing.T) {
			ctx := t.Context()
			st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
			require.NoError(t, err)
			defer st.Close()
			catalog := distribution.NewCatalogStore(st)
			_, err = catalog.Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}})
			require.NoError(t, err)
			fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC())
			snap, err := fsm.Snapshot()
			require.NoError(t, err)
			var image bytes.Buffer
			_, err = snap.WriteTo(&image)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			owner, err := testutil.RequireType[raftengine.PendingSnapshotTailRestorer](t, fsm).RestorePendingRaftSnapshotGenerationTail(
				&image, 2, 2, []byte("selected"), func(raftengine.StateMachine) error { return nil }, func() error { return nil })
			require.NoError(t, err)
			defer owner.Abort()
			domain := controlReadySnapshotDomain(t)
			runtimes := []*GroupRuntime{{BootstrapDomain: domain, GroupRuntime: &noderuntime.GroupRuntime{
				Spec: noderuntime.GroupSpec{ID: 1}, Store: st, PublicReady: func() bool { return domain.Admission.Stage(1) == peersession.DataReady },
			}}}
			engine := distribution.NewEngine()
			engine.UpdateRoute(nil, nil, 1)
			_, err = protectedCatalogReadTimestamp(st, catalog)
			require.ErrorIs(t, err, store.ErrSnapshotPublicationPending, "a read cannot carry a fenced timestamp past handoff")
			require.NoError(t, ReconcileBootstrapReadiness(ctx, domain, runtimes, catalog, engine))
			require.Equal(t, peersession.ControlReady, domain.Admission.Stage(1))
			if abort {
				require.NoError(t, owner.Abort())
				require.Error(t, ReconcileBootstrapReadiness(ctx, domain, runtimes, catalog, engine))
				require.Equal(t, peersession.ControlReady, domain.Admission.Stage(1))
				return
			}
			owner.Publish()
			require.NoError(t, ReconcileBootstrapReadiness(ctx, domain, runtimes, catalog, engine))
			require.Equal(t, peersession.DataReady, domain.Admission.Stage(1))
		})
	}
}

func controlReadySnapshotDomain(t *testing.T) *BootstrapDomain {
	t.Helper()
	config, intent, _ := bootstrapStartupFixture()
	d, err := NewBootstrapDomain(intent.Identity.Cluster, []noderuntime.GroupSpec{{ID: 1}}, noderuntime.BootstrapEncryptionRequest{})
	require.NoError(t, err)
	t.Cleanup(d.Admission.Close)
	require.NoError(t, d.Admission.WithNative(t.Context(), 1, func(scope raftengine.NativeScope) error {
		scope.Observe(raftengine.NativeState{Term: 1, Role: raftengine.StateLeader, LeaderID: config.Local.Member, ConfigurationIndex: 1})
		return nil
	}))
	intent.Baseline.Index = 1
	digest, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	require.NoError(t, err)
	ticket, err := d.Admission.Ticket(1)
	require.NoError(t, err)
	require.NoError(t, d.Admission.PublishRecovery(ticket, raftbootstrap.PolicyRecord{
		Version: raftbootstrap.PolicyVersion, Identity: intent.Identity, BaselineDigest: digest, Minimum: intent.Minimum,
		ActivationIndex: 1, Generation: 1, LastConfigurationIndex: 1, Configuration: intent.Baseline,
	}, 1, raftadmission.RegistrationNotConfigured))
	require.Equal(t, peersession.ControlReady, d.Admission.Stage(1))
	return d
}

func TestProtectedReceivedCutover(t *testing.T) {
	config, intent, cfg := bootstrapStartupFixture()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	config.Local.Key = sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	config.Provisions[0].Node = config.Local
	config.ServerTLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: x509.NewCertPool()}
	config.ClientTLS = config.ServerTLS.Clone()
	intent.Floor = raftbootstrap.Floor{ActivationIndex: 2, Generation: 1}
	intent.Baseline.Members[0].PublicKeyDigest = config.Local.Key
	envelope := &encryptionwiring.RaftEnvelopeRuntime{CutoverIndex: new(atomic.Uint64)}
	envelope.CutoverIndex.Store(12)
	domain := &BootstrapDomain{Owners: make(map[uint64]*peersession.Owner), Encryption: &bootstrapEncryptionDomain{wiring: encryptionwiring.WriteWiring{RaftEnvelope: envelope}}}
	cfg.DataDir = t.TempDir()
	peers := []etcd.Peer{{ID: cfg.LocalID, NodeID: config.Local.Member, Address: cfg.LocalAddress}}
	transport := etcd.NewGRPCTransport(peers)
	defer transport.Close()
	st := store.NewMVCCStore()
	defer st.Close()
	cfg.StateMachine = kv.NewBootstrapCheckpointFSM(st, nil, nil, nil, kv.WithRaftBootstrapIdentity(intent.Identity.Cluster, intent.Identity.Group))
	startup, err := newBootstrapStartupForGroup(config, raftbootstrap.NewStore(cfg.DataDir), intent, st, nil, domain)(cfg, transport)
	require.NoError(t, err)
	defer startup.Close()
	for _, cut := range []uint64{0, 12, 11, 13} {
		header := binary.BigEndian.AppendUint16([]byte("EKVTHLC2"), 16)
		header = binary.BigEndian.AppendUint64(header, 0)
		header = binary.BigEndian.AppendUint64(header, cut)
		err := startup.ValidateReceivedSnapshot(peers, etcd.SnapshotCut{Index: 12, Term: 2}, bytes.NewReader(append(header, []byte("EKVPBBL1")...)))
		if cut != 0 && cut != 12 {
			require.ErrorIs(t, err, encryption.ErrEnvelopeCutoverDivergence)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestLegacyMigrationCommitBoundary(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marker uint64
	}{{"equal", 7}, {"ahead", 8}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const address = "localhost:18001"
			node := etcd.DeriveNodeID("local")
			var encoded = binary.BigEndian.AppendUint32([]byte("EKVR"), 1)
			for _, msg := range []proto.Message{&raftpb.HardState{Commit: proto.Uint64(7), Term: proto.Uint64(2)}, &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(7), Term: proto.Uint64(2), ConfState: &raftpb.ConfState{Voters: []uint64{node}}}}} {
				raw, err := proto.Marshal(msg)
				require.NoError(t, err)
				encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(raw)))
				encoded = append(encoded, raw...)
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, "etcd-raft-state.bin"), binary.BigEndian.AppendUint32(encoded, 0), 0600))
			st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			writer, ok := st.(raftengine.AppliedIndexWriter)
			require.True(t, ok)
			require.NoError(t, writer.SetDurableAppliedIndex(tc.marker))
			require.NoError(t, st.Close())
			cfg := raftengine.FactoryConfig{DataDir: dir, LocalID: "local", LocalAddress: address, GroupID: 1, Peers: []raftengine.Server{{ID: "local", Address: address}}}
			open, err := PrepareGroupOpen(cfg, nil, "")
			require.NoError(t, err)
			defer open.Close()
			err = open.LockStore(dir, 1)
			if err == nil {
				st, openStoreErr := open.Store.Open()
				require.NoError(t, openStoreErr)
				defer st.Close()
				tracker := kv.NewActiveTimestampTracker()
				defer tracker.Close()
				sm := kv.NewKvFSMWithHLCAndTracker(st, nil, tracker)
				engine, openErr := etcd.Open(t.Context(), etcd.OpenConfig{DataDir: dir, LocalID: "local", LocalAddress: address, NodeID: node, GroupID: 1, Peers: []etcd.Peer{{ID: "local", NodeID: node, Address: address}}, ReceivedSnapshotOpen: open.Native, StateMachine: sm})
				err = openErr
				if engine != nil {
					defer engine.Close()
				}
			}
			if tc.marker > 7 {
				require.ErrorContains(t, err, "exceeds recovered commit 7")
				require.NoDirExists(t, filepath.Join(dir, "wal"))
			} else {
				require.NoError(t, err)
			}
		})
	}
}
