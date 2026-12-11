package etcd

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/bootjp/elastickv/store/storetest"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type inflightMember struct {
	*transportTestNode
	store   store.MVCCStore
	routes  *distribution.Engine
	arbiter *raftadmission.Arbiter
}

type inflightCluster struct {
	members []*inflightMember
}

func TestSyncInflightCatalogRecovery(t *testing.T) {
	for _, damage := range []string{"missing-version", "missing-routes", "equal-version-invalid-order"} {
		t.Run(damage, func(t *testing.T) {
			var damaged atomic.Pointer[inflightMember]
			type recoveryResult struct {
				term  uint64
				stage peersession.Stage
				err   error
			}
			recovered := make(chan recoveryResult, 1)
			cluster := newInflightCluster(t, 0, func(e *Engine) {
				recoverMember := e.recoveredAdmission
				e.recoveredAdmission = func(state RecoveredState) error {
					err := recoverMember(state)
					if m := damaged.Load(); m != nil && m.peer.NodeID == e.nodeID {
						select {
						case recovered <- recoveryResult{state.HardState().GetTerm(), m.arbiter.Stage(1), err}:
						default:
						}
					}
					return err
				}
			})
			a, b, c := cluster.voters(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, cluster.writer(t, a)(ctx, 0, []byte("warm")))
			requireInflightReplicated(t, a, b, c, a.engine.AppliedIndex())
			require.Equal(t, peersession.DataReady, b.arbiter.Stage(1))
			require.EqualValues(t, 1, b.routes.Version())
			before, err := b.arbiter.Ticket(1)
			require.NoError(t, err)
			// Model damage to just B's committed MVCC image. In the malformed
			// case the version is unchanged and both records decode separately.
			ts := b.store.LastCommitTS()
			switch damage {
			case "missing-version":
				require.NoError(t, b.store.DeleteAt(ctx, distribution.CatalogVersionKey(), ts+1))
			case "missing-routes":
				require.NoError(t, b.store.DeleteAt(ctx, distribution.CatalogRouteKey(1), ts+1))
			default:
				raw, err := distribution.EncodeRouteDescriptor(distribution.RouteDescriptor{RouteID: 2, GroupID: 1})
				require.NoError(t, err)
				require.NoError(t, b.store.PutAt(ctx, distribution.CatalogRouteKey(2), raw, ts+1, 0))
			}
			term := b.engine.Status().Term
			damaged.Store(b)
			transferInflightLeadership(t, ctx, a, c)
			result := testutil.Recv(t, recovered, 5*time.Second, "B did not recover after transfer")
			require.Greater(t, result.term, term)
			after, ticketErr := b.arbiter.Ticket(1)
			require.NoError(t, ticketErr)
			require.NotEqual(t, before, after)
			require.NotEqual(t, peersession.DataReady, result.stage, "damaged local catalog reopened DataReady")
			if damage == "equal-version-invalid-order" {
				require.ErrorIs(t, result.err, distribution.ErrEngineSnapshotRouteOrder)
			} else {
				require.ErrorContains(t, result.err, "committed catalog is uninitialized")
			}
			require.ErrorIs(t, b.engine.Close(), result.err)
			b.engine = nil // Already joined and checked the expected terminal error.
		})
	}
}

func transferInflightLeadership(t *testing.T, ctx context.Context, from, to *inflightMember) {
	t.Helper()
	owned, op, err := from.arbiter.Begin(ctx, raftadmission.Control)
	require.NoError(t, err)
	err = from.engine.TransferLeadershipToServer(owned, to.peer.ID, to.peer.Address)
	op.CancelAndJoin()
	if err != nil && !errors.Is(err, context.Canceled) {
		require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	}
}

// Bootstrap a known three-voter FSM snapshot. On *each* recovery the native
// owner checks the durable prefix, then the callback reads its applied policy
// and publishes a new generation. The schedule never publishes authority.
func inflightRecovery(t *testing.T, member *inflightMember, owner *peersession.Owner, policy raftbootstrap.PolicyRecord, peers []Peer) (*WALIdentity, func(RecoveredState) error) {
	t.Helper()
	st := member.store
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	key, err := kv.BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	// Construct each restored index-1 image in one Pebble entry batch.
	plan, err := distribution.NewCatalogStore(st).BuildBootstrapPlanAt(t.Context(), 1, []distribution.Route{{GroupID: 1}})
	require.NoError(t, err)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		if err := st.ApplyMutationsRaftAt(ctx, plan.Mutations, plan.ReadKeys, 1, 2, 1); err != nil {
			return err
		}
		return metadata.StageRaftControlMetadata(ctx, key, raw)
	}))
	files := raftbootstrap.NewStore(t.TempDir())
	floor := raftbootstrap.Floor{ActivationIndex: 1, Generation: 1}
	seed := policy.Configuration
	seed.Index = 0
	intent := raftbootstrap.Intent{Identity: policy.Identity, BaselineKind: raftbootstrap.Seed, Baseline: seed, Minimum: policy.Minimum, Floor: floor}
	require.NoError(t, files.Publish(intent, raftbootstrap.Evidence{Identity: &policy.Identity, BaselineDigest: &policy.BaselineDigest, RaftState: raftbootstrap.Intact,
		Policy: &raftbootstrap.Policy{Identity: policy.Identity, BaselineDigest: policy.BaselineDigest, Minimum: policy.Minimum, Floor: floor}}))
	expected := WALIdentity{Identity: policy.Identity, NodeID: member.peer.NodeID, BaselineDigest: policy.BaselineDigest}
	a := member.arbiter
	return &expected, func(state RecoveredState) error {
		if actual, ok := state.Identity(); !ok || actual != expected || state.ConfigurationIndex() != 1 {
			return ErrWALIdentity
		}
		if err := validateConfState(*state.ConfState(), peers); err != nil {
			return err
		}
		ticket, err := a.Ticket(1)
		if err != nil {
			return err
		}
		applied, err := kv.LoadAppliedBootstrapPolicy(context.Background(), st, expected.Identity, state.AppliedIndex())
		if err != nil {
			return err
		}
		group, err := owner.RecoverPolicyProjection(files, 1, applied, raftbootstrap.Intact)
		if err != nil {
			return err
		}
		return member.publishInflightRecovery(owner, ticket, applied, group)
	}
}

func (m *inflightMember) publishInflightRecovery(owner *peersession.Owner, ticket raftadmission.RecoveryTicket, policy raftbootstrap.PolicyRecord, group peersession.Group) error {
	a := m.arbiter
	publish := func(stage peersession.Stage, generation uint64) (func(), error) {
		group.Stage, group.Generation = stage, generation
		return owner.UpdateGroupProjection(group)
	}
	if err := a.PublishRecoveryWith(ticket, policy, raftadmission.RegistrationNotConfigured, publish); err != nil {
		return err
	}
	ticket, err := a.Ticket(1)
	if err != nil {
		return err
	}
	// Mirror loadProtectedRuntimeCatalog. ApplySnapshot skips equal versions,
	// so independently validate the committed local image in every generation.
	snapshot, err := distribution.NewCatalogStore(m.store).Snapshot(context.Background())
	if err != nil {
		return err
	}
	if snapshot.Version == 0 || len(snapshot.Routes) == 0 {
		return errors.New("committed catalog is uninitialized")
	}
	if _, err := distribution.RoutesFromCatalogSnapshot(snapshot); err != nil {
		return err
	}
	if err := m.routes.ApplySnapshot(snapshot); err != nil {
		return err
	}
	if err := a.MarkCatalogLoaded(ticket); err != nil {
		return err
	}
	return a.PublishStage(1, publish)
}

func newInflightCluster(t *testing.T, size uint64, install func(*Engine), serverOptions ...grpc.ServerOption) *inflightCluster {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	c := &inflightCluster{}
	roots := x509.NewCertPool()
	certs := make([]tls.Certificate, len(nodes))
	ids := map[uint64]peersession.Node{}
	var provisions []peersession.Provision
	policy := raftbootstrap.PolicyRecord{Version: raftbootstrap.PolicyVersion, Identity: raftbootstrap.Identity{Cluster: raftbootstrap.UUID{1}, Group: 1},
		Configuration: raftbootstrap.Configuration{Index: 1}, Minimum: raftbootstrap.Versions{Entry: 1, Session: 1, Snapshot: 1}, ActivationIndex: 1, Generation: 1, LastConfigurationIndex: 1}
	for i, n := range nodes {
		cert, leaf := queueCertificate(t, int64(i+1))
		certs[i] = cert
		roots.AddCert(leaf)
		id := n.peer.NodeID
		local := peersession.Node{Cluster: policy.Identity.Cluster, Member: id, Address: n.peer.Address, Key: sha256.Sum256(leaf.RawSubjectPublicKeyInfo)}
		ids[id] = local
		provisions = append(provisions, peersession.Provision{Node: local, Groups: []uint64{1}})
		policy.Configuration.State.Voters = append(policy.Configuration.State.Voters, id)
		policy.Configuration.Members = append(policy.Configuration.Members, raftbootstrap.Member{ID: id, Address: local.Address, PublicKeyDigest: local.Key})
	}
	var err error
	seed := policy.Configuration
	seed.Index = 0
	policy.BaselineDigest, err = raftbootstrap.ConfigurationDigest(seed)
	require.NoError(t, err)
	for i, n := range nodes {
		m := &inflightMember{transportTestNode: n, store: storetest.NewPebble(t), routes: distribution.NewEngine()}
		c.members = append(c.members, m)
		machine := kv.NewKvFSMWithHLC(m.store, kv.NewHLC(), kv.WithRouteHistory(kv.WrapDistributionEngine(m.routes), 1))
		classifier, ok := machine.(raftengine.AppendBatchClassifier)
		require.True(t, ok)
		m.arbiter, err = raftadmission.New(raftadmission.Config{Cluster: policy.Identity.Cluster, DefaultGroup: 1, Groups: []uint64{1},
			ValidatePayload: func(kind raftadmission.Kind, group uint64, payload []byte) error {
				if kind != raftadmission.Data || group != 1 {
					return raftadmission.ErrClosed
				}
				return validateInflightFrame(classifier, payload)
			}})
		require.NoError(t, err)
		t.Cleanup(m.arbiter.Close)
		owner, err := peersession.NewOwner(peersession.Config{Local: ids[n.peer.NodeID], Versions: policy.Minimum, Provisioned: provisions,
			MethodFactory: func(o *peersession.Owner) ([]peersession.Method, error) { return PeerSessionMethodsForOwner(1, o), nil }})
		require.NoError(t, err)
		t.Cleanup(owner.Close)
		options, err := owner.ServerOptions(&tls.Config{Certificates: []tls.Certificate{certs[i]}, ClientCAs: roots, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13})
		require.NoError(t, err)
		n.transport = NewGRPCTransport(peers)
		// A unary Send returns after protected enqueue. A stream Send can
		// return after writing to the transport, before server admission.
		n.transport.SetSendStreamEnabled(false)
		require.NoError(t, n.transport.ConfigurePeerSessions(owner, 1, &tls.Config{Certificates: []tls.Certificate{certs[i]}, RootCAs: roots, ServerName: "peer.test", MinVersion: tls.VersionTLS13}, ids))
		n.server = grpc.NewServer(append(options, serverOptions...)...)
		owner.Register(n.server)
		n.transport.Register(n.server)
		go func() { _ = n.server.Serve(n.lis) }()
		t.Cleanup(func() { cleanupTransportTestNodes(t, []*transportTestNode{n}) })
		identity, recovery := inflightRecovery(t, m, owner, policy, peers)
		cfg := OpenConfig{NodeID: n.peer.NodeID, LocalID: n.peer.ID, LocalAddress: n.peer.Address, DataDir: n.dir, Bootstrap: true, Peers: peers,
			StateMachine: machine, MaxSizePerMsg: size, Transport: n.transport, GroupID: 1, NativeIdentity: identity, NativeAdmission: m.arbiter,
			RecoveredAdmission: recovery, AdmissionChanged: func() { owner.SuspendGroup(1) }}
		n.engine = openInflightMember(t, cfg, install)
	}
	return c
}

func validateInflightFrame(classifier raftengine.AppendBatchClassifier, payload []byte) error {
	if classifier.IsAppendBatchPayload(payload) {
		return nil
	}
	// Only the large-entry configuration test needs the single-request
	// fallback. Its legal frame is larger than the classifier's byte limit.
	if len(payload) <= 8<<20 || payload[0] != 0 {
		return raftadmission.ErrClosed
	}
	var request pb.Request
	if err := proto.Unmarshal(payload[1:], &request); err != nil {
		return err
	}
	if !request.IsTxn || request.Ts == 0 || len(request.Mutations) != 2 || len(request.ReadKeys) != 1 {
		return raftadmission.ErrClosed
	}
	return nil
}

// Like the native snapshot fixture, install the per-engine gates before
// initTransport starts any worker and before the owner goroutine starts.
func openInflightMember(t *testing.T, cfg OpenConfig, install func(*Engine)) *Engine {
	t.Helper()
	p, err := prepareOpenState(cfg)
	require.NoError(t, err)
	raw, applied, rawApplied, err := recoveredRawNodeForOpen(p)
	require.NoError(t, err)
	peerMap := make(map[uint64]Peer)
	for _, peer := range p.peers {
		peerMap[peer.NodeID] = peer
	}
	capacity := inboundQueueCapacity(len(peerMap), p.cfg.MaxInflightMsg)
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{groupID: cfg.GroupID, nodeID: cfg.NodeID, localID: cfg.LocalID, localAddress: cfg.LocalAddress, dataDir: cfg.DataDir,
		fsmSnapDir: filepath.Join(cfg.DataDir, fsmSnapDirName), storage: p.disk.Storage, rawNode: raw, persist: p.disk.Persist, fsm: cfg.StateMachine,
		recoveredIdentity: p.disk.VerifiedIdentity, recoveredAdmission: cfg.RecoveredAdmission, admissionChanged: cfg.AdmissionChanged, nativeAdmission: cfg.NativeAdmission,
		peers: peerMap, transport: cfg.Transport, tickInterval: p.cfg.TickInterval, electionTick: p.cfg.ElectionTick, raftCutoverIndex: orInertCutover(nil),
		voterCount: len(peerMap), config: configurationFromConfState(peerMap, confStateValue(p.disk.LocalSnap.GetMetadata().GetConfState())), applied: applied,
		proposeCh: make(chan proposalRequest), readCh: make(chan readRequest), adminCh: make(chan adminRequest),
		stepCh: make(chan raftpb.Message, capacity), protectedStepCh: make(chan protectedStep, capacity-1), protectedPriorityStepCh: make(chan protectedStep, priorityStepQueueCapacity),
		priorityStepCh: make(chan raftpb.Message, priorityStepQueueCapacity), dispatchReportCh: make(chan dispatchReport, capacity),
		closeCh: make(chan struct{}), doneCh: make(chan struct{}), startedCh: make(chan struct{}), leaderReady: make(chan struct{}),
		pendingProposals: map[uint64]proposalRequest{}, pendingConfigs: map[uint64]adminRequest{}, pendingReads: map[uint64]readRequest{},
		dispatchCtx: ctx, dispatchCancel: cancel, snapshotEvery: defaultSnapshotEvery}
	e.appliedIndex.Store(applied)
	e.configIndex.Store(maxAppliedIndex(p.disk.LocalSnap))
	require.NoError(t, e.recoverOpenConfiguration(p, rawApplied))
	e.nativeConfigurationIndex = e.currentConfigIndex()
	install(e)
	e.initTransport(p.cfg)
	e.initSnapshotWorker()
	e.refreshStatus()
	go e.run()
	require.NoError(t, waitForOpenSignal(t.Context(), e, e.startedCh))
	return e
}

func (c *inflightCluster) voters(t *testing.T) (a, b, d *inflightMember) {
	t.Helper()
	require.Eventually(t, func() bool {
		for i, m := range c.members {
			if m.engine.State() == raftengine.StateLeader && m.arbiter.Stage(1) == peersession.DataReady {
				a, b, d = m, c.members[(i+1)%3], c.members[(i+2)%3]
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)
	return
}

func (c *inflightCluster) writer(t *testing.T, a *inflightMember) func(context.Context, int, []byte) error {
	t.Helper()
	proxy := kv.NewLeaderProxyWithEngine(a.engine)
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	groups := map[uint64]*kv.ShardGroup{1: {Engine: a.engine, Txn: proxy, Store: a.store}}
	coord := kv.NewShardedCoordinator(a.routes, groups, 1, kv.NewHLC(), kv.NewShardStore(a.routes, groups))
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	return func(parent context.Context, i int, value []byte) error {
		ctx, op, err := a.arbiter.Begin(parent, raftadmission.Data)
		if err != nil {
			return err
		}
		defer op.CancelAndJoin()
		ts := uint64(10 + i*2)
		_, err = coord.Dispatch(ctx, &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: ts, CommitTS: ts + 1, ReadKeys: [][]byte{[]byte("key")},
			ObservedRouteVersion: kv.EncodeObservedRouteVersion(1), Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte("key"), Value: value}}})
		return err
	}
}
