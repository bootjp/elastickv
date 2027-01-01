package etcd

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/bits"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type quorumLabReplica struct {
	Peer                     Peer
	Control, Data, Provision string
	PublicKey                ed25519.PublicKey
	Binding                  mvccWALRecoveryBinding
}

type quorumLabConfig struct {
	Replicas       []quorumLabReplica
	Index          int
	PrivateKey     ed25519.PrivateKey
	Roster         string
	SyncMode       string
	SnapshotCount  string
	MaxInflightMsg int
}

type quorumLabStatus struct {
	raftengine.Status
	Stalled             uint64
	ReplaysDuringStall  uint64
	ReceiptsDuringStall uint64
	QuorumWriteEnabled  bool
}

const quorumLabConfigEnv = "ELASTICKV_TEST_QUORUM_WRITE_REPLICA"

func TestWALV2QuorumWriteReplica(t *testing.T) {
	path := os.Getenv(quorumLabConfigEnv)
	if path == "" {
		t.Skip("replica subprocess")
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var cfg quorumLabConfig
	require.NoError(t, json.Unmarshal(raw, &cfg))
	local := cfg.Replicas[cfg.Index]
	peers := make([]raftengine.Server, 0, len(cfg.Replicas))
	keys := make(map[uint64][]byte, len(cfg.Replicas))
	peerBits := make(map[uint64]uint32, len(cfg.Replicas))
	for i, replica := range cfg.Replicas {
		peers = append(peers, raftengine.Server{ID: replica.Peer.ID, Address: replica.Peer.Address, Suffrage: SuffrageVoter})
		keys[replica.Peer.NodeID] = replica.PublicKey
		peerBits[replica.Peer.NodeID] = 1 << i
	}
	owner, err := AcquireRaftDirectoryOwnership(local.Data)
	require.NoError(t, err)
	recovery, err := OpenMVCCRecovery(local.Data, local.Provision, local.Binding.Group, local.Peer.NodeID, owner)
	require.NoError(t, err)
	recovery.journal.experimentalV2 = true
	st, err := store.NewPebbleStore(filepath.Join(local.Data, "fsm.db"))
	require.NoError(t, err)
	clock := kv.NewHLC()
	fsm := kv.NewKvFSMWithHLC(st, clock,
		kv.WithRouteHistory(nil, local.Binding.Group),
		kv.WithAuthenticatedMVCCActivationReplay(recovery.AuthorizeReplay),
		kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
			return recovery.VerifyStartup(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
		}),
	)
	auth, err := NewMVCCPeerAuthentication(local.Binding.Group, local.Binding.Lineage, local.Peer.NodeID, cfg.PrivateKey, keys)
	require.NoError(t, err)
	roster, err := LoadQuorumWriteRoster(cfg.Roster)
	require.NoError(t, err)
	wire := &quorumLabWire{peerBits: peerBits, auth: auth, pins: roster.groups[local.Binding.Group]}
	wire.enabled.Store(true)
	factory := NewFactory(FactoryConfig{
		SharedGRPCListener: true, AsyncMVCCStorage: true, QuorumWriteRoster: roster,
		testBeforeStorageAppend: wire.beforeAppend, TickInterval: 30 * time.Millisecond, ElectionTick: 15,
		MaxInflightMsg: cfg.MaxInflightMsg,
	}).WithDirectoryOwnership(owner).WithMVCCPeerAuthentication(auth).WithMVCCRecovery(recovery)
	result, err := factory.Create(raftengine.FactoryConfig{
		GroupID: local.Binding.Group, LocalID: local.Peer.ID, LocalAddress: local.Peer.Address,
		DataDir: local.Data, Peers: peers, StateMachine: fsm,
	})
	require.NoError(t, err)
	e, ok := result.Engine.(*Engine)
	require.True(t, ok)
	wire.status = e.Status
	rpcs := grpc.NewServer(grpc.UnaryInterceptor(wire.intercept))
	result.RegisterTransport(rpcs)
	lis, err := net.Listen("tcp", local.Peer.Address)
	require.NoError(t, err)
	coord := kv.NewCoordinatorWithEngine(kv.NewTransactionWithProposer(e), e, kv.WithHLC(clock))
	service := adapter.NewGRPCServer(st, coord)
	pb.RegisterTransactionalKVServer(rpcs, service)
	pb.RegisterRawKVServer(rpcs, service)
	go func() { _ = rpcs.Serve(lis) }()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(quorumLabStatus{
			Status: e.Status(), Stalled: wire.stalled.Load(), ReplaysDuringStall: wire.replaysDuringStall.Load(),
			ReceiptsDuringStall: uint64(bits.OnesCount32(wire.heldReceiptPeers.Load())), QuorumWriteEnabled: e.storagePipeline.quorumWrites.link != nil,
		})
	})
	mux.HandleFunc("POST /warm", func(w http.ResponseWriter, r *http.Request) {
		if err := coord.ProposeHLCLease(r.Context(), time.Now().Add(60*time.Second).UnixMilli()); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
		}
	})
	mux.HandleFunc("POST /stop-and-report-quorum-write", func(w http.ResponseWriter, _ *http.Request) {
		if err := e.Close(); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		_ = json.NewEncoder(w).Encode(e.storagePipeline.quorumWrites.suspended)
	})
	mux.HandleFunc("POST /transfer", func(w http.ResponseWriter, r *http.Request) {
		target, err := strconv.Atoi(r.URL.Query().Get("target"))
		if err != nil || target < 0 || target >= len(cfg.Replicas) {
			http.Error(w, "invalid transfer target", http.StatusBadRequest)
			return
		}
		peer := cfg.Replicas[target].Peer
		if err := e.TransferLeadershipToServer(r.Context(), peer.ID, peer.Address); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
		}
	})
	mux.HandleFunc("POST /mode", func(w http.ResponseWriter, r *http.Request) {
		wire.enabled.Store(r.URL.Query().Get("fast") == "true")
	})
	mux.HandleFunc("POST /suppress", func(w http.ResponseWriter, r *http.Request) {
		peer, err := strconv.ParseUint(r.URL.Query().Get("peer"), 10, 64)
		if err != nil {
			http.Error(w, "invalid peer", http.StatusBadRequest)
			return
		}
		wire.suppressed.Store(peer)
	})
	mux.HandleFunc("POST /replay-next", func(w http.ResponseWriter, r *http.Request) {
		wire.replay.Store(true)
	})
	wire.registerAppendControl(mux)
	control := &http.Server{Addr: local.Control, Handler: mux, ReadHeaderTimeout: time.Second}
	require.NoError(t, control.ListenAndServe())
}

type quorumLabWire struct {
	peerBits           map[uint64]uint32
	auth               *MVCCPeerAuthentication
	pins               map[uint64]mvccWALRecoveryBinding
	status             func() raftengine.Status
	heldEntry          atomic.Pointer[quorumLabHeldEntry]
	heldReceiptPeers   atomic.Uint32
	delay              atomic.Int64
	hold               atomic.Pointer[quorumLabWALHold]
	stalled            atomic.Uint64
	enabled, replay    atomic.Bool
	suppressed         atomic.Uint64
	replaysDuringStall atomic.Uint64
}

func (wire *quorumLabWire) intercept(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	offer, ok := request.(*pb.EtcdRaftOfferQuorumWriteReceiptRequest)
	if !ok || info.FullMethod != pb.EtcdRaft_OfferQuorumWriteReceipt_FullMethodName {
		return handler(ctx, request)
	}
	receipt, ok := decodeQuorumWriteStatement(offer.GetStatement())
	if !ok {
		return handler(ctx, request)
	}
	wire.observeHeldReceipt(receipt, offer)
	if !wire.enabled.Load() || wire.suppressed.Load() == receipt.Peer {
		return nil, status.Error(codes.Unavailable, "lab suppressed receipt")
	}
	response, err := handler(ctx, request)
	if err == nil {
		wire.replayReceipt(ctx, offer, handler, receipt.Index)
	}
	return response, err
}

type quorumLabHeldEntry struct {
	index, term uint64
	digest      [32]byte
}

func (wire *quorumLabWire) observeHeldReceipt(receipt quorumWriteReceipt, offer *pb.EtcdRaftOfferQuorumWriteReceiptRequest) {
	held := wire.heldEntry.Load()
	if held == nil || receipt.Index != held.index || receipt.Term != held.term || receipt.Digest != held.digest {
		return
	}
	in := quorumWriteIngress{auth: wire.auth, voters: wire.pins}
	if !in.matches(receipt) || receipt.Configuration != wire.status().ConfigurationIndex {
		return
	}
	if ed25519.Verify(wire.auth.peers[receipt.Peer], offer.GetStatement(), offer.GetSignature()) {
		wire.heldReceiptPeers.Or(wire.peerBits[receipt.Peer])
	}
}

func (wire *quorumLabWire) replayReceipt(ctx context.Context, offer *pb.EtcdRaftOfferQuorumWriteReceiptRequest, handler grpc.UnaryHandler, index uint64) {
	if wire.stalled.Load() != index || !wire.replay.Swap(false) {
		return
	}
	if _, err := handler(ctx, offer); err == nil && wire.stalled.Load() == index {
		wire.replaysDuringStall.Add(1)
	}
}

// A hold has no timer so the parent can verify the acknowledgement and the
// durable boundary before letting the disk worker proceed.
type quorumLabWALHold struct {
	release chan struct{}
}

func (wire *quorumLabWire) registerAppendControl(mux *http.ServeMux) {
	mux.HandleFunc("POST /delay", func(w http.ResponseWriter, r *http.Request) {
		ms, err := strconv.ParseInt(r.URL.Query().Get("ms"), 10, 64)
		if err != nil || ms < 0 || ms > 5000 {
			http.Error(w, "invalid delay", http.StatusBadRequest)
			return
		}
		wire.delay.Store(ms)
	})
	mux.HandleFunc("POST /hold-append", func(w http.ResponseWriter, r *http.Request) {
		if !wire.hold.CompareAndSwap(nil, &quorumLabWALHold{release: make(chan struct{})}) {
			http.Error(w, "WAL append hold already armed", http.StatusConflict)
		}
	})
	mux.HandleFunc("POST /release-append", func(w http.ResponseWriter, r *http.Request) {
		hold := wire.hold.Swap(nil)
		if hold == nil {
			http.Error(w, "no WAL append hold", http.StatusConflict)
			return
		}
		close(hold.release)
	})
}

func (wire *quorumLabWire) beforeAppend(entries []*raftpb.Entry) {
	for _, entry := range entries {
		if _, _, ok := decodeProposalEnvelope(entry.GetData()); !ok {
			continue
		}
		wire.pauseAppend(entry)
		return
	}
}

func (wire *quorumLabWire) pauseAppend(entry *raftpb.Entry) {
	index := entry.GetIndex()
	if hold := wire.hold.Load(); hold != nil {
		wire.heldReceiptPeers.Store(0)
		wire.heldEntry.Store(&quorumLabHeldEntry{index: index, term: entry.GetTerm(), digest: sha256.Sum256(entry.GetData())})
		wire.stalled.Store(index)
		<-hold.release
		wire.stalled.Store(0)
		wire.heldEntry.Store(nil)
		return
	}
	if pause := wire.delay.Swap(0); pause > 0 {
		wire.stalled.Store(index)
		time.Sleep(time.Duration(pause) * time.Millisecond)
		wire.stalled.Store(0)
	}
}

type quorumLab struct {
	t        *testing.T
	cfg      quorumLabConfig
	children map[int]*exec.Cmd
	keys     []ed25519.PrivateKey
	client   *http.Client
}

func newQuorumWriteLab(t *testing.T) *quorumLab {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, quorumWriteVoterCount)
	for i := range peers {
		peers[i].NodeID = DeriveNodeID(peers[i].ID)
		nodes[i].peer = peers[i]
	}
	c := newV2MVCCClusterWithPeers(t, 1, nodes, peers)
	c.withActivation = true
	c.open(true, store.MVCCActivation{}, [32]byte{})
	activation, _ := c.activate(waitForLeaderNode(t, c.nodes))
	c.waitForAllApplied(activation.Index)
	c.close()
	lab := &quorumLab{t: t, children: make(map[int]*exec.Cmd), client: &http.Client{Timeout: 4 * time.Second}}
	for i, node := range c.nodes {
		require.NoError(t, c.stores[i].Close())
		c.stores[i] = nil
		node.server.Stop()
		require.NoError(t, node.transport.Close())
		owner, err := AcquireRaftDirectoryOwnership(node.dir)
		require.NoError(t, err)
		provision := t.TempDir()
		activationEntry := raftengine.AppliedEntryIdentity{Index: activation.Index, Term: activation.Term, Digest: activation.EntryDigest}
		require.NoError(t, ProvisionMVCCRecovery(t.Context(), node.dir, provision, owner,
			c.groupID, node.peer.NodeID, activation.Lineage, activationEntry, MVCCRecoveryEncryption{}))
		recovery, err := OpenMVCCRecovery(node.dir, provision, c.groupID, node.peer.NodeID, owner)
		require.NoError(t, err)
		require.NoError(t, owner.Close())
		control, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		address := control.Addr().String()
		require.NoError(t, control.Close())
		pub, private, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		lab.keys = append(lab.keys, private)
		lab.cfg.Replicas = append(lab.cfg.Replicas, quorumLabReplica{
			Peer: node.peer, Control: address, Data: node.dir, Provision: provision,
			PublicKey: pub, Binding: recovery.journal.certificate.binding,
		})
	}
	voters := make(map[uint64]string, len(lab.cfg.Replicas))
	for _, replica := range lab.cfg.Replicas {
		voters[replica.Peer.NodeID] = hex.EncodeToString(replica.Binding.Generation[:])
	}
	lineage := lab.cfg.Replicas[0].Binding.Lineage
	roster, err := json.Marshal(map[uint64]map[string]any{
		c.groupID: {"lineage": hex.EncodeToString(lineage[:]), "voters": voters},
	})
	require.NoError(t, err)
	lab.cfg.Roster = filepath.Join(t.TempDir(), "quorum-roster.json")
	require.NoError(t, os.WriteFile(lab.cfg.Roster, roster, 0600))
	t.Cleanup(func() {
		for i := range lab.children {
			lab.kill(i)
		}
	})
	return lab
}

func (l *quorumLab) start(i int) {
	l.t.Helper()
	cfg := l.cfg
	cfg.Index = i
	cfg.PrivateKey = l.keys[i]
	if cfg.SyncMode == "" {
		cfg.SyncMode = "sync"
	}
	body, err := json.Marshal(cfg)
	require.NoError(l.t, err)
	dir := l.t.TempDir()
	path := filepath.Join(dir, "replica.json")
	require.NoError(l.t, os.WriteFile(path, body, 0600))
	executable, err := os.Executable()
	require.NoError(l.t, err)
	cmd := exec.Command(executable, "-test.run=^TestWALV2QuorumWriteReplica$", "-test.v")
	cmd.Env = append(os.Environ(), quorumLabConfigEnv+"="+path, "ELASTICKV_FSM_SYNC_MODE="+cfg.SyncMode,
		snapshotEveryEnvVar+"="+cfg.SnapshotCount)
	logPath := filepath.Join(dir, "replica.log")
	log, err := os.Create(logPath)
	require.NoError(l.t, err)
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(l.t, cmd.Start())
	require.NoError(l.t, log.Close())
	l.children[i] = cmd
	l.t.Cleanup(func() {
		if l.t.Failed() {
			output, _ := os.ReadFile(logPath)
			l.t.Logf("replica %d log:\n%s", i+1, output)
		}
	})
}

func (l *quorumLab) kill(i int) {
	l.t.Helper()
	process := l.children[i]
	require.NoError(l.t, process.Process.Kill())
	err := process.Wait()
	require.Error(l.t, err)
	delete(l.children, i)
}

func (l *quorumLab) admin(i int, method, path string, target any) error {
	url := "http://" + l.cfg.Replicas[i].Control + path
	req, err := http.NewRequestWithContext(l.t.Context(), method, url, nil)
	if err != nil {
		return err
	}
	res, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("%s: %s %s", path, res.Status, body)
	}
	if target != nil {
		return json.NewDecoder(res.Body).Decode(target)
	}
	return nil
}

func (l *quorumLab) status(i int) (quorumLabStatus, error) {
	var current quorumLabStatus
	err := l.admin(i, http.MethodGet, "/status", &current)
	return current, err
}

func (l *quorumLab) requireStatus(i int) quorumLabStatus {
	l.t.Helper()
	current, err := l.status(i)
	require.NoError(l.t, err, "node %d status", i+1)
	return current
}

func TestQuorumLabStatusRejectsHTTPFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "sample unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	lab := &quorumLab{
		t: t, client: server.Client(),
		cfg: quorumLabConfig{Replicas: []quorumLabReplica{{Control: server.Listener.Addr().String()}}},
	}
	_, err := lab.status(0)
	require.ErrorContains(t, err, "503 Service Unavailable")
}

func (l *quorumLab) waitLeader() int {
	l.t.Helper()
	found := -1
	require.Eventually(l.t, func() bool {
		for i := range l.children {
			if s, err := l.status(i); err == nil && s.State == raftengine.StateLeader && s.Term > 0 &&
				s.CommitIndex > 0 && s.AppliedIndex == s.CommitIndex {
				found = i
				return true
			}
		}
		return false
	}, 12*time.Second, 40*time.Millisecond)
	return found
}

func (l *quorumLab) dial(i int) *grpc.ClientConn {
	l.t.Helper()
	conn, err := grpc.NewClient(l.cfg.Replicas[i].Peer.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(l.t, err)
	l.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (l *quorumLab) waitApply(index uint64) {
	l.t.Helper()
	require.Eventually(l.t, func() bool {
		for node := range l.children {
			if current, err := l.status(node); err != nil || current.AppliedIndex < index {
				return false
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)
}

func (l *quorumLab) journal(i int) mvccWALRecoveryReceipt {
	l.t.Helper()
	var out mvccWALRecoveryReceipt
	require.NoError(l.t, readMVCCWALJournalRecord(l.cfg.Replicas[i].Data, mvccWALCommitFile, &out), "node %d", i)
	require.Equal(l.t, mvccWALV2, out.Version)
	return out
}

func (l *quorumLab) requireHeldAppend(node int, index uint64) {
	l.t.Helper()
	require.Eventually(l.t, func() bool {
		current, err := l.status(node)
		return err == nil && current.Stalled == index
	}, 3*time.Second, 25*time.Millisecond, "node %d must hold the acknowledged entry", node+1)
	require.Less(l.t, l.requireStatus(node).AppliedIndex, index)
	require.Less(l.t, l.journal(node).Boundary.Last, index)
}

const quorumLabEarlyReplyTimeout = 8 * time.Second

func TestMVCCWALV2QuorumWrite(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires native WAL observer overlay")
	}
	lab := newQuorumWriteLab(t)
	for i := range lab.cfg.Replicas {
		lab.start(i)
	}
	leader := lab.waitLeader()
	require.NoError(t, lab.admin(leader, http.MethodPost, "/warm", nil))
	lab.waitApply(lab.requireStatus(leader).CommitIndex)
	conn := lab.dial(leader)
	tx := pb.NewTransactionalKVClient(conn)
	raw := pb.NewRawKVClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	checkQuorumWriteLatencies(t, lab, leader, ctx, tx, raw)

	follower := (leader + 1) % 3
	beforeReplays := lab.requireStatus(leader).ReplaysDuringStall
	require.NoError(t, lab.admin(leader, http.MethodPost, fmt.Sprintf("/suppress?peer=%d", lab.cfg.Replicas[follower].Peer.NodeID), nil))
	require.NoError(t, lab.admin(leader, http.MethodPost, "/replay-next", nil))
	require.NoError(t, lab.admin(leader, http.MethodPost, "/delay?ms=1250", nil))
	start := time.Now()
	oneWitness, err := tx.Put(ctx, &pb.PutRequest{Key: []byte("lab-one-witness-replayed"), Value: []byte("fallback")})
	require.NoError(t, err)
	require.True(t, oneWitness.GetSuccess())
	require.Equal(t, beforeReplays+1, lab.requireStatus(leader).ReplaysDuringStall,
		"both copies must reach the leader before its WAL append")
	require.GreaterOrEqual(t, lab.journal(leader).Boundary.Last, oneWitness.GetCommitIndex())
	t.Logf("duplicate receipt with other sender suppressed elapsed=%v index=%d", time.Since(start), oneWitness.GetCommitIndex())
	lab.waitApply(oneWitness.GetCommitIndex())
	require.NoError(t, lab.admin(leader, http.MethodPost, "/suppress?peer=0", nil))

	require.NoError(t, lab.children[follower].Process.Signal(syscall.SIGSTOP))
	require.NoError(t, lab.admin(leader, http.MethodPost, "/delay?ms=420", nil))
	start = time.Now()
	fallback, err := tx.Put(ctx, &pb.PutRequest{Key: []byte("lab-fallback"), Value: []byte("fallback")})
	require.NoError(t, err)
	require.True(t, fallback.GetSuccess())
	local := lab.journal(leader).Boundary.Last
	require.GreaterOrEqual(t, local, fallback.GetCommitIndex())
	t.Logf("follower stopped elapsed=%v index=%d leader_wal=%d", time.Since(start), fallback.GetCommitIndex(), local)
	require.NoError(t, lab.children[follower].Process.Signal(syscall.SIGCONT))
	lab.waitApply(fallback.GetCommitIndex())

	key := []byte("lab-crash")
	require.NoError(t, lab.admin(leader, http.MethodPost, "/hold-append", nil))
	oldTerm := lab.requireStatus(leader).Term
	start = time.Now()
	writeCtx, stopWrite := context.WithTimeout(ctx, quorumLabEarlyReplyTimeout)
	defer stopWrite()
	reply, err := tx.Put(writeCtx, &pb.PutRequest{Key: key, Value: []byte("survives")})
	require.NoError(t, err)
	require.True(t, reply.GetSuccess())
	ack, ackLatency := reply.GetCommitIndex(), time.Since(start)
	lab.requireHeldAppend(leader, ack)
	// A post-ack Get must wait for the leader's real MVCC apply.
	readCtx, stopRead := context.WithTimeout(ctx, 120*time.Millisecond)
	_, err = tx.Get(readCtx, &pb.GetRequest{Key: key})
	stopRead()
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	lab.kill(leader)
	require.Less(t, lab.journal(leader).Boundary.Last, ack)
	t.Logf("leader killed after success: node=%d term=%d index=%d latency=%v", leader+1, oldTerm, ack, ackLatency)

	newLeader := lab.waitLeader()
	require.NotEqual(t, leader, newLeader)
	require.Greater(t, lab.requireStatus(newLeader).Term, oldTerm)
	get := func(leader int) {
		resp, err := pb.NewTransactionalKVClient(lab.dial(leader)).Get(ctx, &pb.GetRequest{Key: key})
		require.NoError(t, err)
		require.Equal(t, "survives", string(resp.GetValue()))
	}
	get(newLeader)
	lab.start(leader)
	lab.waitApply(ack)
	for i := range lab.cfg.Replicas {
		lab.kill(i)
	}
	for i := range lab.cfg.Replicas {
		lab.start(i)
	}
	newLeader = lab.waitLeader()
	get(newLeader)
	lab.waitApply(ack)
	t.Logf("recovered acknowledged value after election and restart of all three replicas, index=%d", ack)

	testQuorumWriteNosyncLeader(t, lab, ctx, newLeader)
}

func testQuorumWriteNosyncLeader(t *testing.T, lab *quorumLab, ctx context.Context, current int) {
	t.Helper()
	target := (current + 1) % 3
	lab.kill(target)
	lab.cfg.SyncMode = "nosync"
	lab.start(target)
	lab.cfg.SyncMode = "sync"
	lab.waitApply(lab.requireStatus(current).CommitIndex)
	require.False(t, lab.requireStatus(target).QuorumWriteEnabled)
	transferQuorumLabLeadership(t, lab, current, target)
	checkQuorumWriteFallbackWithOffers(t, lab, ctx, target)
	t.Log("nosync leader used ordinary completion despite receipt offers from both sync followers")
}

func transferQuorumLabLeadership(t *testing.T, lab *quorumLab, current, target int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return lab.admin(current, http.MethodPost, fmt.Sprintf("/transfer?target=%d", target), nil) == nil
	}, 5*time.Second, 100*time.Millisecond)
	require.Equal(t, target, lab.waitLeader())
	require.NoError(t, lab.admin(target, http.MethodPost, "/warm", nil))
	lab.waitApply(lab.requireStatus(target).CommitIndex)
}

func checkQuorumWriteFallbackWithOffers(t *testing.T, lab *quorumLab, ctx context.Context, target int) {
	t.Helper()
	require.NoError(t, lab.admin(target, http.MethodPost, "/hold-append", nil))
	tx := pb.NewTransactionalKVClient(lab.dial(target))
	type writeResult struct {
		response *pb.PutResponse
		err      error
	}
	result := make(chan writeResult, 1)
	go func() {
		reply, err := tx.Put(ctx, &pb.PutRequest{Key: []byte("lab-fallback-with-offers"), Value: []byte("ordinary")})
		result <- writeResult{response: reply, err: err}
	}()
	require.Eventually(t, func() bool {
		status := lab.requireStatus(target)
		return status.Stalled > 0 && status.ReceiptsDuringStall >= 2
	}, 5*time.Second, 10*time.Millisecond, "both sync followers must offer a receipt while the local WAL is held")
	require.Empty(t, result, "leader must wait for its normal apply")
	require.NoError(t, lab.admin(target, http.MethodPost, "/release-append", nil))
	done := <-result
	require.NoError(t, done.err)
	require.True(t, done.response.GetSuccess())
	require.GreaterOrEqual(t, lab.journal(target).Boundary.Last, done.response.GetCommitIndex())
	lab.waitApply(done.response.GetCommitIndex())
}

func TestMVCCWALV2QuorumWriteAfterSnapshotExchange(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires native WAL observer overlay")
	}
	lab := newQuorumWriteLab(t)
	lab.cfg.SnapshotCount = "8"
	// A single outstanding append cannot carry the compacted interval to the
	// returning voter. Restarting the process also discards its gRPC buffers.
	lab.cfg.MaxInflightMsg = 1
	for i := range lab.cfg.Replicas {
		lab.start(i)
	}
	leader := lab.waitLeader()
	require.NoError(t, lab.admin(leader, http.MethodPost, "/warm", nil))
	lab.waitApply(lab.requireStatus(leader).CommitIndex)
	target := (leader + 1) % 3
	require.True(t, lab.requireStatus(target).QuorumWriteEnabled)
	before := lab.journal(target)
	lab.kill(target)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	tx := pb.NewTransactionalKVClient(lab.dial(leader))
	for i := range 24 {
		reply, err := tx.Put(ctx, &pb.PutRequest{Key: []byte(fmt.Sprintf("snapshot-gap-%d", i)), Value: []byte("checkpoint")})
		require.NoError(t, err)
		require.True(t, reply.GetSuccess())
	}
	require.Eventually(t, func() bool {
		return lab.journal(leader).Boundary.SnapshotIndex > before.Boundary.Last+1
	}, 10*time.Second, 40*time.Millisecond)
	lab.start(target)
	require.Eventually(t, func() bool {
		state, err := lab.status(target)
		return err == nil && state.QuorumWriteEnabled
	}, 12*time.Second, 40*time.Millisecond, "restarted voter must open its configured receipt link")
	require.Eventually(t, func() bool {
		var installed mvccWALRecoveryReceipt
		err := readMVCCWALJournalRecord(lab.cfg.Replicas[target].Data, mvccWALCommitFile, &installed)
		return err == nil && installed.Binding.Generation != before.Binding.Generation
	}, 15*time.Second, 50*time.Millisecond, "the stopped voter must replace its WAL through a received snapshot")
	lab.waitApply(lab.requireStatus(leader).CommitIndex)
	transferQuorumLabLeadership(t, lab, leader, target)
	require.True(t, lab.requireStatus(target).QuorumWriteEnabled, "the old link is retained for apply audits and read fences")
	require.NoError(t, lab.admin(target, http.MethodPost, "/delay?ms=420", nil))
	last := lab.journal(target).Boundary.Last
	client := pb.NewTransactionalKVClient(lab.dial(target))
	key := []byte("post-snapshot-fallback")
	reply, err := client.Put(ctx, &pb.PutRequest{Key: key, Value: []byte("ordinary")})
	require.NoError(t, err)
	require.True(t, reply.GetSuccess())
	require.Greater(t, reply.GetCommitIndex(), last)
	require.GreaterOrEqual(t, lab.journal(target).Boundary.Last, reply.GetCommitIndex())
	lab.waitApply(reply.GetCommitIndex())
	value, err := client.Get(ctx, &pb.GetRequest{Key: key})
	require.NoError(t, err)
	require.Equal(t, "ordinary", string(value.GetValue()))

	var suspended bool
	require.NoError(t, lab.admin(target, http.MethodPost, "/stop-and-report-quorum-write", &suspended))
	require.True(t, suspended, "the true snapshot exchange must suspend the installed link")
	t.Log("leader with a replaced WAL generation used ordinary completion without changing membership")
}

func checkQuorumWriteLatencies(t *testing.T, lab *quorumLab, leader int, ctx context.Context,
	tx pb.TransactionalKVClient, raw pb.RawKVClient,
) {
	t.Helper()
	for _, delayMS := range []int{420, 0} {
		for _, method := range []string{"put", "delete", "raw-put", "raw-delete"} {
			for _, fast := range []bool{false, true} {
				checkQuorumWriteTrial(t, lab, leader, ctx, tx, raw, delayMS, method, fast)
			}
		}
	}
}

func checkQuorumWriteTrial(t *testing.T, lab *quorumLab, leader int, ctx context.Context,
	tx pb.TransactionalKVClient, raw pb.RawKVClient, delayMS int, method string, fast bool,
) {
	t.Helper()
	for i := range lab.children {
		require.NoError(t, lab.admin(i, http.MethodPost, fmt.Sprintf("/mode?fast=%t", fast), nil))
	}
	key := []byte(fmt.Sprintf("lab-%s-%t-%d", method, fast, delayMS))
	isDelete := method == "delete" || method == "raw-delete"
	if isDelete {
		seed, err := tx.Put(ctx, &pb.PutRequest{Key: key, Value: []byte("before")})
		require.NoError(t, err)
		lab.waitApply(seed.GetCommitIndex())
	}
	expectEarly := fast && delayMS != 0
	if expectEarly {
		require.NoError(t, lab.admin(leader, http.MethodPost, "/hold-append", nil))
	} else {
		require.NoError(t, lab.admin(leader, http.MethodPost, fmt.Sprintf("/delay?ms=%d", delayMS), nil))
	}
	writeCtx, cancel := context.WithTimeout(ctx, quorumLabEarlyReplyTimeout)
	defer cancel()
	start := time.Now()
	result, err := invokeQuorumLabWrite(writeCtx, tx, raw, method, key)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.True(t, result.GetSuccess())
	index := result.GetCommitIndex()
	local := lab.journal(leader).Boundary.Last
	t.Logf("method=%s fast=%t wal_held=%t elapsed=%v index=%d leader_wal=%d", method, fast, expectEarly, elapsed, index, local)
	lab.verifyWriteCompletion(leader, index, local, fast, expectEarly)
	lab.waitApply(index)
	actual, err := raw.RawGet(ctx, &pb.RawGetRequest{Key: key})
	require.NoError(t, err)
	if isDelete {
		require.False(t, actual.GetExists())
	} else {
		require.True(t, actual.GetExists())
		require.Equal(t, "after", string(actual.GetValue()))
	}
}

func (l *quorumLab) verifyWriteCompletion(leader int, index, local uint64, fast, expectEarly bool) {
	l.t.Helper()
	if expectEarly {
		l.requireHeldAppend(leader, index)
		for peer := range l.children {
			if peer != leader {
				require.GreaterOrEqual(l.t, l.journal(peer).Boundary.Commit, index)
			}
		}
		require.NoError(l.t, l.admin(leader, http.MethodPost, "/release-append", nil))
	} else if !fast {
		require.GreaterOrEqual(l.t, local, index)
	}
}

type quorumLabWriteResult interface {
	GetCommitIndex() uint64
	GetSuccess() bool
}

func invokeQuorumLabWrite(ctx context.Context, tx pb.TransactionalKVClient, raw pb.RawKVClient,
	method string, key []byte,
) (quorumLabWriteResult, error) {
	switch method {
	case "put":
		return tx.Put(ctx, &pb.PutRequest{Key: key, Value: []byte("after")})
	case "delete":
		return tx.Delete(ctx, &pb.DeleteRequest{Key: key})
	case "raw-put":
		return raw.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: []byte("after")})
	case "raw-delete":
		return raw.RawDelete(ctx, &pb.RawDeleteRequest{Key: key})
	default:
		return nil, fmt.Errorf("unknown quorum lab method: %q", method)
	}
}
