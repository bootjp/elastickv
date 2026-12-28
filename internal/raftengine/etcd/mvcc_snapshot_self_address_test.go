package etcd

import (
	"context"
	"crypto/sha256"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMVCCSnapshotSelfAddressUpdateAdvertisedAfterLeadershipTransfer(t *testing.T) {
	t.Run("sync", func(t *testing.T) { checkMVCCSnapshotSelfAddressUpdate(t, false) })
	t.Run("async", func(t *testing.T) { checkMVCCSnapshotSelfAddressUpdate(t, true) })
}

// B and C run Raft normally and use a fixed activated KV payload for checkpoints.
type snapshotSelfAddressSourceFSM struct {
	mvccSnapshotRouteTestFSM
	payload []byte
}

func (f *snapshotSelfAddressSourceFSM) Snapshot() (Snapshot, error) {
	return &testSnapshot{data: f.payload}, nil
}

func checkMVCCSnapshotSelfAddressUpdate(t *testing.T, async bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	nodes, peers := newTransportTestNodes(t, 3)
	for i, node := range nodes {
		peers[i].Suffrage = SuffrageVoter
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	dir := nodes[0].dir
	activation, initial := seedMVCCStartupReceipt(t, dir)
	t.Setenv(snapshotEveryEnvVar, "1")
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	f := newMVCCPromotionTestFixture(t)
	for _, auth := range f.auth[1:] {
		auth.group, auth.lineage = initial.Binding.Group, initial.Binding.Lineage
	}
	openA := func(journal *mvccWALJournal, address string) (*Engine, func()) {
		t.Helper()
		st, cfg := openMVCCSnapshotTarget(t, dir, owner, journal)
		cfg.LocalAddress, cfg.peerMVCCAuth, cfg.asyncMVCCStorage = address, f.auth[1], async
		cfg.Transport, cfg.factoryTransport = NewGRPCTransport(nil), true
		cfg.TickInterval = time.Minute
		e, err := Open(ctx, cfg)
		require.NoError(t, err)
		closeNode := sync.OnceFunc(func() {
			require.NoError(t, e.Close())
			require.NoError(t, st.Close())
		})
		t.Cleanup(closeNode)
		return e, closeNode
	}

	journal := mvccSnapshotCrashJournal(dir, initial)
	require.NoError(t, journal.initialize(ctx))
	a, closeA := openA(journal, peers[0].Address)
	term := a.Status().Term + 1
	base := makeMVCCInstallSnapshot(t, dir, activation, term)
	payload, err := openBaselineSnapshotPayload(dir, base)
	require.NoError(t, err)
	base.Data, err = io.ReadAll(payload)
	require.NoError(t, err)
	require.NoError(t, payload.Close())
	base.Metadata.ConfState.Voters = []uint64{1, 2, 3}
	proof := snapshotRoutesPromotionProof(t, f.auth[1], f.receipt, snapshotCrashIndex-2, snapshotCrashIndex-1)
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(1), Term: proto.Uint64(term), Snapshot: base}
	wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{
		Participation: mvccPeerParticipation{From: f.request.Participation}, Promotion: proof,
		Payload: sha256.Sum256(base.Data), SenderID: peers[2].ID, SenderAddress: peers[2].Address, SnapshotPeers: peers,
	})
	require.NoError(t, err)
	require.NoError(t, a.handleTransportMessage(ctx, wire))
	require.Eventually(t, func() bool { return a.AppliedIndex() == snapshotCrashIndex && !a.ReadinessState().Restoring }, 5*time.Second, 10*time.Millisecond)

	// Both endpoints serve capability probes while A is partitioned from Raft.
	var connected atomic.Bool
	partition := func(next MessageHandler) MessageHandler {
		return func(ctx context.Context, msg raftpb.Message) error {
			if !connected.Load() {
				return status.Error(codes.Unavailable, "test partition of voter A")
			}
			return next(ctx, msg)
		}
	}
	a.transport.SetHandler(partition(a.handleTransportMessage))
	a.transport.SetSnapshotPreflight(partition(a.preflightTransportSnapshot))
	oldServer := grpc.NewServer()
	a.transport.Register(oldServer)
	go func() { _ = oldServer.Serve(nodes[0].lis) }()
	t.Cleanup(oldServer.Stop)
	newAddress := serveSnapshotUpgradeRPC(t, a.transport.Register)

	b, c := openSnapshotSelfAddressSources(t, nodes[1:], peers, f, base)
	index, err := b.AddVoter(ctx, a.localID, newAddress, 0)
	require.NoError(t, err)
	// Commit another entry so the configuration entry is strictly behind the snapshot.
	result, err := b.Propose(ctx, []byte("checkpoint after the address update"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		first, err := b.storage.FirstIndex()
		return err == nil && first > result.CommitIndex
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, uint64(snapshotCrashIndex), a.AppliedIndex())
	checkpoint, err := b.storage.Snapshot()
	require.NoError(t, err)
	fence := snapshotAddressUpdates{1: {index: index, term: b.Status().Term}}
	updates, err := readSnapshotAddressUpdates(checkpoint.GetMetadata())
	require.NoError(t, err)
	require.Equal(t, fence, updates)

	// A signed roster is required and its fence is part of the signature.
	checkpoint = proto.CloneOf(checkpoint)
	checkpoint.Data = base.Data
	msg = raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(b.nodeID), To: proto.Uint64(1),
		Term: checkpoint.Metadata.Term, Snapshot: checkpoint}
	moved := append([]Peer(nil), peers...)
	moved[0].Address = newAddress
	wire, err = f.auth[b.nodeID].signFrame(msg, mvccPeerWireContext{
		Payload: sha256.Sum256(base.Data), SenderID: b.localID, SenderAddress: b.localAddress, SnapshotPeers: moved,
	})
	require.NoError(t, err)
	checkUntrustedSnapshotAddressUpdates(t, a, f.auth[b.nodeID], msg, &wire)

	connected.Store(true)
	require.Eventually(t, func() bool {
		return a.AppliedIndex() >= result.CommitIndex && !a.ReadinessState().Restoring || a.currentError() != nil
	}, 5*time.Second, 10*time.Millisecond, "A must catch up through the compacted checkpoint")
	require.NoError(t, a.currentError())
	installed, err := a.storage.Snapshot()
	require.NoError(t, err)
	require.Greater(t, snapshotIndex(installed), index)
	updates, err = readSnapshotAddressUpdates(installed.GetMetadata())
	require.NoError(t, err)
	require.Equal(t, fence, updates)

	oldServer.Stop()
	require.NoError(t, b.TransferLeadershipToServer(ctx, a.localID, newAddress))
	require.Eventually(t, func() bool {
		b.transport.mu.RLock()
		route := b.transport.verifiedRoutes[1]
		b.transport.mu.RUnlock()
		return route.term > fence[1].term && route.term == a.Status().Term && route.peer.Address != ""
	}, 5*time.Second, 10*time.Millisecond)
	route, err := b.transport.peerFor(1)
	require.NoError(t, err)
	require.Equal(t, newAddress, route.Address, "B must see A's signed advertisement at its new address")

	// With C offline, a fresh commit on A proves that B's ACK reached A-new.
	require.NoError(t, c.Close())
	command := &pb.RaftCommand{Requests: []*pb.Request{{Ts: 3,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("quorum after transfer")}},
	}}}
	data, err := proto.Marshal(command)
	require.NoError(t, err)
	proposalCtx, cancelProposal := context.WithTimeout(ctx, 3*time.Second)
	defer cancelProposal()
	committed, err := proposeAfterStorageAdmission(proposalCtx, a, data)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return b.AppliedIndex() >= committed.CommitIndex }, 5*time.Second, 10*time.Millisecond)

	closeA()
	restartAddress, _ := snapshotRouteACKEndpoint(t)
	restarted, closeRestarted := openA(mvccSnapshotCrashJournal(dir, initial), restartAddress)
	require.Equal(t, async, restarted.storagePipeline != nil)
	closeRestarted()
	require.Equal(t, restartAddress, restarted.mvccSenderAddress(), "restart must advertise the configured listener")
	require.Equal(t, fence, restarted.snapshotAddressUpdates)
}

func openSnapshotSelfAddressSources(t *testing.T, nodes []*transportTestNode, peers []Peer,
	f mvccPromotionTestFixture, base *raftpb.Snapshot,
) (leader, follower *Engine) {
	t.Helper()
	var engines []*Engine
	for _, node := range nodes {
		auth := f.auth[node.peer.NodeID]
		cfg := snapshotRouteStartupConfig(node, peers, auth)
		cfg.GroupID, cfg.Bootstrap = auth.group, false
		cfg.StateMachine = &snapshotSelfAddressSourceFSM{
			mvccSnapshotRouteTestFSM: mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}},
			payload:                  base.Data,
		}
		require.NoError(t, saveMetadataFile(metadataFilePath(node.dir), testHardState(base.Metadata.GetTerm(), snapshotIndex(base)), *base))
		require.NoError(t, writeAndSyncFile(snapshotDataFilePath(node.dir), mustEncodeSnapshotData(t, nil)))
		require.NoError(t, savePersistedPeers(node.dir, snapshotIndex(base), peers))
		engines = append(engines, openSnapshotRouteStartupNode(t, cfg, node.lis))
	}
	leader = snapshotRouteTestLeader(t, engines)
	follower = engines[0]
	if leader == follower {
		follower = engines[1]
	}
	return leader, follower
}
