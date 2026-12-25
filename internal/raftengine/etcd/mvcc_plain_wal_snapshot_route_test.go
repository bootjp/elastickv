package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const plainWALRouteCrashDir = "ELASTICKV_PLAIN_WAL_ROUTE_CRASH_DIR"

func TestMVCCPlainWALPromotedSnapshotRouteSurvivesSIGKILL(t *testing.T) {
	for _, scenario := range []string{"promotion", "tampered", "no-proof", "participation-mismatch", "enrollment-mismatch", "still-learner", "pending-exact", "pending-mismatch"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			listen := net.ListenConfig{}
			old, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = old.Close() })
			moved, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = moved.Close() })
			oldAddress, newAddress := old.Addr().String(), moved.Addr().String()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCPlainWALPromotedSnapshotRouteCrashChild$")
			cmd.Env = append(os.Environ(), "TMPDIR="+dir, plainWALRouteCrashDir+"="+dir, "ELASTICKV_PLAIN_WAL_ROUTE_SCENARIO="+scenario,
				"ELASTICKV_PLAIN_WAL_ROUTE_OLD="+oldAddress, "ELASTICKV_PLAIN_WAL_ROUTE_NEW="+newAddress)
			output, err := cmd.CombinedOutput()
			var killed *exec.ExitError
			require.ErrorAs(t, err, &killed, "%s", output)
			require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, killed.Sys()).Signal(), "%s", output)
			require.NoError(t, old.Close())

			fixture := newMVCCPromotionTestFixture(t)
			index, voter, address := plainWALSnapshotRouteExpected(scenario, oldAddress, newAddress)
			checkPlainWALSnapshotRouteRecord(t, dir, fixture, index, address, scenario == "promotion" || scenario == "pending-exact")
			e := openPlainWALSnapshotRouteReceiver(t, dir, fixture)
			require.Equal(t, index, e.AppliedIndex())
			require.Equal(t, voter, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
			require.Equal(t, oldAddress, e.peers[3].Address, "the committed snapshot roster retains A")
			peer, err := e.transport.peerFor(3)
			require.NoError(t, err)
			require.Equal(t, address, peer.Address, "route after SIGKILL and before any new frame")
		})
	}
}

func checkPlainWALSnapshotRouteRecord(t *testing.T, dir string, f mvccPromotionTestFixture, index uint64,
	address string, promoted bool,
) {
	t.Helper()
	selected, err := readWALRestoreState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName))
	require.NoError(t, err)
	defer func() { require.NoError(t, selected.w.Close()) }()
	require.Equal(t, index, snapshotIndex(&selected.snapshot))
	require.Equal(t, index, selected.hardState.GetCommit())
	state := walVerifiedRouteState{auth: f.auth[2]}
	routes, err := state.decode(&selected.hardState)
	require.NoError(t, err)
	if !promoted {
		require.Empty(t, routes)
		return
	}
	require.Equal(t, []walVerifiedRoute{{
		Node: 3, Term: 5, Enrollment: 20, Address: address, Participation: f.request.Participation,
		Identity: sha256.Sum256([]byte("n3")), Signer: sha256.Sum256(f.auth[3].peers[3]),
	}}, routes)
}

func plainWALSnapshotRouteExpected(scenario, old, moved string) (uint64, bool, string) {
	switch scenario {
	case "tampered", "no-proof":
		return snapshotCrashIndex, false, old
	case "still-learner":
		return snapshotCrashIndex + 2, false, old
	case "promotion":
		return snapshotCrashIndex + 2, true, moved
	case "pending-exact":
		return snapshotCrashIndex + 2, true, moved
	default:
		return snapshotCrashIndex + 2, true, old
	}
}

func TestMVCCPlainWALPromotedSnapshotRouteCrashChild(t *testing.T) {
	dir := os.Getenv(plainWALRouteCrashDir)
	if dir == "" {
		t.Skip("requires the plain-WAL route fixture")
	}
	scenario := os.Getenv("ELASTICKV_PLAIN_WAL_ROUTE_SCENARIO")
	old, moved := os.Getenv("ELASTICKV_PLAIN_WAL_ROUTE_OLD"), os.Getenv("ELASTICKV_PLAIN_WAL_ROUTE_NEW")
	f := newMVCCPromotionTestFixture(t)
	f.request.AddedIndex, f.request.Minimum = 20, 20
	activation := store.MVCCActivation{Group: f.request.Group, Lineage: f.request.Lineage, Index: 12,
		Term: 2, EntryDigest: [32]byte{3}, ConfigurationIndex: 10}
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
		{NodeID: 3, ID: "n3", Address: old, Suffrage: SuffrageLearner},
	}
	seedPlainWALSnapshotRouteReceiver(t, dir, activation, f, peers)
	e := openPlainWALSnapshotRouteReceiver(t, dir, f)
	require.Equal(t, uint64(snapshotCrashIndex), e.AppliedIndex())
	require.True(t, mvccPeerIsLearner(e.mvccPeerConf.Load(), 3))
	peer, err := e.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, old, peer.Address)

	if scenario == "pending-exact" || scenario == "pending-mismatch" {
		seedPlainWALPendingRoute(t, e, f, peers[2], moved)
	}
	wire := plainWALPromotedSnapshotFrame(t, e, activation, f, peers, moved, scenario)
	err = e.handleTransportMessage(t.Context(), wire)
	checkPlainWALSnapshotDelivery(t, e, scenario, old, moved, err)
	stopSnapshotCrashProcess()
}

func checkPlainWALSnapshotDelivery(t *testing.T, e *Engine, scenario, old, moved string, err error) {
	t.Helper()
	if scenario == "tampered" || scenario == "no-proof" {
		require.ErrorIs(t, err, errMVCCPeerParticipation)
		return
	}
	require.NoError(t, err)
	waitMVCCRouteApplied(t, e, snapshotCrashIndex+2)
	if scenario != "pending-exact" && scenario != "pending-mismatch" {
		return
	}
	peer, routeErr := e.transport.peerFor(3)
	require.NoError(t, routeErr)
	expected := old
	if scenario == "pending-exact" {
		expected = moved
	}
	require.Equal(t, expected, peer.Address, "validated route must be live before restart")
}

func seedPlainWALSnapshotRouteReceiver(t *testing.T, dir string, activation store.MVCCActivation,
	f mvccPromotionTestFixture, peers []Peer,
) {
	t.Helper()
	cfg := OpenConfig{DataDir: dir, NodeID: 2, LocalID: "n2", LocalAddress: peers[1].Address,
		StateMachine: &testStateMachine{}, Peers: peers[:2], Bootstrap: true}
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	snapshot := makeMVCCInstallSnapshotAt(t, dir, activation, snapshotCrashIndex, 4, f.request)
	snapshot.Metadata.ConfState = f.before
	require.NoError(t, persistReadyWithSnapshotPeers(prepared.disk.Persist, etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index},
	}, peers))
	require.NoError(t, prepared.disk.Persist.Sync())
	require.NoError(t, closePersist(prepared.disk.Persist))
}

func openPlainWALSnapshotRouteReceiver(t *testing.T, dir string, f mvccPromotionTestFixture) *Engine {
	t.Helper()
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	cfg := OpenConfig{DataDir: dir, GroupID: f.request.Group, NodeID: 2, LocalID: "n2", LocalAddress: "127.0.0.1:7002",
		StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC(), verifyRouteFixtureStartup(f)), peerMVCCAuth: f.auth[2], TickInterval: time.Minute,
		factoryTransport: true}
	e := openMVCCRosterBudgetReceiver(t, cfg)
	require.NotNil(t, e.transport)
	require.False(t, e.UsesProtectedMembership())
	require.False(t, hasMVCCWALJournal(e.persist))
	require.Nil(t, e.storagePipeline)
	return e
}

func plainWALPromotedSnapshotFrame(t *testing.T, e *Engine, activation store.MVCCActivation,
	f mvccPromotionTestFixture, peers []Peer, moved, scenario string,
) raftpb.Message {
	t.Helper()
	const index, term = snapshotCrashIndex + 2, 5
	fsm := testutil.RequireType[raftengine.MVCCLearnerPromotionStateMachine](t, e.fsm)
	add, found, err := fsm.MVCCLearnerAddIdentity(t.Context(), 3)
	require.NoError(t, err)
	require.True(t, found)
	before, after := mvccPromotionConfig(f.before, snapshotCrashIndex), mvccPromotionConfig(f.after, index-1)
	change := promotionTestConfChange(t, index-1, raftpb.ConfChangeAddNode)
	receipt := raftengine.MVCCLearnerPromotionReceipt{MVCCLearnerPromotionTransition: *mvccPromotionTransition(&before, after),
		Add: add, Promotion: raftengine.NewAppliedEntryIdentity(index-1, 4, int32(change.GetType()), change.GetData()),
		Participation: f.request.Participation, Voters: map[uint64][32]byte{1: {}, 2: {}}}
	if scenario == "pending-exact" || scenario == "pending-mismatch" {
		proof := f.signedProof(t, f.auth[1].promotionStatement(receipt, 1), 1)
		if scenario == "pending-mismatch" {
			receipt.Promotion.Term++
		}
		snapshot := makeMVCCInstallSnapshotWithControl(t, e.dataDir, activation, index, 4,
			func(st store.MVCCStore) { stagePlainWALPromotionReceipt(t, st, receipt) }, f.request)
		snapshot.Metadata.Term = proto.Uint64(term)
		snapshot.Metadata.ConfState = f.after
		peers[2].Suffrage = SuffrageVoter
		msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
			Term: proto.Uint64(term), Snapshot: snapshot}
		digest, err := e.mvccPeerSnapshotDigest(t.Context(), msg)
		require.NoError(t, err)
		wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{Payload: digest, Promotion: proof, SenderID: peers[2].ID,
			SenderAddress: peers[2].Address, SnapshotPeers: peers,
			Participation: mvccPeerParticipation{From: f.request.Participation}})
		require.NoError(t, err)
		return wire
	}
	proof := f.signedProof(t, f.auth[1].promotionStatement(receipt, 1), 1)
	installed := f.request
	switch scenario {
	case "participation-mismatch":
		installed.Participation[0] ^= 1
	case "enrollment-mismatch":
		installed.AddedIndex++
	case "no-proof":
		proof = nil
	}
	snapshot := makeMVCCInstallSnapshotAt(t, e.dataDir, activation, index, term, installed)
	snapshot.Metadata.ConfState = f.before
	if scenario != "still-learner" {
		snapshot.Metadata.ConfState = f.after
		peers[2].Suffrage = SuffrageVoter
	}
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(3), To: proto.Uint64(2),
		Term: proto.Uint64(term), Snapshot: snapshot}
	digest, err := e.mvccPeerSnapshotDigest(t.Context(), msg)
	require.NoError(t, err)
	wire, err := f.auth[3].signFrame(msg, mvccPeerWireContext{Payload: digest, Promotion: proof, SenderID: peers[2].ID,
		SenderAddress: moved, SnapshotPeers: peers, Participation: mvccPeerParticipation{From: f.request.Participation}})
	require.NoError(t, err)
	if scenario == "tampered" {
		unknown := wire.ProtoReflect().GetUnknown()
		require.Contains(t, string(unknown), moved)
		wire.ProtoReflect().SetUnknown(bytes.Replace(unknown, []byte(moved), []byte("127.0.0.2"+moved[len("127.0.0.1"):]), 1))
	}
	return wire
}

func seedPlainWALPendingRoute(t *testing.T, e *Engine, f mvccPromotionTestFixture, peer Peer, moved string) {
	t.Helper()
	fsm := testutil.RequireType[raftengine.MVCCLearnerPromotionStateMachine](t, e.fsm)
	add, found, err := fsm.MVCCLearnerAddIdentity(t.Context(), peer.NodeID)
	require.NoError(t, err)
	require.True(t, found)
	change := promotionTestConfChange(t, snapshotCrashIndex+1, raftpb.ConfChangeAddNode)
	peer.Address = moved
	route := e.walVerifiedRoute(verifiedPeerRoute{peer: peer, term: 5, participation: f.request.Participation,
		enrollment: f.request.AddedIndex})
	route.LearnerAdd = add
	route.Promotion = raftengine.NewAppliedEntryIdentity(snapshotCrashIndex+1, 4, int32(change.GetType()), change.GetData())
	native := testutil.RequireType[*nativeRaftStorage](t, e.persist)
	require.NoError(t, native.saveWithVerifiedRoutes(&raftpb.HardState{Term: proto.Uint64(5),
		Commit: proto.Uint64(snapshotCrashIndex)}, nil, []walVerifiedRoute{route}))
	require.NoError(t, native.Sync())
}

func stagePlainWALPromotionReceipt(t *testing.T, st store.MVCCStore, receipt raftengine.MVCCLearnerPromotionReceipt) {
	t.Helper()
	metadata := testutil.RequireType[store.RaftControlMetadataStore](t, st)
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	identity, err := json.Marshal(receipt.Promotion)
	require.NoError(t, err)
	body, err := json.Marshal(receipt)
	require.NoError(t, err)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), receipt.Promotion.Index, func(ctx context.Context) error {
		if err := metadata.StageRaftControlMetadata(ctx, []byte(store.RaftControlReceiptKeyPrefix+"mvcc/learner-promotion-identity/v1/3"), identity); err != nil {
			return err
		}
		return metadata.StageRaftControlMetadata(ctx, []byte(store.RaftControlReceiptKeyPrefix+"mvcc/learner-promotion/v1/3"), body)
	}))
}

func verifyRouteFixtureStartup(f mvccPromotionTestFixture) kv.FSMOption {
	return kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
		if a.Group != f.request.Group || a.Lineage != f.request.Lineage || a.Index != 12 || a.Term != 2 || a.ConfigurationIndex != 10 || a.EntryDigest != ([32]byte{3}) || (commit != snapshotCrashIndex && commit != snapshotCrashIndex+2) {
			return [32]byte{}, errMVCCPeerParticipation
		}
		return sha256.Sum256(a.EntryDigest[:]), nil
	})
}
