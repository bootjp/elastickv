package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Leave an ordinary WAL preparation in a provisioned server group. The parent
// performs the first startup after the interruption.
func TestServerOrdinaryWALInterruptionChild(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SERVER_ORDINARY_DIR")
	if dir == "" {
		t.Skip("requires a provisioned server group")
	}
	useSmallMVCCStartupWAL(t)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	recovery, err := OpenMVCCRecovery(dir, os.Getenv("ELASTICKV_TEST_SERVER_PROVISION"), 7, DeriveNodeID("n1"), owner)
	require.NoError(t, err)
	require.NotNil(t, recovery)
	j := recovery.journal
	require.NoError(t, j.completeIntroduction(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))
	n, term := j.current.Boundary.Last+1, j.current.Boundary.Term+1
	entries := []*raftpb.Entry{
		mvccSnapshotValueEntry(t, n, term, 2, "first"),
		mvccSnapshotValueEntry(t, n+1, term, 3, "second"),
	}
	leaveOrdinaryWALPreparation(t, j, openMVCCWALTestStorage(t, j), entries, os.Getenv("ELASTICKV_TEST_SERVER_ORDINARY_PHASE"), false)
}

// The server test starts this binary so it can cut the synchronous install
// inside Pebble's completion callback without a production fault hook.
func TestServerSnapshotExchangeCrashChild(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SERVER_EXCHANGE_DIR")
	if dir == "" {
		t.Skip("requires a provisioned server group")
	}
	useSmallMVCCStartupWAL(t)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	const group = 7
	local := DeriveNodeID("n1")
	recovery, err := OpenMVCCRecovery(dir, os.Getenv("ELASTICKV_TEST_SERVER_PROVISION"), group, local, owner)
	require.NoError(t, err)
	require.NotNil(t, recovery)
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	activation, present, err := testutil.RequireType[store.MVCCActivationStore](t, st).ReadMVCCActivation(t.Context())
	require.NoError(t, err)
	require.True(t, present)
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, group),
		kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
			return recovery.VerifyStartup(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
		}))
	cfg := OpenConfig{DataDir: dir, GroupID: group, NodeID: local, LocalID: "n1", LocalAddress: os.Getenv("ELASTICKV_TEST_SERVER_ADDRESS"),
		StateMachine: fsm, directoryOwnership: owner, mvccWALJournal: recovery.journal}
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	raw, _, _, err := recoveredRawNodeForOpen(prepared)
	require.NoError(t, err)
	term := recovery.journal.current.Boundary.Term + 1
	leader := DeriveNodeID("sender")
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term)
	snapshot.Metadata.ConfState.Voters = []uint64{local}
	require.NoError(t, raw.Step(&raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: &leader, To: &local, Term: &term, Snapshot: snapshot}))
	const commit = snapshotCrashIndex + 1
	require.NoError(t, raw.Step(&raftpb.Message{Type: raftpb.MsgApp.Enum(), From: &leader, To: &local, Term: &term,
		Index: proto.Uint64(snapshotCrashIndex), LogTerm: &term, Commit: proto.Uint64(commit),
		Entries: []*raftpb.Entry{mvccSnapshotValueEntry(t, commit, term, 3, "committed-tail")}}))

	out := make(chan dispatchRequest, 8)
	restorer := serverCrashRestorer{StateMachine: fsm, restorer: testutil.RequireType[raftengine.PendingSnapshotTailRestorer](t, fsm), before: os.Getenv("ELASTICKV_TEST_SERVER_EXCHANGE_PHASE") == "before", cut: func() {
		for len(out) > 0 {
			msg := (<-out).msg
			require.False(t, msg.GetType() == raftpb.MsgAppResp && !msg.GetReject() && msg.GetIndex() >= snapshotCrashIndex,
				"snapshot acknowledged before WAL publication")
		}
		stopSnapshotCrashProcess()
	}}
	e := &Engine{rawNode: raw, dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName),
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: makeSnapshotPeerMap(prepared.peers),
		nodeID: local, fsm: restorer, raftCutoverIndex: orInertCutover(nil),
		transport: NewGRPCTransport(nil), peerDispatchers: map[uint64]*peerQueues{leader: {normal: out}}}
	require.NoError(t, e.drainReady())
	t.Fatal("did not reach snapshot exchange cut")
}

type serverCrashRestorer struct {
	StateMachine
	restorer raftengine.PendingSnapshotTailRestorer
	before   bool
	cut      func()
}

func (s serverCrashRestorer) RestorePendingRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error) (raftengine.ReceivedSnapshotOwner, error) {
	if s.before {
		s.cut()
	}
	return s.restorer.RestorePendingRaftSnapshotGenerationTail(r, index, commit, stamp, apply, func() error {
		s.cut()
		return complete()
	})
}

// Install one authenticated snapshot, then close the learner before the parent
// opens the resulting group with the server's normal preflight and factory.
func TestServerFirstLearnerSnapshotChild(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SERVER_LEARNER_DIR")
	if dir == "" {
		t.Skip("requires a provisioned server learner")
	}
	useSmallMVCCStartupWAL(t)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	local, voter := DeriveNodeID("n2"), DeriveNodeID("n1")
	recovery, err := OpenMVCCRecovery(dir, os.Getenv("ELASTICKV_TEST_SERVER_PROVISION"), 7, local, owner)
	require.NoError(t, err)
	require.NotNil(t, recovery)
	receipt := recovery.journal.certificate.receipt
	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(dir, "fsm.db"), recovery.LearnerFSMEnrollmentBinding())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, 7))
	voterKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	localKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	keys := map[uint64][]byte{local: localKey[ed25519.SeedSize:], voter: voterKey[ed25519.SeedSize:]}
	sender, err := NewMVCCPeerAuthentication(7, receipt.Binding.Lineage, voter, voterKey, keys)
	require.NoError(t, err)
	receiver, err := NewMVCCPeerAuthentication(7, receipt.Binding.Lineage, local, localKey, keys)
	require.NoError(t, err)
	peers := []Peer{{NodeID: voter, ID: "n1", Address: "127.0.0.1:7001"}, {NodeID: local, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageLearner}}
	engine, err := Open(t.Context(), OpenConfig{DataDir: dir, NodeID: local, LocalID: "n2", LocalAddress: peers[1].Address, GroupID: 7,
		Peers: peers, JoinAsLearner: true, StateMachine: fsm, directoryOwnership: owner, mvccWALJournal: recovery.journal, peerMVCCAuth: receiver})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: &voter, To: &local, Term: proto.Uint64(4)}
	verifyFreshLearnerSnapshot(t, engine, sender, receipt.Enrollment, receipt.Activation, dir, heartbeat)
}
