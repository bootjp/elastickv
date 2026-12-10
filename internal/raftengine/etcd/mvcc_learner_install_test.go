package etcd

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCLearnerInstallSurvivesAuthenticatedSnapshotExchange(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, j.initialize(ctx))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	peer := Peer{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002"}
	cfg.Peers = []Peer{{NodeID: 1, ID: "n1", Address: cfg.LocalAddress}, peer}

	request := raftengine.LearnerSnapshotRequest{Peer: 1, Group: activation.Group, Lineage: activation.Lineage,
		AddedIndex: receipt.Boundary.Commit, Minimum: receipt.Boundary.Commit, Participation: [32]byte{9}}
	writePendingLearnerRequest(t, st, receipt.Boundary.Commit, request)
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: makeSnapshotPeerMap(cfg.Peers),
		fsm: cfg.StateMachine, raftCutoverIndex: orInertCutover(nil), nodeID: request.Peer}
	_, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.False(t, present)

	term := j.current.Boundary.Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term, request)
	snapshot.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{2}, Learners: []uint64{request.Peer}}
	install := func(snapshot *raftpb.Snapshot) {
		t.Helper()
		require.NoError(t, e.installReceivedMVCCReady(etcdraft.Ready{Snapshot: snapshot, HardState: &raftpb.HardState{
			Term: snapshot.GetMetadata().Term, Commit: snapshot.GetMetadata().Index,
		}}))
	}
	install(snapshot)
	proof, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, request, proof.Request)
	require.Equal(t, j.current.Binding.Generation, proof.FSMGeneration)
	require.Equal(t, uint64(snapshotCrashIndex), proof.Index)

	// A newer installed snapshot for the same enrollment must keep the first
	// receipt, even if the leader already applied it and its reply was lost.
	second := proto.CloneOf(snapshot)
	second.Metadata.Index = proto.Uint64(snapshotCrashIndex + 1)
	second.Metadata.Term = proto.Uint64(term + 1)
	handle, err := e.fsm.Snapshot()
	require.NoError(t, err)
	crc, err := writeFSMSnapshotFile(handle, filepath.Join(dir, fsmSnapDirName), snapshotCrashIndex+1)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	second.Data = encodeSnapshotToken(snapshotCrashIndex+1, crc)
	install(second)
	require.NotEqual(t, j.current.Binding.Generation, proof.FSMGeneration)
	again, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, proof, again)

	require.NoError(t, closePersist(e.persist))
	require.NoError(t, st.Close())
	j = mvccSnapshotCrashJournal(dir, receipt)
	st, cfg = openMVCCSnapshotTarget(t, dir, owner, j)
	defer func() { require.NoError(t, st.Close()) }()
	cfg.Peers = []Peer{{NodeID: 1, ID: "n1", Address: cfg.LocalAddress}, peer}
	reopened, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(reopened.disk.Persist)) }()
	e.persist, e.fsm = reopened.disk.Persist, cfg.StateMachine
	e.setApplied(coldStartApplied(reopened.disk))
	again, present, err = e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, proof, again)
}

func writePendingLearnerRequest(t *testing.T, st store.MVCCStore, index uint64, request raftengine.LearnerSnapshotRequest) {
	t.Helper()
	body, err := json.Marshal([]raftengine.LearnerSnapshotRequest{request})
	require.NoError(t, err)
	key := []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-bootstrap/v1")
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		return testutil.RequireType[store.RaftControlMetadataStore](t, st).StageRaftControlMetadata(ctx, key, body)
	}))
}

func learnerPowerCutRequest(fixture mvccStartupFixture) raftengine.LearnerSnapshotRequest {
	return raftengine.LearnerSnapshotRequest{
		Group: fixture.Activation.Group, Peer: 1, AddedIndex: fixture.Receipt.Boundary.Commit,
		Minimum: fixture.Receipt.Boundary.Commit, Lineage: fixture.Activation.Lineage, Participation: [32]byte{11},
	}
}

func learnerPowerCutPeers(localAddress string) []Peer {
	return []Peer{{NodeID: 1, ID: "n1", Address: localAddress}, {NodeID: 2, ID: "n2", Address: "127.0.0.1:7002"}}
}

func checkLearnerAfterPowerCut(t *testing.T, cfg OpenConfig, fixture mvccStartupFixture) {
	t.Helper()
	cfg.Peers = learnerPowerCutPeers(cfg.LocalAddress)
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	e := &Engine{nodeID: 1, persist: prepared.disk.Persist, fsm: cfg.StateMachine}
	e.setApplied(coldStartApplied(prepared.disk))
	proof, ok, err := e.PendingMVCCLearnerInstall(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, learnerPowerCutRequest(fixture), proof.Request)
	require.Equal(t, uint64(snapshotCrashIndex), proof.Index)
	require.Equal(t, cfg.mvccWALJournal.current.Binding.Generation, proof.FSMGeneration)
}
