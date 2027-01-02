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
	install := func(snapshot *raftpb.Snapshot) error {
		return e.installReceivedMVCCReady(etcdraft.Ready{Snapshot: snapshot, HardState: &raftpb.HardState{
			Term: snapshot.GetMetadata().Term, Commit: snapshot.GetMetadata().Index,
		}})
	}
	require.NoError(t, install(snapshot))
	proof, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, request, proof.Request)
	require.Equal(t, j.current.Binding.Generation, proof.FSMGeneration)
	require.Equal(t, uint64(snapshotCrashIndex), proof.Index)

	second := nextLearnerInstallSnapshot(t, e, snapshot, snapshotIndex(snapshot)+1)
	require.Equal(t, proof, e.durableLearnerInstall())
	checkLearnerActivationFailure(t, e, second, &learnerActivationCandidate{request: proof.Request}, "participation", "read")
	require.NoError(t, install(second))
	require.NotEqual(t, j.current.Binding.Generation, proof.FSMGeneration)
	again, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, proof, again)

	// A committed completion clears the pending request, while promotion
	// preserves the participation and its original local install receipt.
	completed := proof
	completed.Signature = []byte{1}
	writeLearnerInstallState(t, st, snapshotIndex(second), nil, []raftengine.LearnerSnapshotCompletion{completed})
	completedLearner := nextLearnerInstallSnapshot(t, e, second, snapshotIndex(second)+1)
	require.NoError(t, install(completedLearner))
	require.Equal(t, proof, e.durableLearnerInstall())
	promoted := nextLearnerInstallSnapshot(t, e, completedLearner, snapshotIndex(completedLearner)+1)
	promoted.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1, 2}}
	checkLearnerActivationFailure(t, e, promoted, &learnerActivationCandidate{request: proof.Request}, "participation", "read")
	require.NoError(t, install(promoted))
	require.Equal(t, proof, e.durableLearnerInstall())

	require.NoError(t, closePersist(e.persist))
	require.NoError(t, st.Close())
	j = mvccSnapshotCrashJournal(dir, receipt)
	st, cfg = openMVCCSnapshotTarget(t, dir, owner, j)
	defer func() { require.NoError(t, st.Close()) }()
	cfg.Peers = []Peer{{NodeID: 1, ID: "n1", Address: cfg.LocalAddress}, peer}
	reopened, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(reopened.disk.Persist)) }()
	e.persist, e.fsm, e.storage = reopened.disk.Persist, cfg.StateMachine, reopened.disk.Storage
	e.setApplied(coldStartApplied(reopened.disk))
	_, present, err = e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.False(t, present)
	require.Equal(t, proof, e.durableLearnerInstall())

	// Once the committed state identifies a re-addition, its receipt must
	// identify the new install even though the previous seal is still present.
	replacementIndex := snapshotIndex(promoted) + 1
	stale := nextLearnerInstallSnapshot(t, e, promoted, replacementIndex+1)
	readded := request
	readded.AddedIndex, readded.Minimum = snapshotIndex(promoted), snapshotIndex(promoted)
	readded.Participation[0]++
	writeLearnerInstallState(t, st, snapshotIndex(promoted), []raftengine.LearnerSnapshotRequest{readded}, []raftengine.LearnerSnapshotCompletion{})
	replacement := nextLearnerInstallSnapshot(t, e, promoted, replacementIndex)
	replacement.Metadata.ConfState = proto.CloneOf(snapshot.Metadata.ConfState)
	require.NoError(t, install(replacement))
	newProof, present, err := e.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, readded, newProof.Request)
	require.Equal(t, replacementIndex, newProof.Index)
	require.Equal(t, j.current.Binding.Generation, newProof.FSMGeneration)

	// Native membership alone cannot justify carrying a receipt into an
	// incoming payload that still describes the obsolete participation.
	stale.Metadata.Term = proto.Uint64(replacement.Metadata.GetTerm() + 1)
	require.ErrorContains(t, install(stale), "candidate does not contain the expected MVCC learner participation")
	require.Equal(t, newProof, e.durableLearnerInstall())
}

func nextLearnerInstallSnapshot(t *testing.T, e *Engine, previous *raftpb.Snapshot, index uint64) *raftpb.Snapshot {
	t.Helper()
	next := proto.CloneOf(previous)
	next.Metadata.Index = proto.Uint64(index)
	next.Metadata.Term = proto.Uint64(previous.Metadata.GetTerm() + 1)
	handle, err := e.fsm.Snapshot()
	require.NoError(t, err)
	crc, err := writeFSMSnapshotFile(handle, e.fsmSnapDir, index)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	next.Data = encodeSnapshotToken(index, crc)
	return next
}

func writePendingLearnerRequest(t *testing.T, st store.MVCCStore, index uint64, request raftengine.LearnerSnapshotRequest) {
	t.Helper()
	writeLearnerInstallState(t, st, index, []raftengine.LearnerSnapshotRequest{request}, nil)
}

func writeLearnerInstallState(t *testing.T, st store.MVCCStore, index uint64,
	requests []raftengine.LearnerSnapshotRequest, completed []raftengine.LearnerSnapshotCompletion,
) {
	t.Helper()
	pendingBody, err := json.Marshal(requests)
	require.NoError(t, err)
	completedBody, err := json.Marshal(completed)
	require.NoError(t, err)
	pendingKey := []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-bootstrap/v1")
	completedKey := []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-completed/v1")
	metadata := testutil.RequireType[store.RaftControlMetadataStore](t, st)
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		if err := metadata.StageRaftControlMetadata(ctx, pendingKey, pendingBody); err != nil {
			return err
		}
		if completed == nil {
			return nil
		}
		return metadata.StageRaftControlMetadata(ctx, completedKey, completedBody)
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
