package etcd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type failingReceivedSnapshotSync struct {
	StateMachine
	raftengine.SnapshotGenerationRestorer
	raftengine.SnapshotGenerationTailRestorer
}

func (failingReceivedSnapshotSync) SyncRaftStartup() error {
	return errors.New("injected post-install sync failure")
}

func TestDiscardedDeferredAuthenticatedSnapshotUnblocksReads(t *testing.T) {
	for _, queued := range []int{1, 2} {
		t.Run(strconv.Itoa(queued), func(t *testing.T) {
			e := newPipelineAdmissionFixture(t)
			e.peerMVCCAuth = &MVCCPeerAuthentication{member: 1}
			e.storagePipeline.persist = &nativeRaftStorage{mvccJournal: &mvccWALJournal{}}
			e.storagePipeline.diskOutstanding = 1
			snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
			message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1), Snapshot: &snapshot}
			for range queued {
				require.NoError(t, e.consumePipelineIngress(pipelineIngress{message: message}))
			}
			require.True(t, e.ReadinessState().Restoring)
			e.storagePipeline.diskOutstanding = 0
			for remaining := queued - 1; remaining >= 0; remaining-- {
				consumed, err := e.consumeDeferredPipelineSnapshot()
				require.NoError(t, err)
				require.True(t, consumed)
				require.Len(t, e.storagePipeline.deferredSnapshots, remaining)
				require.Equal(t, remaining > 0, e.ReadinessState().Restoring,
					"read gate follows remaining authenticated snapshots")
			}
		})
	}
}

func TestSynchronousSnapshotStepFencesLeaseBeforeReady(t *testing.T) {
	storage := etcdraft.NewMemoryStorage()
	base := appliedIndexTestSnapshot(1, []byte("base"))
	base.Metadata.ConfState.Voters = []uint64{1, 2}
	require.NoError(t, storage.ApplySnapshot(&base))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: storage, Applied: 1,
		ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick,
		MaxInflightMsgs: defaultMaxInflightMsg, MaxSizePerMsg: defaultMaxSizePerMsg})
	require.NoError(t, err)
	e := &Engine{nodeID: 1, rawNode: raw}
	e.isLeader.Store(true)
	e.singleNodeLeaderAckMonoNs.Store(1)
	called := false
	deregister := e.RegisterLeaderLossCallback(func() { called = true })
	defer deregister()
	incoming := appliedIndexTestSnapshot(2, []byte("replacement"))
	incoming.Metadata.ConfState.Voters = []uint64{1, 2}
	message := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1),
		Term: uint64Ptr(2), Snapshot: &incoming}
	before := e.ReadFenceGeneration()
	require.NoError(t, e.stepAdmittedMessage(&message))
	require.Greater(t, e.ReadFenceGeneration(), before)
	require.True(t, e.ReadinessState().Restoring)
	require.True(t, called, "snapshot Step must revoke caller-side lease caches")
	require.Zero(t, e.singleNodeLeaderAckMonoNs.Load())
}

func TestSnapshotPeerPersistenceFailureDoesNotPublishAppliedIndex(t *testing.T) {
	dir := t.TempDir()
	invalidDir := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(invalidDir, nil, 0o600))
	peer := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}
	e := &Engine{storage: etcdraft.NewMemoryStorage(), dataDir: invalidDir,
		peers: map[uint64]Peer{1: peer}}
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	require.Error(t, e.installReadySnapshotLocked(&snapshot, func() error { return nil }))
	require.Zero(t, e.AppliedIndex(), "the public applied position must wait for configuration persistence")
}

func TestReceivedMVCCConfigurationFailureDoesNotPublishAppliedIndex(t *testing.T) {
	dir := t.TempDir()
	invalidDir := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(invalidDir, nil, 0o600))
	peer := Peer{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}
	e := &Engine{storage: etcdraft.NewMemoryStorage(), dataDir: invalidDir,
		peers: map[uint64]Peer{1: peer}}
	config := &receivedSnapshotConfiguration{Index: 7, State: &raftpb.ConfState{Voters: []uint64{1}}, Peers: []Peer{peer}}
	e.snapshotConfigurations.reset(7, config.State)
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	err := e.finishReceivedMVCCReady(&receivedSnapshotInstall{
		ready:   etcdraft.Ready{Snapshot: &snapshot, HardState: &raftpb.HardState{Commit: uint64Ptr(7)}},
		changes: receivedSnapshotChanges{config.Index: config},
	})
	require.ErrorIs(t, err, syscall.ENOTDIR, "the failure must come from peers-file persistence")
	require.Zero(t, e.AppliedIndex(), "the public applied position must wait for the committed membership")
}

func TestReceivedMVCCBaseDoesNotPublishBeforeRecoverySync(t *testing.T) {
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, j.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	defer func() { require.NoError(t, st.Close()) }()
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	base := cfg.StateMachine
	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: failingReceivedSnapshotSync{StateMachine: base,
			SnapshotGenerationRestorer:     testutil.RequireType[raftengine.SnapshotGenerationRestorer](t, base),
			SnapshotGenerationTailRestorer: testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, base)},
		raftCutoverIndex: orInertCutover(nil), nodeID: peer.NodeID}
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, j.current.Boundary.Term+1)
	err = e.installReceivedMVCCReady(etcdraft.Ready{Snapshot: snapshot,
		HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index}})
	require.ErrorContains(t, err, "injected post-install sync failure")
	require.Zero(t, e.AppliedIndex(), "the base snapshot must stay private until final recovery sync")
}

func TestReceivedMVCCBaseDoesNotPublishBeforeAdmissionIndex(t *testing.T) {
	storage := etcdraft.NewMemoryStorage()
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	require.NoError(t, storage.ApplySnapshot(&snapshot))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: storage, Applied: 7,
		ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick,
		MaxInflightMsgs: defaultMaxInflightMsg, MaxSizePerMsg: defaultMaxSizePerMsg})
	require.NoError(t, err)
	e := &Engine{storage: storage, fsm: &recordingAppliedIndexFSM{failNext: true, failErr: io.ErrShortBuffer},
		nodeID: 1, applied: 7,
		recoveredAdmission: func(RecoveredState) error { return nil }}
	e.snapshotRestoring.Store(true)
	err = e.publishReceivedMVCCNode(raw)
	require.ErrorIs(t, err, io.ErrShortBuffer)
	require.Zero(t, e.AppliedIndex(), "admission failure must keep the received snapshot position private")
	require.Zero(t, e.Status().AppliedIndex, "status must not expose the received snapshot before admission")
	require.True(t, e.ReadinessState().Restoring)
}

func TestReceivedMVCCBasePublishesStatusAfterAdmission(t *testing.T) {
	storage := etcdraft.NewMemoryStorage()
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	require.NoError(t, storage.ApplySnapshot(&snapshot))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{ID: 1, Storage: storage, Applied: 7,
		ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick,
		MaxInflightMsgs: defaultMaxInflightMsg, MaxSizePerMsg: defaultMaxSizePerMsg})
	require.NoError(t, err)
	e := &Engine{storage: storage, nodeID: 1, applied: 7}
	e.snapshotRestoring.Store(true)
	require.NoError(t, e.publishReceivedMVCCNode(raw))
	require.Equal(t, uint64(7), e.AppliedIndex())
	require.Equal(t, uint64(7), e.Status().AppliedIndex)
	require.False(t, e.ReadinessState().Restoring)
}
