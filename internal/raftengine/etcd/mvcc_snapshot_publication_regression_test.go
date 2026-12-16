package etcd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type failingReceivedSnapshotSync struct {
	StateMachine
	raftengine.SnapshotGenerationRestorer
	raftengine.PendingSnapshotTailRestorer
	sync func(raftengine.ReceivedSnapshotOwner) error
}

func (f failingReceivedSnapshotSync) RestorePendingRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error,
) (raftengine.ReceivedSnapshotOwner, error) {
	owner, err := f.PendingSnapshotTailRestorer.RestorePendingRaftSnapshotGenerationTail(r, index, commit, stamp, apply, complete)
	if err != nil {
		return nil, err
	}
	return snapshotSyncOverride{owner, func() error { return f.sync(owner) }}, nil
}

type snapshotSyncOverride struct {
	raftengine.ReceivedSnapshotOwner
	sync func() error
}

func (o snapshotSyncOverride) SyncRaftStartup() error { return o.sync() }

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
	e := &Engine{nodeID: peer.NodeID, fsm: &recordingAppliedIndexFSM{}, storage: etcdraft.NewMemoryStorage(), dataDir: invalidDir,
		peers: map[uint64]Peer{1: peer}}
	snapshot := appliedIndexTestSnapshot(7, []byte("snapshot"))
	require.ErrorIs(t, e.applyReadySnapshot(&snapshot), syscall.ENOTDIR)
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
	err := e.finishReceivedMVCCReady(&nativeRaftStorage{}, &receivedSnapshotInstall{
		ready:   etcdraft.Ready{Snapshot: &snapshot, HardState: &raftpb.HardState{Commit: uint64Ptr(7)}},
		changes: receivedSnapshotChanges{config.Index: config},
	})
	require.ErrorIs(t, err, syscall.ENOTDIR, "the failure must come from peers-file persistence")
	require.Zero(t, e.AppliedIndex(), "the public applied position must wait for the committed membership")
}

func TestReceivedMVCCBaseDoesNotPublishBeforeRecoverySync(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run("syncFailure="+strconv.FormatBool(fail), func(t *testing.T) { checkSnapshotWriterPublication(t, fail) })
	}
}

func checkSnapshotWriterPublication(t *testing.T, fail bool) {
	t.Helper()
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
	path := filepath.Join(dir, "kek")
	require.NoError(t, os.WriteFile(path, make([]byte, encryption.KeySize), 0600))
	wrapper, err := kek.NewFileWrapper(path)
	require.NoError(t, err)
	cache, keys := encryption.NewStateCache(), encryption.NewKeystore()
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	secondary, err := store.NewPebbleStore(t.TempDir(), store.WithSnapshotWriteFence(cache),
		store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 0), cache.ActiveStorageKeyID),
		store.WithStorageEnvelopeGate(cache.StorageEnvelopeActive), store.WithStorageRegistrationGate(cache.Registered))
	require.NoError(t, err)
	defer func() { require.NoError(t, secondary.Close()) }()
	put := func(ts uint64) error {
		return secondary.PutAt(t.Context(), []byte("secondary"), []byte("value"), ts, 0)
	}
	group := &kv.ShardGroup{Store: st}
	registry, err := store.WriterRegistryFor(st)
	require.NoError(t, err)
	applier, err := encryption.NewApplier(registry, encryption.WithStateCache(cache), encryption.WithKeystore(keys),
		encryption.WithSidecarPath(filepath.Join(dir, "keys.json")), encryption.WithKEK(wrapper),
		encryption.WithSnapshotRaftWrapPreparer(1, 1, func(_ uint64, key uint32, _ bool) (func(), error) {
			return func() {
				group.SetRaftPayloadWrap(func(data []byte) ([]byte, error) {
					return encryption.WrapRaftPayload(cipher, key, make([]byte, encryption.NonceSize), data)
				})
			}, nil
		}))
	require.NoError(t, err)
	base := kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithEncryption(applier))
	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: map[uint64]Peer{peer.NodeID: peer},
		proposeCh: make(chan proposalRequest), pendingProposals: map[uint64]proposalRequest{}, leaderReady: make(chan struct{}),
		raftCipher: cipher, raftCutoverIndex: applier.SnapshotCandidateCutover, nodeID: peer.NodeID}
	syncCalled := false
	syncFailure := errors.New("injected post-install sync failure")
	e.fsm = failingReceivedSnapshotSync{StateMachine: base,
		SnapshotGenerationRestorer:  testutil.RequireType[raftengine.SnapshotGenerationRestorer](t, base),
		PendingSnapshotTailRestorer: testutil.RequireType[raftengine.PendingSnapshotTailRestorer](t, base),
		sync: func(owner raftengine.ReceivedSnapshotOwner) error {
			syncCalled = true
			index, present, err := owner.Reader().LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, present)
			assertReceivedStoreFenced(t, st, index)
			require.Zero(t, e.AppliedIndex())
			require.True(t, cache.StorageEnvelopeActive())
			require.ErrorIs(t, put(1), store.ErrWriterNotRegistered)
			if fail {
				return syncFailure
			}
			return owner.SyncRaftStartup()
		}}
	group.Engine = e
	group.SetRaftSnapshotWriteFence(cache)
	proxy := kv.NewLeaderProxyForShardGroup(group)
	defer func() { require.NoError(t, proxy.Close()) }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := group.Proposer().Propose(ctx, []byte("pre-cutover"))
		result <- err
	}()
	queued := <-e.proposeCh
	require.Equal(t, []byte("pre-cutover"), queued.payload)
	require.Zero(t, queued.expectedTerm)
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, j.current.Boundary.Term+1)
	entries := receivedEncryptionSuffix(t, wrapper, "missing-storage-nonce-grant")
	entries = entries[:len(entries)-1] // stop at the first storage cutover, with its selected writer
	for i, entry := range entries {
		entry.Index, entry.Term = uint64Ptr(snapshotIndex(snapshot)+uint64(i)+1), snapshot.Metadata.Term
	}
	commit := entries[len(entries)-1].Index
	err = e.installReceivedMVCCReady(etcdraft.Ready{Snapshot: snapshot, Entries: entries,
		HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: commit}})
	require.True(t, syncCalled, "restore failed before reaching recovery sync: %v", err)
	if fail {
		require.ErrorIs(t, err, syncFailure)
		assertReceivedStoreFenced(t, st, *commit)
		require.True(t, e.ReadinessState().Restoring)
		require.Zero(t, e.AppliedIndex())
		require.ErrorIs(t, put(2), store.ErrWriterNotRegistered)
		return
	}
	require.NoError(t, err)
	require.Equal(t, *commit, e.AppliedIndex())
	require.NoError(t, put(2), "selected writer admitted after Raft publication")
	wrapped, err := group.RaftPayloadWrap()(queued.payload)
	require.NoError(t, err)
	require.False(t, bytes.Equal(queued.payload, wrapped))
	require.NoError(t, e.rawNode.Campaign())
	require.NoError(t, e.drainReady())
	e.refreshStatus()
	require.Equal(t, raftengine.StateLeader, e.State())
	e.handleProposal(queued)
	require.Empty(t, e.pendingProposals, "stale proposal must be rejected before native append")
	require.False(t, e.rawNode.HasReady(), "rejected plaintext must not create a new Raft entry")
	require.ErrorIs(t, <-result, raftengine.ErrEnvelopeCutoverInProgress)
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
	err = e.publishReceivedMVCCNode(raw, nil)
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
	require.NoError(t, e.publishReceivedMVCCNode(raw, nil))
	require.Equal(t, uint64(7), e.AppliedIndex())
	require.Equal(t, uint64(7), e.Status().AppliedIndex)
	require.True(t, e.ReadinessState().Restoring, "the installer still owns the store handoff")
}
