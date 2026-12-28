package etcd

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type activationReceiptCandidate struct {
	StateMachine
	activation raftengine.MVCCActivationIdentity
	missing    bool
	err        error
}

func (c activationReceiptCandidate) MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error) {
	return c.activation, !c.missing, c.err
}

func TestReceivedSnapshotChecksActivationEntryDigestBeforeExchange(t *testing.T) {
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	identity := raftengine.MVCCActivationIdentity{Group: activation.Group, Lineage: activation.Lineage,
		Index: activation.Index, Term: activation.Term, Digest: activation.EntryDigest}
	e := &Engine{persist: &nativeRaftStorage{mvccJournal: mvccSnapshotCrashJournal(dir, receipt)}}
	require.NotNil(t, e.authenticatedMVCCJournal())
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: identity}))
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(nil), "cannot expose its activation")
	require.ErrorIs(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: identity, err: context.Canceled}), context.Canceled)
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: identity, missing: true}),
		"differs from authenticated Raft receipt")
	other := identity
	other.Digest[0] ^= 1
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: other}),
		"differs from authenticated Raft receipt")
}

func TestReceivedSnapshotSkipsActivationWithoutReceipt(t *testing.T) {
	t.Parallel()
	e := &Engine{persist: &recordingPersistStorage{}}
	failing := activationReceiptCandidate{err: context.Canceled}
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(failing))

	native := &nativeRaftStorage{}
	e.persist = native
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(failing))
	native.mvccJournal = &mvccWALJournal{}
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(failing))
	native.mvccJournal.certificate.receipt.Activation.Index = 42
	require.ErrorIs(t, e.verifyReceivedCandidateMVCCActivation(failing), context.Canceled)
	e.persist = &recordingPersistStorage{}
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(failing))
}

func TestNativeStorageOptionalAndRequiredPaths(t *testing.T) {
	t.Parallel()
	plain := &recordingPersistStorage{}
	require.False(t, hasMVCCWALJournal(plain))
	require.NoError(t, authorizeMVCCApply(plain, 0, []*raftpb.Entry{{}}))
	require.NoError(t, saveReadySnapshot(plain, &raftpb.Snapshot{}, nil))
	require.ErrorContains(t, saveReadySnapshot(plain, &raftpb.Snapshot{}, []Peer{{}}),
		"peer inventory requires native storage")
	require.ErrorContains(t, persistReadyWithRoutes(plain, etcdraft.Ready{}, nil, []walVerifiedRoute{}),
		"verified routes require native storage")
}

func TestMVCCReceivedSnapshotAppliesOnlyCommittedCandidateTail(t *testing.T) {
	for _, withConfiguration := range []bool{false, true} {
		name := "data"
		if withConfiguration {
			name = "with-configuration"
		}
		t.Run(name, func(t *testing.T) { checkMVCCReceivedCommittedCandidateTail(t, withConfiguration) })
	}
}

func checkMVCCReceivedCommittedCandidateTail(t *testing.T, withConfiguration bool) {
	t.Helper()
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, j.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), snapshotRawConfig: prepared.cfg,
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: cfg.StateMachine, raftCutoverIndex: orInertCutover(nil), nodeID: peer.NodeID}
	term := j.current.Boundary.Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, term)
	commit := uint64(snapshotCrashIndex + 1)
	var entries []*raftpb.Entry
	if withConfiguration {
		context, err := encodeConfChangeContext(17, Peer{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002"})
		require.NoError(t, err)
		change := &raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(2), Context: context}
		payload, err := proto.Marshal(change)
		require.NoError(t, err)
		entries = append(entries, &raftpb.Entry{Index: proto.Uint64(commit), Term: proto.Uint64(term), Type: raftpb.EntryConfChange.Enum(), Data: payload})
		commit++
	}
	entries = append(entries, mvccSnapshotValueEntry(t, commit, term, 3, "committed"), mvccSnapshotValueEntry(t, commit+1, term, 4, "uncommitted"))
	err = e.installReceivedMVCCReady(etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(commit)},
		Entries: entries,
	})
	require.NoError(t, err)
	require.Equal(t, commit, e.AppliedIndex())
	require.Equal(t, commit, e.rawNode.BasicStatus().Applied)
	if withConfiguration {
		require.Contains(t, e.rawNode.Status().Config.Learners, uint64(2))
	}
	value, err := st.GetAt(t.Context(), []byte("key"), 4)
	require.NoError(t, err)
	require.Equal(t, "committed", string(value))
	require.NoError(t, closePersist(e.persist))
	require.NoError(t, st.Close())

	j = mvccSnapshotCrashJournal(dir, receipt)
	st, cfg = openMVCCSnapshotTarget(t, dir, owner, j)
	defer func() { require.NoError(t, st.Close()) }()
	// Prepare storage without campaigning: election may legitimately advance
	// the recovered commit and apply the previously uncommitted version.
	prepared, err = prepareOpenState(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, closePersist(prepared.disk.Persist)) }()
	require.Equal(t, commit, coldStartApplied(prepared.disk))
	raw, _, rawApplied, err := recoveredRawNodeForOpen(prepared)
	require.NoError(t, err)
	require.Equal(t, commit, rawApplied)
	if withConfiguration {
		require.Contains(t, raw.Status().Config.Learners, uint64(2))
	}
	selected, err := prepared.disk.Storage.Snapshot()
	require.NoError(t, err)
	require.Empty(t, selected.Metadata.ConfState.Learners)
	last, err := prepared.disk.Storage.LastIndex()
	require.NoError(t, err)
	require.Equal(t, commit+1, last)
	value, err = st.GetAt(t.Context(), []byte("key"), 4)
	require.NoError(t, err)
	require.Equal(t, "committed", string(value))
}

func mvccSnapshotValueEntry(t *testing.T, index, term, ts uint64, value string) *raftpb.Entry {
	t.Helper()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: ts,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(term), Data: encodeProposalEnvelope(1, payload)}
}

func TestMVCCReceivedSnapshotReopensAtNewGeneration(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) { checkMVCCReceivedSnapshotReopens(t, mode == "async") })
	}
}

func checkMVCCReceivedSnapshotReopens(t *testing.T, async bool) {
	t.Helper()
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert}
	require.NoError(t, j.initialize(t.Context()))

	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	cfg.asyncMVCCStorage = async
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	require.Equal(t, async, e.storagePipeline != nil)
	snapshot := makeMVCCInstallSnapshot(t, dir, activation, e.Status().Term+1)
	require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), To: proto.Uint64(1), From: proto.Uint64(2),
		Term: proto.Uint64(snapshot.Metadata.GetTerm()), Snapshot: snapshot,
	}))
	require.Eventually(t, func() bool {
		return e.Status().AppliedIndex >= snapshotCrashIndex && !e.ReadinessState().Restoring
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, e.Close())
	require.NoError(t, st.Close())

	j = &mvccWALJournal{dir: dir, certificate: cert}
	st, cfg = openMVCCSnapshotTarget(t, dir, owner, j)
	cfg.asyncMVCCStorage = async
	defer func() { require.NoError(t, st.Close()) }()
	e, err = Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, e.Close()) }()
	require.Equal(t, uint64(snapshotCrashIndex), j.current.Boundary.SnapshotIndex)
	require.NotEqual(t, initial.Binding.Generation, j.current.Binding.Generation)
	value, err := st.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	require.Equal(t, "received", string(value))
	writeSnapshotCrashValue(t, e, "after restart", 3)
	value, err = st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, "after restart", string(value))
}

const mvccSnapshotCrashFixtureFile = "snapshot-generation-test-receipt.json"

func TestMVCCReceivedSnapshotRecoversAfterProcessCrash(t *testing.T) {
	for _, phase := range []string{"before-fsm-exchange", "after-fsm-exchange", "after-wal-exchange", "async-fsm-exchange", "committed-tail-exchange", "learner-fsm-exchange"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			seedMVCCReceivedCrashFixture(t, dir)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCReceivedSnapshotCrashChild$")
			cmd.Env = append(os.Environ(), "ELASTICKV_TEST_SNAPSHOT_CRASH_DIR="+dir, "ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE="+phase)
			out, err := cmd.CombinedOutput()
			var killed *exec.ExitError
			require.ErrorAs(t, err, &killed, "%s", out)
			state, ok := killed.Sys().(syscall.WaitStatus)
			require.True(t, ok)
			require.Equal(t, syscall.SIGKILL, state.Signal(), "%s", out)
			checkMVCCReceivedCrashRecovery(t, dir, phase)
			checkMVCCReceivedCrashRecovery(t, dir, phase)
		})
	}
}

func TestMVCCReceivedSnapshotCrashChild(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	if dir == "" {
		t.Skip("requires the snapshot generation crash fixture")
	}
	interruptMVCCReceivedSnapshot(t, dir, os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE"))
}

func TestMVCCReceivedSnapshotGenerationPowerCut(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	phase := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE")
	switch os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT") {
	case "cut":
		require.NotEmpty(t, dir)
		require.NoError(t, os.MkdirAll(dir, 0o700))
		seedMVCCReceivedCrashFixture(t, dir)
		require.NoError(t, syncDir(filepath.Dir(dir)))
		interruptMVCCReceivedSnapshot(t, dir, phase)
	case "verify":
		require.NotEmpty(t, dir)
		checkMVCCReceivedCrashRecovery(t, dir, phase)
	default:
		t.Skip("requires the external guest power controller")
	}
}

func seedMVCCReceivedCrashFixture(t *testing.T, dir string) {
	t.Helper()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccSnapshotCrashFixtureFile, mvccStartupFixture{
		Activation: activation, Receipt: receipt,
	}))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, j.initialize(t.Context()))
}

func mvccSnapshotCrashJournal(dir string, receipt mvccWALRecoveryReceipt) *mvccWALJournal {
	return &mvccWALJournal{dir: dir, certificate: mvccStartupCertificate{
		keyID: receipt.KeyID, binding: receipt.Binding, receipt: receipt, key: testMVCCReceiptKey,
	}}
}

func interruptMVCCReceivedSnapshot(t *testing.T, dir, phase string) {
	t.Helper()
	require.Contains(t, []string{"before-fsm-exchange", "after-fsm-exchange", "after-wal-exchange", "async-fsm-exchange", "committed-tail-exchange", "learner-fsm-exchange"}, phase)
	var fixture mvccStartupFixture
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccSnapshotCrashFixtureFile, &fixture))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	j := mvccSnapshotCrashJournal(dir, fixture.Receipt)
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	var enrollment []raftengine.LearnerSnapshotRequest
	if phase == "learner-fsm-exchange" {
		request := learnerPowerCutRequest(fixture)
		enrollment = append(enrollment, request)
		writePendingLearnerRequest(t, st, fixture.Receipt.Boundary.Commit, request)
		cfg.Peers = learnerPowerCutPeers(cfg.LocalAddress)
	}
	restorer, ok := cfg.StateMachine.(raftengine.SnapshotGenerationRestorer)
	require.True(t, ok)
	fsm := mvccSnapshotCrashRestorer{StateMachine: cfg.StateMachine, restorer: restorer, phase: phase, dir: dir, t: t,
		LearnerSnapshotConfigurationAware: testutil.RequireType[raftengine.LearnerSnapshotConfigurationAware](t, cfg.StateMachine)}
	if phase == "async-fsm-exchange" {
		cfg.StateMachine, cfg.asyncMVCCStorage = fsm, true
		e, err := Open(t.Context(), cfg)
		require.NoError(t, err)
		term := e.Status().Term + 1
		snapshot := makeMVCCInstallSnapshot(t, dir, fixture.Activation, term)
		require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2),
			To: proto.Uint64(1), Term: proto.Uint64(term), Snapshot: snapshot}))
		select {
		case <-e.Done():
			t.Fatalf("asynchronous receiver stopped before power cut: %v", e.Err())
		case <-t.Context().Done():
			t.Fatal("asynchronous receiver did not reach the power cut")
		}
	}
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName),
		storage: prepared.disk.Storage, persist: prepared.disk.Persist, peers: map[uint64]Peer{peer.NodeID: peer},
		fsm: fsm, raftCutoverIndex: orInertCutover(nil), nodeID: prepared.cfg.NodeID,
	}
	term := j.current.Boundary.Term + 1
	snapshot := makeMVCCInstallSnapshot(t, dir, fixture.Activation, term, enrollment...)
	if len(enrollment) != 0 {
		e.peers = makeSnapshotPeerMap(cfg.Peers)
		snapshot.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{2}, Learners: []uint64{1}}
	}
	ready := etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(snapshotCrashIndex)},
	}
	if phase == "committed-tail-exchange" {
		ready.Commit = proto.Uint64(snapshotCrashIndex + 1)
		ready.Entries = []*raftpb.Entry{mvccSnapshotValueEntry(t, snapshotCrashIndex+1, term, 3, "committed")}
	}
	require.NoError(t, e.installReceivedMVCCReady(ready))
	t.Fatal("snapshot generation crash point was not reached")
}

func (s mvccSnapshotCrashRestorer) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error,
) error {
	if s.phase == "before-fsm-exchange" {
		stopSnapshotCrashProcess()
	}
	restorer, ok := s.StateMachine.(raftengine.SnapshotGenerationTailRestorer)
	require.True(s.t, ok)
	return restorer.RestoreRaftSnapshotGenerationTail(r, index, commit, stamp, apply, func() error {
		if s.phase == "after-wal-exchange" {
			require.NoError(s.t, atomicdir.Exchange(filepath.Join(s.dir, walDirName), filepath.Join(s.dir, mvccReceivedWALDir)))
			require.NoError(s.t, syncDir(s.dir))
		}
		stopSnapshotCrashProcess()
		return complete()
	})
}

type mvccSnapshotCrashRestorer struct {
	StateMachine
	raftengine.LearnerSnapshotConfigurationAware
	restorer raftengine.SnapshotGenerationRestorer
	phase    string
	dir      string
	t        *testing.T
}

func (s mvccSnapshotCrashRestorer) RestoreRaftSnapshotGeneration(r io.Reader, index uint64, stamp []byte, complete func() error) error {
	if s.phase == "before-fsm-exchange" {
		stopSnapshotCrashProcess()
	}
	return s.restorer.RestoreRaftSnapshotGeneration(r, index, stamp, func() error {
		if s.phase == "after-wal-exchange" {
			// Exercise the on-disk state after the atomic WAL exchange and
			// before the receipt replacement. A process stop releases the
			// old WAL inode's lock just as in the live installation.
			require.NoError(s.t, atomicdir.Exchange(filepath.Join(s.dir, walDirName), filepath.Join(s.dir, mvccReceivedWALDir)))
			require.NoError(s.t, syncDir(s.dir))
		}
		stopSnapshotCrashProcess()
		return complete()
	})
}

func checkMVCCReceivedCrashRecovery(t *testing.T, dir, phase string) {
	t.Helper()
	var fixture mvccStartupFixture
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccSnapshotCrashFixtureFile, &fixture))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	j := mvccSnapshotCrashJournal(dir, fixture.Receipt)
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	defer func() { require.NoError(t, st.Close()) }()
	if phase == "learner-fsm-exchange" {
		checkLearnerAfterPowerCut(t, cfg, fixture)
		return
	}
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, e.Close()) }()
	if phase == "before-fsm-exchange" {
		value, err := st.GetAt(t.Context(), []byte("key"), 1)
		require.NoError(t, err)
		require.Equal(t, "before", string(value))
		require.Equal(t, fixture.Receipt.Binding, j.current.Binding)
	} else {
		value, err := st.GetAt(t.Context(), []byte("key"), 3)
		require.NoError(t, err)
		if phase == "committed-tail-exchange" {
			require.Equal(t, "committed", string(value))
		} else {
			require.Equal(t, "received", string(value))
		}
		require.Equal(t, uint64(snapshotCrashIndex), j.current.Boundary.SnapshotIndex)
		require.NotEqual(t, fixture.Receipt.Binding, j.current.Binding)
	}
	require.NoDirExists(t, filepath.Join(dir, mvccReceivedWALDir))
	require.NoDirExists(t, filepath.Join(dir, atomicdir.SnapshotGenerationSwapDir))
}

func openMVCCSnapshotTarget(t *testing.T, dir string, owner *RaftDirectoryOwnership, j *mvccWALJournal, opts ...kv.FSMOption) (store.MVCCStore, OpenConfig) {
	t.Helper()
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	// The fixture has already authenticated the activation; the journal
	// supplies the selected boundary before the FSM can use it.
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, _ store.MVCCActivation, _ uint64) ([32]byte, error) {
		return j.current.Tag, nil
	})
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), append(opts, verify)...), nil)
	cfg.directoryOwnership, cfg.mvccWALJournal = owner, j
	return st, cfg
}

func makeMVCCInstallSnapshot(t *testing.T, dir string, activation store.MVCCActivation, term uint64,
	requests ...raftengine.LearnerSnapshotRequest,
) *raftpb.Snapshot {
	t.Helper()
	return makeMVCCInstallSnapshotAt(t, dir, activation, snapshotCrashIndex, term, requests...)
}

func makeMVCCInstallSnapshotAt(t *testing.T, dir string, activation store.MVCCActivation, index, term uint64,
	requests ...raftengine.LearnerSnapshotRequest,
) *raftpb.Snapshot {
	t.Helper()
	return makeMVCCInstallSnapshotWithControl(t, dir, activation, index, term, nil, requests...)
}

func makeMVCCInstallSnapshotWithControl(t *testing.T, dir string, activation store.MVCCActivation, index, term uint64,
	stageControl func(store.MVCCStore), requests ...raftengine.LearnerSnapshotRequest,
) *raftpb.Snapshot {
	t.Helper()
	source, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	replay, ok := source.(store.RaftEntryApplier)
	require.True(t, ok)
	marker, ok := source.(store.MVCCActivationStore)
	require.True(t, ok)
	require.NoError(t, replay.ApplyRaftEntry(t.Context(), activation.Index, func(ctx context.Context) error {
		return marker.StageMVCCActivation(ctx, activation)
	}))
	require.NoError(t, source.PutAt(t.Context(), []byte("key"), []byte("received"), 2, 0))
	for _, request := range requests {
		change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(request.Peer)})
		require.NoError(t, err)
		identity := raftengine.NewAppliedEntryIdentity(request.AddedIndex, term, int32(raftpb.EntryConfChange), change)
		body, err := json.Marshal(identity)
		require.NoError(t, err)
		key := []byte(store.RaftControlReceiptKeyPrefix + "mvcc/learner-add-identity/v1/" + strconv.FormatUint(request.Peer, 10))
		metadata := testutil.RequireType[store.RaftControlMetadataStore](t, source)
		require.NoError(t, replay.ApplyRaftEntry(t.Context(), request.AddedIndex, func(ctx context.Context) error {
			return metadata.StageRaftControlMetadata(ctx, key, body)
		}))
	}
	if stageControl != nil {
		stageControl(source)
	}
	if len(requests) != 0 {
		writeLearnerInstallState(t, source, index, requests, nil)
	}
	clock := kv.NewHLC()
	clock.SetPhysicalCeiling(snapshotCrashCeiling)
	handle, err := kv.NewKvFSMWithHLC(source, clock).Snapshot()
	require.NoError(t, err)
	crc, err := writeFSMSnapshotFile(handle, filepath.Join(dir, fsmSnapDirName), index)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	return &raftpb.Snapshot{Data: encodeSnapshotToken(index, crc), Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(index), Term: proto.Uint64(term), ConfState: &raftpb.ConfState{Voters: []uint64{1}},
	}}
}
