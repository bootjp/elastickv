package etcd

import (
	"context"
	"encoding/json"
	"errors"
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
	onRead     func()
	missing    bool
	err        error
}

func (c activationReceiptCandidate) MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error) {
	if c.onRead != nil {
		c.onRead()
	}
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
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{missing: true}),
		"differs from authenticated Raft receipt")
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{}),
		"differs from authenticated Raft receipt")
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: identity, missing: true}),
		"differs from authenticated Raft receipt")
	require.ErrorIs(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{missing: true, err: io.ErrUnexpectedEOF}),
		io.ErrUnexpectedEOF)
	for _, tc := range []struct {
		name   string
		change func(*raftengine.MVCCActivationIdentity)
	}{
		{"group", func(id *raftengine.MVCCActivationIdentity) { id.Group++ }},
		{"lineage", func(id *raftengine.MVCCActivationIdentity) { id.Lineage[0] ^= 1 }},
		{"index", func(id *raftengine.MVCCActivationIdentity) { id.Index++ }},
		{"term", func(id *raftengine.MVCCActivationIdentity) { id.Term++ }},
		{"digest", func(id *raftengine.MVCCActivationIdentity) { id.Digest[0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := identity
			tc.change(&other)
			require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(activationReceiptCandidate{activation: other}),
				"differs from authenticated Raft receipt")
		})
	}
}

func TestReceivedSnapshotUsesSelectedActivationJournal(t *testing.T) {
	t.Parallel()
	first, next := &mvccWALJournal{}, &mvccWALJournal{}
	first.certificate.receipt.Activation.Index = 42
	next.certificate.receipt.Activation.Index = 43
	native := &nativeRaftStorage{mvccJournal: first}
	e := &Engine{persist: native}
	// Switch synchronously inside the reader to distinguish a second lookup
	// in the same check from a fresh lookup on the next call.
	candidate := activationReceiptCandidate{
		activation: raftengine.MVCCActivationIdentity{Index: 43},
		onRead:     func() { native.mvccJournal = next },
	}
	require.ErrorContains(t, e.verifyReceivedCandidateMVCCActivation(candidate),
		"differs from authenticated Raft receipt")
	require.Same(t, next, native.mvccJournal)
	require.NoError(t, e.verifyReceivedCandidateMVCCActivation(candidate))
}

type baseOnlySnapshotRestorer struct {
	StateMachine
	called bool
}

func (s *baseOnlySnapshotRestorer) RestoreRaftSnapshotGeneration(io.Reader, uint64, []byte, func() error) error {
	s.called = true
	return io.ErrUnexpectedEOF
}

type recordingActivationCandidate struct {
	activationReceiptCandidate
	raftengine.ApplyEntryIdentityAware
	applied func()
}

func (c recordingActivationCandidate) Apply(data []byte) any {
	result := c.StateMachine.Apply(data)
	c.applied()
	return result
}

type failingActivationRestorer struct {
	*baseOnlySnapshotRestorer
	tail      raftengine.SnapshotGenerationTailRestorer
	t         *testing.T
	steps     []string
	readErr   error
	completed bool
}

func (s *failingActivationRestorer) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(StateMachine) error, complete func() error,
) error {
	return s.tail.RestoreRaftSnapshotGenerationTail(r, index, commit, stamp, func(candidate StateMachine) error {
		return apply(recordingActivationCandidate{
			activationReceiptCandidate: activationReceiptCandidate{
				StateMachine: candidate, err: s.readErr,
				onRead: func() { s.steps = append(s.steps, "read") },
			},
			ApplyEntryIdentityAware: testutil.RequireType[raftengine.ApplyEntryIdentityAware](s.t, candidate),
			applied:                 func() { s.steps = append(s.steps, "apply") },
		})
	}, func() error {
		s.completed = true
		return complete()
	})
}

type activationFailureCase struct {
	name      string
	second    bool
	withTail  bool
	wantSteps []string
}

func TestReceivedSnapshotRequiresActivationCheckBeforeExchange(t *testing.T) {
	for _, tc := range []activationFailureCase{
		{name: "base only"},
		{name: "no tail", wantSteps: []string{"read"}},
		{name: "committed tail", withTail: true, wantSteps: []string{"apply", "read"}},
		{name: "second base only", second: true},
		{name: "second no tail", second: true, wantSteps: []string{"read"}},
		{name: "second committed tail", second: true, withTail: true, wantSteps: []string{"apply", "read"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("sync", func(t *testing.T) { checkSnapshotActivationFailure(t, tc, false) })
			t.Run("async", func(t *testing.T) { checkSnapshotActivationFailure(t, tc, true) })
		})
	}
}

func checkSnapshotActivationFailure(t *testing.T, tc activationFailureCase, async bool) {
	t.Helper()
	dir := t.TempDir()
	activation, receipt := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	j := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, j.initialize(t.Context()))
	st, cfg := openMVCCSnapshotTarget(t, dir, owner, j)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closePersist(prepared.disk.Persist)) })

	peer := prepared.peers[0]
	e := &Engine{dataDir: dir, fsmSnapDir: filepath.Join(dir, fsmSnapDirName), fsm: cfg.StateMachine,
		snapshotRawConfig: prepared.cfg, storage: prepared.disk.Storage, persist: prepared.disk.Persist,
		peers: map[uint64]Peer{peer.NodeID: peer}, raftCutoverIndex: orInertCutover(nil), nodeID: peer.NodeID}
	term := j.current.Boundary.Term + 1
	index := uint64(snapshotCrashIndex)
	applied := coldStartApplied(prepared.disk)
	require.NotZero(t, applied)
	e.applied = applied
	e.appliedIndex.Store(applied)
	wantValue := "before"
	if tc.second {
		// Publish a real voter generation first. Its receipt cannot authenticate
		// the next candidate, even when the next Ready has no committed tail.
		applied = index + 1
		wantValue = "first install"
		first := makeMVCCInstallSnapshotAt(t, dir, activation, index, term)
		require.NoError(t, e.installReceivedMVCCReady(etcdraft.Ready{
			Snapshot:  first,
			Entries:   []*raftpb.Entry{mvccSnapshotValueEntry(t, applied, term, 3, wantValue)},
			HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(applied)},
		}))
		require.NotNil(t, j.received)
		require.Equal(t, applied, e.AppliedIndex())
		index = applied + 1
		term++
	}
	require.Less(t, applied, index)
	snapshot := makeMVCCInstallSnapshotAt(t, dir, activation, index, term)
	fsm := &baseOnlySnapshotRestorer{StateMachine: cfg.StateMachine}
	e.fsm = fsm
	var failing *failingActivationRestorer
	if tc.wantSteps != nil {
		failing = &failingActivationRestorer{
			baseOnlySnapshotRestorer: fsm,
			t:                        t,
			tail:                     testutil.RequireType[raftengine.SnapshotGenerationTailRestorer](t, cfg.StateMachine),
			readErr:                  errors.New("candidate activation unavailable"),
		}
		e.fsm = failing
	}
	generation := j.current.Binding.Generation
	require.Same(t, j, e.authenticatedMVCCJournal())
	commit := snapshotIndex(snapshot)
	var entries []*raftpb.Entry
	if tc.withTail {
		commit++
		entries = []*raftpb.Entry{mvccSnapshotValueEntry(t, commit, term, 4, "candidate")}
	}
	rd := etcdraft.Ready{Snapshot: snapshot, Entries: entries,
		HardState: &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(commit)}}
	if async {
		// The pipeline owner must drain both workers before the install.
		e.storagePipeline = &engineStoragePipeline{persist: e.persist}
		e.snapshotTransition.Store(true)
		err = e.handleBorrowedPipelineReady(rd)
	} else {
		err = e.installReceivedMVCCReady(rd)
	}
	if failing != nil {
		require.ErrorIs(t, err, failing.readErr)
		require.Equal(t, tc.wantSteps, failing.steps)
		require.False(t, failing.completed)
	} else {
		require.ErrorContains(t, err, "FSM cannot apply a committed tail in a snapshot candidate")
	}
	value, err := st.GetAt(t.Context(), []byte("key"), 4)
	require.NoError(t, err)
	require.Equal(t, wantValue, string(value))
	require.False(t, fsm.called)
	require.Equal(t, generation, j.current.Binding.Generation)
	require.Equal(t, applied, e.applied)
	require.Equal(t, applied, e.AppliedIndex())
}

type learnerActivationCandidate struct {
	StateMachine
	request raftengine.LearnerSnapshotRequest
	entry   raftengine.AppliedEntryIdentity
	steps   []string
}

func (c *learnerActivationCandidate) VerifyMVCCLearnerSnapshot(_ context.Context, request raftengine.LearnerSnapshotRequest,
	entry raftengine.AppliedEntryIdentity,
) error {
	if request != c.request || entry != c.entry {
		return errMVCCPeerParticipation
	}
	c.steps = append(c.steps, "enrollment")
	return nil
}

func (c *learnerActivationCandidate) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	c.steps = append(c.steps, "participation")
	return []raftengine.LearnerSnapshotRequest{c.request}, nil
}

func (c *learnerActivationCandidate) MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error) {
	c.steps = append(c.steps, "read")
	return raftengine.MVCCActivationIdentity{}, false, io.ErrUnexpectedEOF
}

// Even when the learner reuses its proof, each candidate needs its own activation check.
func checkLearnerActivationFailure(t *testing.T, e *Engine, snap *raftpb.Snapshot,
	candidate *learnerActivationCandidate, wantSteps ...string,
) {
	t.Helper()
	waiting, applied := e.awaitingMVCCLearner.Load(), e.AppliedIndex()
	proof := e.durableLearnerInstall()
	request, err := e.expectedLearnerInstall(t.Context(), snap, nil)
	require.NoError(t, err)
	require.Equal(t, &candidate.request, request)
	rd := etcdraft.Ready{Snapshot: snap, HardState: &raftpb.HardState{Term: snap.Metadata.Term, Commit: snap.Metadata.Index}}
	install := receivedSnapshotInstall{ready: rd}
	err = e.verifyAndApplyReceivedCandidate(candidate, &install, waiting, request)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, wantSteps, candidate.steps)
	require.Same(t, waiting, e.awaitingMVCCLearner.Load())
	require.Equal(t, applied, e.AppliedIndex())
	require.Equal(t, proof, e.durableLearnerInstall())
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

func TestReceivedSnapshotRequiresStorageAndGenerationRestorer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		engine *Engine
	}{
		{"missing native storage", &Engine{persist: &asyncAppendRecordingStorage{}, fsm: &baseOnlySnapshotRestorer{}}},
		{"missing generation restorer", &Engine{persist: &nativeRaftStorage{mvccJournal: &mvccWALJournal{}}, fsm: &fakeStateMachine{}}},
		{"missing both", &Engine{persist: &asyncAppendRecordingStorage{}, fsm: &fakeStateMachine{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := &snapshotRouteCandidate{}
			tc.engine.snapshotRoutes = routes
			snapshot := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(3)}}
			err := tc.engine.installReceivedMVCCReady(etcdraft.Ready{Snapshot: snapshot})
			require.ErrorIs(t, err, errMVCCSnapshotGenerationRequired)
			require.Same(t, routes, tc.engine.snapshotRoutes)
		})
	}
}

func TestNativeStorageOptionalAndRequiredPaths(t *testing.T) {
	t.Parallel()
	plain := &asyncAppendRecordingStorage{}
	require.False(t, hasMVCCWALJournal(plain))
	require.NoError(t, authorizeMVCCApply(plain, 0, []*raftpb.Entry{{}}))

	first := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(3)}}
	next := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(4)}}
	require.NoError(t, saveReadySnapshot(plain, first, nil))
	require.Equal(t, []string{"snapshot"}, plain.operations)
	require.ErrorContains(t, saveReadySnapshot(plain, next, []Peer{{NodeID: 1}}),
		"peer inventory requires native storage")
	require.Equal(t, []string{"snapshot"}, plain.operations)
	require.Equal(t, uint64(3), snapshotIndex(plain.snapshot))

	ready := etcdraft.Ready{HardState: &raftpb.HardState{Commit: proto.Uint64(4)}}
	require.ErrorContains(t, persistReadyWithRoutes(plain, ready, nil, []walVerifiedRoute{}),
		"verified routes require native storage")
	require.Equal(t, []string{"snapshot"}, plain.operations)
	require.NoError(t, persistReadyWithRoutes(plain, ready, nil, nil))
	require.Equal(t, []string{"snapshot", "save"}, plain.operations)
	require.Equal(t, uint64(4), plain.hardState.GetCommit())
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
		t.Run(mode, func(t *testing.T) { checkMVCCReceivedSnapshotReopens(t, mode == "async", false) })
	}
}

func TestMVCCWALV2ReceivedSnapshot(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) { checkMVCCReceivedSnapshotReopens(t, mode == "async", true) })
	}
}

func checkMVCCReceivedSnapshotReopens(t *testing.T, async, observed bool) {
	t.Helper()
	dir := t.TempDir()
	activation, initial := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cert := mvccStartupCertificate{keyID: initial.KeyID, key: testMVCCReceiptKey, binding: initial.Binding, receipt: initial}
	j := &mvccWALJournal{dir: dir, certificate: cert, experimentalV2: observed}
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
	if observed {
		checkReceivedWALInspection(t, e, initial.Binding)
	}
	require.NoError(t, e.Close())
	require.NoError(t, st.Close())

	j = &mvccWALJournal{dir: dir, certificate: cert, experimentalV2: observed}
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

func checkReceivedWALInspection(t *testing.T, e *Engine, before mvccWALRecoveryBinding) {
	t.Helper()
	native, ok := nativeStorageFor(e.persist)
	require.True(t, ok)
	native.mu.Lock()
	defer native.mu.Unlock()
	w := native.scrub
	require.NotNil(t, w)
	current := native.mvccJournal.current
	require.NotEqual(t, before.Generation, current.Binding.Generation)
	w.lastVerified = time.Now().Add(-w.policy.maxAge)
	require.NoError(t, native.checkBudgetLocked(t.Context(), nil))
	require.NotNil(t, w.firstScan)
	require.Equal(t, current.Binding.Generation, w.firstScan.Binding.Generation)
	require.GreaterOrEqual(t, w.firstScan.Boundary.Commit, uint64(snapshotCrashIndex))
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
