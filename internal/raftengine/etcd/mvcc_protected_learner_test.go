package etcd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCProtectedLearnerGenerationRecovery(t *testing.T) {
	checkMVCCProtectedLearnerGeneration(t, t.TempDir(), "")
}

func TestMVCCProtectedLearnerAdmissionAbortReopens(t *testing.T) {
	root := t.TempDir()
	checkMVCCProtectedLearnerGeneration(t, root, "reject-admission")
	checkMVCCProtectedLearnerGeneration(t, root, "verify")
	checkMVCCProtectedLearnerGeneration(t, root, "verify")
}

func TestMVCCProtectedLearnerRestartsAfterPromotedSnapshot(t *testing.T) {
	checkMVCCProtectedLearnerGeneration(t, t.TempDir(), "promoted")
}

func TestMVCCProtectedLearnerGenerationPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT")
	if mode == "" {
		t.Skip("requires an external power interruption controller")
	}
	require.Contains(t, []string{"cut", "verify"}, mode)
	root := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	require.NotEmpty(t, root)
	switch os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE") {
	case "protected-learner-genesis":
		checkMVCCProtectedLearnerGeneration(t, root, mode+"-genesis")
	case "protected-learner-install":
		checkMVCCProtectedLearnerGeneration(t, root, mode)
	default:
		t.Fatal("unknown protected learner power interruption phase")
	}
}

func checkMVCCProtectedLearnerGeneration(t *testing.T, root, mode string) {
	t.Helper()
	ctx := t.Context()
	leaderDir := filepath.Join(root, "leader")
	restarting := verifyingProtectedLearnerPowerCut(mode)
	if !restarting {
		prepareProtectedMVCCFixture(t, leaderDir)
		openProtectedMVCCFixture(t, leaderDir, false)
	}
	source, floor, intent, member, scope := loadProtectedLearnerTestBaseline(t, leaderDir)
	original := source.Manifest.Configuration.Members[0]

	request := raftengine.LearnerSnapshotRequest{Group: intent.Identity.Group, Peer: member.ID, Lineage: intent.Identity.Cluster,
		AddedIndex: snapshotCrashIndex, Minimum: snapshotCrashIndex, Participation: [32]byte{9}}
	a := source.Activation
	activation := raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}
	leader, learner := waitingLearnerPeerKeys(t, request)
	dir, provisionDir := filepath.Join(root, "learner"), filepath.Join(root, "enrollment")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.MkdirAll(provisionDir, 0o700))
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	if !restarting {
		provisionProtectedLearnerTestWAL(t, dir, provisionDir, mode, owner, request, activation, scope)
	}

	recovery, err := OpenMVCCRecovery(dir, provisionDir, request.Group, request.Peer, owner)
	require.NoError(t, err)
	id, err := recovery.ProtectedLearnerIdentity(scope)
	require.NoError(t, err)
	wrong := scope
	wrong.member.PublicKeyDigest[0] ^= 1
	_, err = recovery.ProtectedLearnerIdentity(wrong)
	require.Error(t, err)

	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(dir, "fsm.db"), recovery.LearnerFSMEnrollmentBinding())
	require.NoError(t, err)
	defer func() {
		if st != nil {
			require.NoError(t, st.Close())
		}
	}()
	var backend = st
	if mode == "cut" {
		backend = waitingLearnerPowerCutStore{testutil.RequireType[waitingLearnerSnapshotStore](t, st)}
	}
	verify := kv.WithAuthenticatedMVCCStartup(func(_ context.Context, marker store.MVCCActivation, commit uint64) ([32]byte, error) {
		return recovery.VerifyStartup(marker.Group, marker.Index, marker.Term, commit, marker.Lineage, marker.EntryDigest)
	})
	fsm := kv.NewKvFSMWithHLC(backend, kv.NewHLC(), kv.WithRouteHistory(nil, request.Group), verify,
		kv.WithRaftBootstrapIdentity(intent.Identity.Cluster, intent.Identity.Group))
	var recovered atomic.Uint64
	rejected := errors.New("reject selected generation at protected admission")
	cfg := OpenConfig{GroupID: request.Group, NodeID: request.Peer, LocalID: "n2", LocalAddress: member.Address,
		Peers: []Peer{{NodeID: original.ID, ID: "n1", Address: original.Address},
			{NodeID: member.ID, ID: "n2", Address: member.Address, Suffrage: SuffrageLearner}},
		DataDir: dir, StateMachine: fsm, JoinAsLearner: true, directoryOwnership: owner, mvccWALJournal: recovery.journal,
		peerMVCCAuth: learner, NativeIdentity: &id, NativeAdmission: fixtureNativeAdmission{},
		RecoveredAdmission: func(state RecoveredState) error {
			return recordProtectedLearnerConfiguration(ctx, state, st, id, &recovered, mode, rejected)
		}}
	if mode == "" {
		snapDir := filepath.Join(dir, snapDirName)
		_, err := os.Lstat(snapDir)
		require.ErrorIs(t, err, os.ErrNotExist)
		// A dangling link also fails Stat with ENOENT, but it occupies the
		// checkpoint name and must not be accepted as a fresh directory.
		target := filepath.Join(root, "missing-target")
		require.NoError(t, os.Symlink(target, snapDir))
		_, err = Open(ctx, cfg)
		require.ErrorIs(t, err, ErrOfflineBaseline)
		link, err := os.Readlink(snapDir)
		require.NoError(t, err)
		require.Equal(t, target, link)
		require.NoError(t, os.Remove(snapDir))
		// Exercise the early selection used by PrepareGroupOpen under the
		// directory ownership already held by this fixture.
		selection, err := preparePinnedReceived(cfg, nil)
		require.NoError(t, err)
		require.Zero(t, selection.SnapshotIndex())
		require.Zero(t, selection.CommitIndex())
		require.NoError(t, selection.Close())
	}
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer func() {
		if engine != nil {
			require.NoError(t, engine.Close())
		}
	}()
	if mode == "reject-admission" {
		submitProtectedLearnerFixtureSnapshot(t, engine, source, floor, member, request, leader, false)
		checkRejectedAdmission(t, engine, st, dir, request.Minimum, rejected)
		engine = nil
		return
	}
	verifyProtectedLearnerFixtureInstall(t, engine, recovery, &recovered, dir, mode, source, floor, member, request, leader)
	if mode == "verify" {
		openProtectedMVCCFixture(t, leaderDir, false)
	}
	if mode == "promoted" {
		submitProtectedLearnerFixtureSnapshot(t, engine, source, floor, member, request, leader, true)
		require.Eventually(t, func() bool { return recovered.Load() == request.AddedIndex+1 }, 12*time.Second, 10*time.Millisecond)
		require.NoError(t, engine.Close())
		require.NoError(t, st.Close())
		engine, st = nil, nil
		recovery, err = OpenMVCCRecovery(dir, provisionDir, request.Group, request.Peer, owner)
		require.NoError(t, err)
		st, err = store.OpenWaitingRaftPebbleStore(filepath.Join(dir, "fsm.db"), recovery.LearnerFSMEnrollmentBinding())
		require.NoError(t, err)
		cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), kv.WithRouteHistory(nil, request.Group), verify,
			kv.WithRaftBootstrapIdentity(intent.Identity.Cluster, intent.Identity.Group))
		cfg.mvccWALJournal, cfg.JoinAsLearner, cfg.Peers = recovery.journal, false, nil
		engine, err = Open(ctx, cfg)
		require.NoError(t, err)
		native, _, authoritative := engine.NativeConfigurationSnapshot()
		require.True(t, authoritative)
		require.Contains(t, native.Voters, request.Peer)
		require.NotContains(t, native.Learners, request.Peer)
	}
}

func checkRejectedAdmission(t *testing.T, engine *Engine, st store.MVCCStore, dir string, commit uint64, rejected error) {
	t.Helper()
	select {
	case <-engine.Done():
	case <-time.After(15 * time.Second):
		t.Fatal("protected admission did not reject the received generation")
	}
	require.ErrorIs(t, engine.Err(), rejected)
	require.Zero(t, engine.AppliedIndex())
	require.True(t, engine.ReadinessState().Restoring)
	require.NoDirExists(t, filepath.Join(dir, atomicdir.SnapshotGenerationSwapDir))
	require.NoDirExists(t, filepath.Join(dir, mvccReceivedWALDir))
	assertReceivedStoreFenced(t, st, commit)
	require.ErrorIs(t, engine.Close(), rejected)
}

func recordProtectedLearnerConfiguration(ctx context.Context, state RecoveredState, st store.MVCCStore, id WALIdentity, recovered *atomic.Uint64, mode string, rejected error) error {
	if _, _, waiting := state.WaitingMVCCLearner(); waiting {
		return nil
	}
	reader := state.SelectedSnapshotReader()
	if reader == nil {
		var ok bool
		reader, ok = st.(raftengine.ReceivedSnapshotReader)
		if !ok {
			return store.ErrNotSupported
		}
	} else {
		if _, err := st.GetAt(ctx, []byte("key"), 1); err == nil {
			return errors.New("public store opened before protected admission")
		}
	}
	checked, err := kv.LoadAppliedBootstrapPolicyFrom(ctx, reader, id.Identity, state.AppliedIndex())
	if err != nil {
		return err
	}
	if mode == "reject-admission" && state.SelectedSnapshotReader() != nil {
		return rejected
	}
	recovered.Store(checked.LastConfigurationIndex)
	return nil
}

func verifyingProtectedLearnerPowerCut(mode string) bool {
	return mode == "verify" || mode == "verify-genesis"
}

func provisionProtectedLearnerTestWAL(t *testing.T, dir, provisionDir, mode string, owner *RaftDirectoryOwnership,
	request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity, scope MVCCProtectedLearnerBaseline,
) {
	t.Helper()
	require.NoError(t, ProvisionProtectedMVCCLearner(t.Context(), dir, provisionDir, owner, request, activation, nil, scope))
	// Replay startup after the genesis WAL rename and before its
	// introduction has been marked durable in the external provision.
	require.NoError(t, os.Rename(filepath.Join(dir, mvccLearnerInitialWAL), filepath.Join(dir, walDirName)))
	if mode == "cut-genesis" {
		stopSnapshotCrashProcess()
	}
}

func verifyProtectedLearnerFixtureInstall(t *testing.T, engine *Engine, recovery *MVCCRecovery, recovered *atomic.Uint64,
	dir, mode string, source protectedMVCCFixture, floor raftbootstrap.Floor, member raftbootstrap.Member,
	request raftengine.LearnerSnapshotRequest, leader *MVCCPeerAuthentication,
) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, engine.WaitStarted(ctx))
	if mode != "verify" {
		require.Zero(t, recovered.Load())
		require.Zero(t, engine.AppliedIndex())
		submitProtectedLearnerFixtureSnapshot(t, engine, source, floor, member, request, leader, false)
		require.Eventually(t, func() bool { return recovered.Load() == request.AddedIndex }, 15*time.Second, 10*time.Millisecond)
	}
	require.Equal(t, request.AddedIndex, recovered.Load())
	require.Equal(t, request.Minimum, engine.AppliedIndex())
	proof, ready, err := engine.PendingMVCCLearnerInstall(ctx)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, request, proof.Request)
	require.Equal(t, request.Minimum, proof.Index)
	require.Equal(t, proof.FSMGeneration, recovery.journal.current.Binding.Generation)
	_, err = os.Stat(filepath.Join(dir, "fsm.db", "ELASTICKV-MVCC-PROTECTED-MIGRATION"))
	require.ErrorIs(t, err, os.ErrNotExist)

}

func loadProtectedLearnerTestBaseline(t *testing.T, leaderDir string) (protectedMVCCFixture, raftbootstrap.Floor,
	raftbootstrap.Intent, raftbootstrap.Member, MVCCProtectedLearnerBaseline,
) {
	t.Helper()
	var source protectedMVCCFixture
	require.NoError(t, readMVCCWALJournalRecord(leaderDir, protectedMVCCFixtureFile, &source))
	manifest := source.Manifest
	floor := raftbootstrap.Floor{ActivationIndex: manifest.CommitIndex + 1, Generation: 2}
	intent := raftbootstrap.Intent{Identity: manifest.Identity, BaselineKind: raftbootstrap.Accepted,
		Baseline: manifest.Configuration, Minimum: manifest.Minimum, Floor: floor}
	member := raftbootstrap.Member{ID: 2, Address: "127.0.0.1:7002", PublicKeyDigest: [32]byte{99}}
	scope, err := VerifyMVCCProtectedLearnerBaseline(intent, manifest, member)
	require.NoError(t, err)
	original := manifest.Configuration.Members[0]
	_, err = VerifyMVCCProtectedLearnerBaseline(intent, manifest, original)
	require.Error(t, err)
	invalid := manifest
	invalid.DataDigest[0] ^= 1
	_, err = VerifyMVCCProtectedLearnerBaseline(intent, invalid, member)
	require.Error(t, err)

	return source, floor, intent, member, scope
}

// This fixture enters the serial Raft engine after its transport boundary.
// Protected membership policy is staged as input because the protected
// membership controller and catch-up grant issuer are independent of recovery.
func submitProtectedLearnerFixtureSnapshot(t *testing.T, engine *Engine, source protectedMVCCFixture, floor raftbootstrap.Floor,
	member raftbootstrap.Member, request raftengine.LearnerSnapshotRequest, leader *MVCCPeerAuthentication, promoted bool,
) {
	t.Helper()
	ctx := t.Context()
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "snapshot.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	manifest := source.Manifest
	policy, err := kv.NewBootstrapActivationPolicy(manifest.Identity, manifest, floor.ActivationIndex)
	require.NoError(t, err)
	index := request.AddedIndex
	policy.Generation = floor.Generation
	policy.Configuration.Members = append(policy.Configuration.Members, member)
	if promoted {
		index++
		policy.Generation++
		policy.Configuration.State.Voters = append(policy.Configuration.State.Voters, member.ID)
	} else {
		policy.Configuration.State.Learners = []uint64{member.ID}
	}
	policy.LastConfigurationIndex, policy.Configuration.Index = index, index
	rawPolicy, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	rawManifest, err := raftbootstrap.MarshalBaselineManifest(manifest)
	require.NoError(t, err)
	policyKey, err := kv.BootstrapPolicyMetadataKey(manifest.Identity)
	require.NoError(t, err)
	// The manifest and policy keys share the same identity suffix.
	manifestKey := append([]byte("B/activation/"), policyKey[len("P/"):]...)
	metadata := testutil.RequireType[store.RaftControlMetadataStore](t, st)
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, source.Activation.Index, func(ctx context.Context) error {
		return testutil.RequireType[store.MVCCActivationStore](t, st).StageMVCCActivation(ctx, source.Activation)
	}))
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, index-1, func(ctx context.Context) error {
		if err := metadata.StageRaftControlMetadata(ctx, policyKey, rawPolicy); err != nil {
			return err
		}
		return metadata.StageRaftControlMetadata(ctx, manifestKey, rawManifest)
	}))
	writePendingLearnerRequest(t, st, index, request)
	require.NoError(t, testutil.RequireType[raftengine.AppliedConfigurationAware](t, kv.NewKvFSMWithHLC(st, nil)).RecordAppliedConfiguration(index))
	sourceFSM := kv.NewKvFSMWithHLC(st, kv.NewHLC())
	conf := &raftpb.ConfState{Voters: policy.Configuration.State.Voters, Learners: policy.Configuration.State.Learners}
	if !promoted {
		waiting := *engine.awaitingMVCCLearner.Load()
		native := candidateNativeConfiguration(sourceFSM, conf, engine.peers)
		require.NoError(t, waiting.verifyCandidate(sourceFSM, request.Minimum, native))
		wrong := waiting
		wrong.protected.Preparation[0] ^= 1
		require.ErrorIs(t, wrong.verifyCandidate(sourceFSM, request.Minimum, native), raftbootstrap.ErrInconsistent)
		wrong = waiting
		wrong.protected.MemberKey[0] ^= 1
		require.ErrorIs(t, wrong.verifyCandidate(sourceFSM, request.Minimum, native), raftbootstrap.ErrInconsistent)
		wrong = waiting
		wrong.protected.MinimumPolicyGeneration++
		require.ErrorIs(t, wrong.verifyCandidate(sourceFSM, request.Minimum, native), raftbootstrap.ErrInconsistent)
	}
	handle, err := sourceFSM.Snapshot()
	require.NoError(t, err)
	crc, err := writeFSMSnapshotFile(handle, engine.fsmSnapDir, index)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	term := source.Activation.Term + 1
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(manifest.Configuration.Members[0].ID),
		To: proto.Uint64(member.ID), Term: proto.Uint64(term), Snapshot: &raftpb.Snapshot{
			Data: encodeSnapshotToken(index, crc), Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(index), Term: proto.Uint64(term),
				ConfState: conf,
			},
		}}
	digest, err := engine.mvccPeerSnapshotDigest(ctx, msg)
	require.NoError(t, err)
	stale, err := leader.sign(msg, mvccPeerParticipation{To: [32]byte{1}}, digest)
	require.NoError(t, err)
	require.ErrorIs(t, engine.handleTransportMessage(ctx, stale), errMVCCPeerParticipation)
	signed, err := leader.sign(msg, mvccPeerParticipation{To: request.Participation}, digest)
	require.NoError(t, err)
	require.Error(t, engine.handleTransportMessage(ctx, signed), "a signed frame by itself is not a protected session")
	require.NoError(t, engine.enqueueStep(ctx, signed))
}
