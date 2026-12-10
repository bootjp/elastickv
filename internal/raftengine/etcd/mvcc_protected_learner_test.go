package etcd

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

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
	restarting := mode == "verify" || mode == "verify-genesis"
	if !restarting {
		prepareProtectedMVCCFixture(t, leaderDir)
		openProtectedMVCCFixture(t, leaderDir, false)
	}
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
		require.NoError(t, ProvisionProtectedMVCCLearner(ctx, dir, provisionDir, owner, request, activation, nil, scope))
		// Replay startup after the genesis WAL rename and before its
		// introduction has been marked durable in the external provision.
		require.NoError(t, os.Rename(filepath.Join(dir, mvccLearnerInitialWAL), filepath.Join(dir, walDirName)))
		if mode == "cut-genesis" {
			stopSnapshotCrashProcess()
		}
	}
	recovery, err := OpenMVCCRecovery(dir, provisionDir, request.Group, request.Peer, owner)
	require.NoError(t, err)
	id, err := recovery.ProtectedLearnerIdentity(scope)
	require.NoError(t, err)
	wrong := scope
	wrong.member.PublicKeyDigest[0] ^= 1
	_, err = recovery.ProtectedLearnerIdentity(wrong)
	require.Error(t, err)

	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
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
	cfg := OpenConfig{GroupID: request.Group, NodeID: request.Peer, LocalID: "n2", LocalAddress: member.Address,
		Peers: []Peer{{NodeID: original.ID, ID: "n1", Address: original.Address},
			{NodeID: member.ID, ID: "n2", Address: member.Address, Suffrage: SuffrageLearner}},
		DataDir: dir, StateMachine: fsm, JoinAsLearner: true, directoryOwnership: owner, mvccWALJournal: recovery.journal,
		peerMVCCAuth: learner, NativeIdentity: &id, NativeAdmission: fixtureNativeAdmission{},
		RecoveredAdmission: func(state RecoveredState) error {
			checked, err := kv.LoadAppliedBootstrapPolicy(ctx, st, id.Identity, state.AppliedIndex())
			if err == nil {
				recovered.Store(checked.LastConfigurationIndex)
			}
			return err
		}}
	engine, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, engine.Close()) }()
	require.NoError(t, engine.WaitStarted(ctx))
	if mode != "verify" {
		require.Zero(t, recovered.Load())
		require.Zero(t, engine.AppliedIndex())
		submitProtectedLearnerFixtureSnapshot(t, engine, source, floor, member, request, leader)
		require.Eventually(t, func() bool { return recovered.Load() == request.AddedIndex }, 4*time.Second, 10*time.Millisecond)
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
	if mode == "verify" {
		openProtectedMVCCFixture(t, leaderDir, false)
	}
}

// This fixture enters the serial Raft engine after its transport boundary.
// Protected membership policy is staged as input because the protected
// membership controller and catch-up grant issuer are independent of recovery.
func submitProtectedLearnerFixtureSnapshot(t *testing.T, engine *Engine, source protectedMVCCFixture, floor raftbootstrap.Floor,
	member raftbootstrap.Member, request raftengine.LearnerSnapshotRequest, leader *MVCCPeerAuthentication,
) {
	t.Helper()
	ctx := t.Context()
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "snapshot.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	manifest := source.Manifest
	policy, err := kv.NewBootstrapActivationPolicy(manifest.Identity, manifest, floor.ActivationIndex)
	require.NoError(t, err)
	policy.Generation, policy.LastConfigurationIndex = floor.Generation, request.AddedIndex
	policy.Configuration.Index = request.AddedIndex
	policy.Configuration.Members = append(policy.Configuration.Members, member)
	policy.Configuration.State.Learners = []uint64{member.ID}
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
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(ctx, request.AddedIndex-1, func(ctx context.Context) error {
		if err := metadata.StageRaftControlMetadata(ctx, policyKey, rawPolicy); err != nil {
			return err
		}
		return metadata.StageRaftControlMetadata(ctx, manifestKey, rawManifest)
	}))
	writePendingLearnerRequest(t, st, request.AddedIndex, request)
	require.NoError(t, testutil.RequireType[raftengine.AppliedConfigurationAware](t, kv.NewKvFSMWithHLC(st, nil)).RecordAppliedConfiguration(request.AddedIndex))
	sourceFSM := kv.NewKvFSMWithHLC(st, kv.NewHLC())
	waiting := *engine.awaitingMVCCLearner.Load()
	conf := &raftpb.ConfState{Voters: policy.Configuration.State.Voters, Learners: []uint64{member.ID}}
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
	handle, err := sourceFSM.Snapshot()
	require.NoError(t, err)
	crc, err := writeFSMSnapshotFile(handle, engine.fsmSnapDir, request.Minimum)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	term := source.Activation.Term + 1
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(manifest.Configuration.Members[0].ID),
		To: proto.Uint64(member.ID), Term: proto.Uint64(term), Snapshot: &raftpb.Snapshot{
			Data: encodeSnapshotToken(request.Minimum, crc), Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(request.Minimum), Term: proto.Uint64(term),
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
