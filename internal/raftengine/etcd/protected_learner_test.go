package etcd

import (
	"context"
	"crypto/ed25519"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

const protectedLearnerCrashDir = "ELASTICKV_TEST_PROTECTED_LEARNER_CRASH_DIR"

func TestProtectedLearnerAddAppliesAndReplays(t *testing.T) {
	root := os.Getenv(protectedLearnerCrashDir)
	crashing := root != ""
	if !crashing {
		root = t.TempDir()
		prepareProtectedMVCCFixture(t, root)
	}
	const peerID, address = "new-learner", "127.0.0.1:7012"
	candidate := raftbootstrap.Member{ID: DeriveNodeID(peerID), Address: address, PublicKeyDigest: [32]byte{2}}
	seed := [ed25519.SeedSize]byte{2}
	candidateKey := ed25519.NewKeyFromSeed(seed[:])
	var candidateAuth *MVCCPeerAuthentication
	var index, previous uint64
	var original raftengine.ProtectedLearnerAdd
	reserving := !crashing
	reserveCtx, cancelReserve := context.WithCancel(t.Context())
	defer cancelReserve()
	configure := func(cfg OpenConfig, _ raftengine.StateMachine, st store.MVCCStore, fixture protectedMVCCFixture) OpenConfig {
		id := cfg.NativeIdentity.Identity
		if reserving {
			seedProtectedLearnerPolicy(t, st, fixture)
		}
		localKey := ed25519.PrivateKey(fixture.Key)
		keys := map[uint64][]byte{
			cfg.NodeID: localKey[ed25519.SeedSize:], candidate.ID: candidateKey[ed25519.SeedSize:],
		}
		var err error
		cfg.peerMVCCAuth, err = NewMVCCPeerAuthentication(id.Group, id.Cluster, cfg.NodeID, localKey, keys)
		require.NoError(t, err)
		candidateAuth, err = NewMVCCPeerAuthentication(id.Group, id.Cluster, candidate.ID, candidateKey, keys)
		require.NoError(t, err)
		cfg = configureProtectedLearnerTestAdmission(t, cfg, st, func() {
			if reserving {
				cancelReserve()
			}
		})
		cfg.ProtectedLearnerCandidate = func(_ context.Context, id, gotAddress string, _ uint64) (raftbootstrap.Member, error) {
			if id != peerID || gotAddress != address {
				return raftbootstrap.Member{}, raftengine.ErrNativeAdmissionDenied
			}
			return candidate, nil
		}
		return cfg
	}
	check := func(e *Engine, st store.MVCCStore) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, e.WaitStarted(ctx))
		require.Eventually(t, func() bool { return e.State() == raftengine.StateLeader }, 5*time.Second, 10*time.Millisecond)
		if reserving {
			previous = e.Status().ConfigurationIndex
			_, err := e.AddLearner(ctx, peerID, "127.0.0.1:7999", previous)
			require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
			_, err = e.AddLearner(reserveCtx, peerID, address, previous)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, previous, e.Status().ConfigurationIndex)
			return
		}
		if crashing {
			previous = e.Status().ConfigurationIndex
		}
		added, err := e.AddLearner(ctx, peerID, address, previous)
		require.NoError(t, err)
		checkProtectedLearnerAddResult(t, e, st, ctx, peerID, candidate, candidateAuth, added,
			crashing, &index, &original)
	}
	t.Setenv(snapshotEveryEnvVar, "1000000")
	withProtectedMVCCFixture(t, root, false, configure, check)
	if crashing {
		t.Fatal("process survived the injected crash")
	}
	crashAfterProtectedLearnerAdd(t, root)
	reserving = false
	withProtectedMVCCFixture(t, root, false, configure, check)
	withProtectedMVCCFixture(t, root, false, configure, check)
}

func checkProtectedLearnerAddResult(t *testing.T, e *Engine, st store.MVCCStore, ctx context.Context,
	peerID string, candidate raftbootstrap.Member, candidateAuth *MVCCPeerAuthentication, added uint64,
	crashing bool, index *uint64, original *raftengine.ProtectedLearnerAdd,
) {
	t.Helper()
	if *index == 0 {
		*index = added
	}
	require.Equal(t, *index, added)
	r, found, err := e.ReadProtectedLearnerAddForMember(ctx, candidate.ID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, candidate, r.Change.Candidate)
	require.Equal(t, added, r.Entry.Index)
	require.Less(t, r.Change.ID.ReserveIndex, added)
	require.Equal(t, added, r.Request.AddedIndex)
	requests, err := testutil.RequireType[raftengine.LearnerSnapshotConfigurationAware](t, e.fsm).PendingLearnerSnapshots(ctx)
	require.NoError(t, err)
	require.Equal(t, []raftengine.LearnerSnapshotRequest{r.Request}, requests)
	require.Equal(t, uint64(10), st.LastCommitTS())
	_, err = e.PromoteLearner(ctx, peerID, added, 0, true)
	require.ErrorIs(t, err, raftengine.ErrNativeAdmissionDenied)
	term := e.Status().Term
	heartbeat := signedMVCCLearnerMessage(t, candidateAuth, r.Request, e.nodeID, term, raftpb.MsgHeartbeat)
	require.ErrorIs(t, e.handleTransportMessage(ctx, heartbeat), errMVCCPeerParticipation)
	response := signedMVCCLearnerMessage(t, candidateAuth, r.Request, e.nodeID, term, raftpb.MsgAppResp)
	require.NoError(t, e.verifyMVCCPeerPayload(ctx, response))
	if crashing {
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
	}
	if original.Entry.Index != 0 {
		require.Equal(t, *original, r)
	} else {
		*original = r
	}
}

func crashAfterProtectedLearnerAdd(t *testing.T, root string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProtectedLearnerAddAppliesAndReplays$")
	cmd.Env = append(os.Environ(), protectedLearnerCrashDir+"="+root)
	output, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "%s", output)
	var stopped *exec.ExitError
	require.ErrorAs(t, err, &stopped, "%s", output)
	require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, stopped.Sys()).Signal(), "%s", output)
}

func seedProtectedLearnerPolicy(t *testing.T, st store.MVCCStore, fixture protectedMVCCFixture) {
	t.Helper()
	policy, err := kv.NewBootstrapActivationPolicy(fixture.Manifest.Identity, fixture.Manifest, fixture.Activation.Index)
	require.NoError(t, err)
	key, err := kv.BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	index := fixture.Activation.Index
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
		return errors.WithStack(testutil.RequireType[store.RaftControlMetadataStore](t, st).StageRaftControlMetadata(ctx, key, raw))
	}))
}

func stateMatchesLearnerPolicy(state RecoveredState, policy raftbootstrap.PolicyRecord) bool {
	switch len(policy.Configuration.State.Learners) {
	case 0:
		return len(state.ConfState().GetLearners()) == 0
	case 1:
		return len(state.ConfState().GetLearners()) == 1 && state.ConfState().GetLearners()[0] == policy.Configuration.State.Learners[0]
	default:
		return false
	}
}

func configureProtectedLearnerTestAdmission(t *testing.T, cfg OpenConfig, st store.MVCCStore, onReserve func()) OpenConfig {
	t.Helper()
	id := cfg.NativeIdentity.Identity
	a, err := raftadmission.New(raftadmission.Config{Cluster: id.Cluster, DefaultGroup: id.Group, Groups: []uint64{id.Group},
		ValidatePayload: func(raftadmission.Kind, uint64, []byte) error { return raftadmission.ErrClosed }})
	require.NoError(t, err)
	cfg.NativeAdmission = a
	cfg.AdmissionChanged = func() {}
	var generation uint64
	cfg.RecoveredAdmission = func(state RecoveredState) error {
		policy, err := kv.LoadAppliedBootstrapPolicy(context.Background(), st, id, state.AppliedIndex())
		if err != nil {
			return err
		}
		if policy.Configuration.Index != state.ConfigurationIndex() || !stateMatchesLearnerPolicy(state, policy) {
			return raftbootstrap.ErrInconsistent
		}
		ticket, err := a.Ticket(id.Group)
		if err != nil {
			return err
		}
		generation++
		err = a.PublishRecovery(ticket, policy, generation, raftadmission.RegistrationNotConfigured)
		if err == nil && policy.Reservation != nil {
			onReserve()
		}
		return err
	}
	return cfg
}
