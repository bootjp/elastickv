package etcd

import (
	"context"
	"crypto/ed25519"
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
)

func TestProtectedLearnerAddAppliesAndReplays(t *testing.T) {
	root := t.TempDir()
	prepareProtectedMVCCFixture(t, root)
	const peerID, address = "new-learner", "127.0.0.1:7012"
	candidate := raftbootstrap.Member{ID: DeriveNodeID(peerID), Address: address, PublicKeyDigest: [32]byte{2}}
	var index, previous uint64
	var original raftengine.ProtectedLearnerAdd
	reserving := true
	reserveCtx, cancelReserve := context.WithCancel(t.Context())
	defer cancelReserve()
	configure := func(cfg OpenConfig, _ raftengine.StateMachine, st store.MVCCStore, fixture protectedMVCCFixture) OpenConfig {
		id := cfg.NativeIdentity.Identity
		if reserving {
			seedProtectedLearnerPolicy(t, st, fixture)
		}
		_, candidateKey, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		localKey := ed25519.PrivateKey(fixture.Key)
		cfg.peerMVCCAuth, err = NewMVCCPeerAuthentication(id.Group, id.Cluster, cfg.NodeID, localKey, map[uint64][]byte{
			cfg.NodeID: localKey[ed25519.SeedSize:], candidate.ID: candidateKey[ed25519.SeedSize:],
		})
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
		added, err := e.AddLearner(ctx, peerID, address, previous)
		require.NoError(t, err)
		if index == 0 {
			index = added
		}
		require.Equal(t, index, added)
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
		if original.Entry.Index != 0 {
			require.Equal(t, original, r)
		} else {
			original = r
		}
	}
	t.Setenv(snapshotEveryEnvVar, "1000000")
	withProtectedMVCCFixture(t, root, false, configure, check)
	reserving = false
	withProtectedMVCCFixture(t, root, false, configure, check)
	withProtectedMVCCFixture(t, root, false, configure, check)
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
