package kv

import (
	"context"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// MVCCStartupVerifier validates the activation against the authenticated
// recovery generation owned by the local Raft engine. Its digest must cover
// the synchronized WAL selected for the supplied commit.
type MVCCStartupVerifier func(context.Context, store.MVCCActivation, uint64) ([32]byte, error)

func WithAuthenticatedMVCCStartup(verify MVCCStartupVerifier) FSMOption {
	return func(f *kvFSM) { f.mvccStartupVerifier = verify }
}

func (f *kvFSM) RequiresPreCampaignRecovery() bool { return f.mvccStartupVerifier != nil }

func (f *kvFSM) CompleteRaftStartupRecovery(ctx context.Context, index uint64) (bool, error) {
	if f.mvccStartupVerifier == nil {
		if st, ok := f.store.(interface{ RequiresMVCCStartupVerification() bool }); ok && st.RequiresMVCCStartupVerification() {
			return false, errors.New("v2 Raft FSM requires authentication of its recovered WAL generation")
		}
		return false, nil
	}
	metadata, ok := f.store.(store.MVCCActivationStore)
	if !ok {
		return false, errors.WithStack(store.ErrNotSupported)
	}
	activation, exists, err := metadata.ReadMVCCActivation(ctx)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, errors.New("authenticated MVCC startup requires the committed activation in the recovered FSM")
	}
	if index < activation.Index {
		return false, errors.New("recovered Raft prefix does not cover MVCC activation")
	}
	digest, err := f.mvccStartupVerifier(ctx, activation, index)
	if err != nil {
		return false, err
	}
	migrator, ok := f.store.(store.MVCCStartupMigrator)
	if !ok {
		return false, errors.WithStack(store.ErrNotSupported)
	}
	if err := migrator.CompleteMVCCStartupMigration(ctx, store.MVCCStartupCut{
		Activation: activation, Commit: index, WALDigest: digest, ConfigurationIndex: f.AppliedConfigurationIndex(),
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (f *kvFSM) VerifyMVCCWaitingFSM() error {
	verifier, ok := f.store.(interface{ VerifyMVCCWaitingFSM() error })
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return verifier.VerifyMVCCWaitingFSM()
}

// VerifyMVCCLearnerSnapshot runs on the candidate FSM, before it can replace
// the empty waiting generation.
func (f *kvFSM) VerifyMVCCLearnerSnapshot(ctx context.Context, request raftengine.LearnerSnapshotRequest, entry raftengine.AppliedEntryIdentity) error {
	metadata, ok := f.store.(store.MVCCActivationStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	a, exists, err := metadata.ReadMVCCActivation(ctx)
	if err != nil {
		return err
	}
	if !exists || a.Group != request.Group || a.Lineage != request.Lineage || a.Index != entry.Index ||
		a.Term != entry.Term || a.EntryDigest != entry.Digest {
		return errors.New("initial learner candidate does not contain its authorized MVCC activation")
	}
	requests, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(requests, request) {
		return errors.New("initial learner candidate does not contain its authorized participation")
	}
	return nil
}

// VerifyProtectedMVCCLearnerSnapshot checks the recovered policy before the
// native owner can publish the received generation.
func (f *kvFSM) VerifyProtectedMVCCLearnerSnapshot(ctx context.Context, scope raftengine.ProtectedLearnerSnapshotScope,
	request raftengine.LearnerSnapshotRequest, applied uint64, native raftengine.NativeConfiguration,
) error {
	policy, err := LoadAppliedBootstrapPolicy(ctx, f.store, scope.Identity, applied)
	if err != nil {
		return err
	}
	if policy.BaselineDigest != scope.Baseline || policy.ActivationIndex != scope.Floor.ActivationIndex ||
		policy.Generation < scope.Floor.Generation || native.Index < request.AddedIndex ||
		policy.LastConfigurationIndex != native.Index || !slices.Contains(native.Learners, request.Peer) ||
		slices.Contains(native.Voters, request.Peer) || slices.Contains(native.VotersOutgoing, request.Peer) ||
		slices.Contains(native.LearnersNext, request.Peer) || !slices.Contains(policy.Configuration.Members, scope.Member) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	config := policy.Configuration
	config.State = raftbootstrap.ConfState{Voters: native.Voters, VotersOutgoing: native.VotersOutgoing,
		Learners: native.Learners, LearnersNext: native.LearnersNext, AutoLeave: native.AutoLeave}
	if err := verifyProtectedLearnerRoster(config, native.Members, policy.Configuration); err != nil {
		return err
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key, err := bootstrapActivationMetadataKey("B/activation/", scope.Identity)
	if err != nil {
		return err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return err
	}
	manifest, err := raftbootstrap.ParseBaselineManifest(raw)
	if err != nil {
		return err
	}
	digest, err := raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil || digest != scope.Preparation {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func verifyProtectedLearnerRoster(actual raftbootstrap.Configuration, peers []raftengine.NativeConfigurationMember,
	expected raftbootstrap.Configuration,
) error {
	// Both projections must agree with the snapshot transport inventory.
	if len(peers) != len(actual.Members) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	addresses := make(map[uint64]string, len(peers))
	for _, peer := range peers {
		addresses[peer.ID] = peer.Address
	}
	for _, member := range actual.Members {
		if addresses[member.ID] != member.Address {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
	}
	got, err := raftbootstrap.ConfigurationDigest(actual)
	if err != nil {
		return err
	}
	want, err := raftbootstrap.ConfigurationDigest(expected)
	if err != nil || got != want {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
