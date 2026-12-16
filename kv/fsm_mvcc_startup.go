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
		if requiresMVCCStartupVerification(f.store) {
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
		return false, errors.WithStack(err)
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
	cut := store.MVCCStartupCut{
		Activation: activation, Commit: index, WALDigest: digest, ConfigurationIndex: f.AppliedConfigurationIndex(),
	}
	return f.publishRecoveredMVCCStartup(ctx, cut)
}

func (f *kvFSM) publishRecoveredMVCCStartup(ctx context.Context, cut store.MVCCStartupCut) (bool, error) {
	if f.mvccStartupReplay != nil {
		err := f.publishMVCCStartupReplay(ctx, cut)
		return err == nil, err
	}
	migrator, ok := f.store.(store.MVCCStartupMigrator)
	if !ok {
		return false, errors.WithStack(store.ErrNotSupported)
	}
	if err := migrator.CompleteMVCCStartupMigration(ctx, cut); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

func requiresMVCCStartupVerification(st store.MVCCStore) bool {
	verifier, ok := st.(interface{ RequiresMVCCStartupVerification() bool })
	return ok && verifier.RequiresMVCCStartupVerification()
}

func (f *kvFSM) VerifyMVCCWaitingFSM(binding [32]byte) error {
	verifier, ok := f.store.(interface{ VerifyMVCCWaitingFSM([32]byte) error })
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return errors.WithStack(verifier.VerifyMVCCWaitingFSM(binding))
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
		return errors.WithStack(err)
	}
	if !exists || !matchesMVCCLearnerActivation(a, request, entry) {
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

func matchesMVCCLearnerActivation(a store.MVCCActivation, request raftengine.LearnerSnapshotRequest, entry raftengine.AppliedEntryIdentity) bool {
	return a.Group == request.Group && a.Lineage == request.Lineage &&
		a.Index == entry.Index && a.Term == entry.Term && a.EntryDigest == entry.Digest
}

// VerifyProtectedMVCCLearnerSnapshot checks the recovered policy before the
// native owner can publish the received generation.
func (f *kvFSM) VerifyProtectedMVCCLearnerSnapshot(ctx context.Context, scope raftengine.ProtectedLearnerSnapshotScope,
	request raftengine.LearnerSnapshotRequest, applied uint64, native raftengine.NativeConfiguration,
) error {
	identity := raftbootstrap.Identity{Cluster: request.Lineage, Group: request.Group}
	member := raftbootstrap.Member{ID: request.Peer, Address: scope.MemberAddress, PublicKeyDigest: scope.MemberKey}
	policy, err := LoadAppliedBootstrapPolicy(ctx, f.store, identity, applied)
	if err != nil {
		return err
	}
	if !matchesProtectedLearnerPolicy(policy, scope, request, native, member) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	config := policy.Configuration
	config.State = raftbootstrap.ConfState{Voters: native.Voters, VotersOutgoing: native.VotersOutgoing,
		Learners: native.Learners, LearnersNext: native.LearnersNext, AutoLeave: native.AutoLeave}
	if err := verifyProtectedLearnerRoster(config, native.Members, policy.Configuration); err != nil {
		return err
	}
	return f.verifyLearnerBaselineManifest(ctx, identity, scope.Preparation)
}

func matchesProtectedLearnerPolicy(policy raftbootstrap.PolicyRecord, scope raftengine.ProtectedLearnerSnapshotScope,
	request raftengine.LearnerSnapshotRequest, native raftengine.NativeConfiguration, member raftbootstrap.Member,
) bool {
	return policy.BaselineDigest == scope.Baseline && policy.ActivationIndex == scope.PolicyActivationIndex &&
		policy.Generation >= scope.MinimumPolicyGeneration && native.Index >= request.AddedIndex &&
		policy.LastConfigurationIndex == native.Index && slices.Contains(native.Learners, request.Peer) &&
		!slices.Contains(native.Voters, request.Peer) && !slices.Contains(native.VotersOutgoing, request.Peer) &&
		!slices.Contains(native.LearnersNext, request.Peer) && slices.Contains(policy.Configuration.Members, member)
}

func (f *kvFSM) verifyLearnerBaselineManifest(ctx context.Context, identity raftbootstrap.Identity, preparation raftbootstrap.Digest) error {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key, err := bootstrapActivationMetadataKey("B/activation/", identity)
	if err != nil {
		return err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.WithStack(err)
	}
	manifest, err := raftbootstrap.ParseBaselineManifest(raw)
	if err != nil {
		return errors.WithStack(err)
	}
	digest, err := raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil || digest != preparation {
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
		return errors.WithStack(err)
	}
	want, err := raftbootstrap.ConfigurationDigest(expected)
	if err != nil || got != want {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
