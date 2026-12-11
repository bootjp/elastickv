package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type encryptedSnapshotCandidate struct {
	*kvFSM
	applier *encryption.Applier
	cipher  *encryption.Cipher
}

func (c *encryptedSnapshotCandidate) SnapshotCandidateRaftEncryption() (*encryption.Cipher, uint64) {
	return c.cipher, c.applier.SnapshotCandidateCutover()
}

type snapshotEncryptionFork struct {
	applier *encryption.Applier
	seal    func() (func() error, error)
	cipher  *encryption.Cipher
}

func (f *kvFSM) forkSnapshotEncryption(st store.MVCCStore, index, cutover uint64, checkpoint encryption.SnapshotCheckpoint) (snapshotEncryptionFork, error) {
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		if f.encryption == nil {
			return snapshotEncryptionFork{}, nil
		}
		return snapshotEncryptionFork{}, errors.New("encryption applier cannot fork a received snapshot candidate")
	}
	registry, err := store.WriterRegistryFor(st)
	if err != nil {
		return snapshotEncryptionFork{}, errors.WithStack(err)
	}
	path, err := store.SnapshotCandidateEncryptionPath(st)
	if err != nil {
		return snapshotEncryptionFork{}, errors.WithStack(err)
	}
	fork, seal, err := applier.SnapshotCandidate(registry, path, index, cutover, checkpoint)
	if err != nil {
		return snapshotEncryptionFork{}, errors.WithStack(err)
	}
	cipher, err := fork.SnapshotCandidateCipher()
	if err != nil {
		return snapshotEncryptionFork{}, errors.WithStack(err)
	}
	if err := store.ConfigureSnapshotCandidateEncryption(st, cipher, fork.StateCache()); err != nil {
		return snapshotEncryptionFork{}, errors.WithStack(err)
	}
	return snapshotEncryptionFork{applier: fork, seal: seal, cipher: cipher}, nil
}

func (f *kvFSM) prepareSnapshotTailCandidate(st store.MVCCStore, index, ceiling, cutover uint64, checkpoint encryption.SnapshotCheckpoint) (
	*kvFSM, raftengine.StateMachine, func() (func() error, error), error,
) {
	fork, err := f.forkSnapshotEncryption(st, index, cutover, checkpoint)
	if err != nil {
		return nil, nil, nil, err
	}
	candidate := newKVFSMWithHLC(st, NewHLC(), WithActiveTimestampTracker(NewActiveTimestampTracker()), WithRouteHistory(f.routes, f.shardGroupID),
		WithMVCCActivationAuthorizer(f.mvccActivationAuthorizer), WithMVCCLearnerCompletionAuthorizer(f.mvccLearnerAuthorizer),
		WithRaftBootstrapIdentity(f.raftBootstrapIdentity.Cluster, f.raftBootstrapIdentity.Group))
	var target raftengine.StateMachine = candidate
	if fork.applier != nil {
		candidate.encryption = fork.applier
		target = &encryptedSnapshotCandidate{kvFSM: candidate, applier: fork.applier, cipher: fork.cipher}
	}
	candidate.ttlInlineCapabilityDisabled = f.ttlInlineCapabilityDisabled
	if err := candidate.reloadMigrationConfiguration(context.Background()); err != nil {
		return nil, nil, nil, err
	}
	if err := candidate.restoreSnapshotRuntime(ceiling, cutover, checkpoint); err != nil {
		return nil, nil, nil, err
	}

	return candidate, target, fork.seal, nil
}
