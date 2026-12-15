package kv

import (
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type encryptedSnapshotCandidate struct {
	*kvFSM
	applier        *encryption.Applier
	cipher         *encryption.Cipher
	sealEncryption encryption.SealSnapshotEncryption
	sealGeneration func(*encryption.PreparedSnapshotEncryption) ([]byte, error)
}

func (c *encryptedSnapshotCandidate) SnapshotCandidateRaftEncryption() (*encryption.Cipher, uint64) {
	return c.cipher, c.applier.SnapshotCandidateCutover()
}

func (c *encryptedSnapshotCandidate) BindSnapshotCandidateEncryption(seal func(*encryption.PreparedSnapshotEncryption) ([]byte, error)) {
	c.sealGeneration = seal
}

func (f *kvFSM) prepareCandidateRaftWrap(candidate *encryptedSnapshotCandidate, registry encryption.WriterRegistryReader) (func(), error) {
	if candidate == nil {
		return nil, nil
	}
	live, ok := f.encryption.(*encryption.Applier)
	if !ok {
		return nil, errors.New("received snapshot requires a live encryption applier")
	}
	publish, err := live.PrepareSnapshotRaftWrap(candidate.applier, registry)
	return publish, errors.WithStack(err)
}

func (c *encryptedSnapshotCandidate) prepareEncryptionPublication(guard *encryption.SnapshotGenerationGuard,
	publish *encryption.SnapshotEncryptionPublisher,
) (bool, error) {
	if c == nil || c.sealEncryption == nil {
		return false, nil
	}
	prepared, _, err := c.sealEncryption()
	if err != nil {
		return false, err
	}
	if prepared != nil && c.sealGeneration != nil {
		stamp, err := c.sealGeneration(prepared)
		if err != nil {
			return false, err
		}
		if err := store.SetSnapshotCandidateGenerationStamp(c.store, stamp); err != nil {
			return false, errors.WithStack(err)
		}
	}
	err = store.SetSnapshotCandidateExchangeCallbacks(c.store, func() error {
		pub, err := guard.PreparePublication(c.applier)
		*publish = pub
		return errors.WithStack(err)
	}, guard.ExchangeSnapshot)
	return prepared != nil, errors.WithStack(err)
}

func (f *kvFSM) validateSnapshotTailCheckpoint(commit uint64) error {
	source, ok := f.store.(encryptionSnapshotCheckpointReader)
	if !ok {
		return errors.Wrap(store.ErrNotSupported, "read received snapshot encryption checkpoint")
	}
	stored, present, err := source.LoadEncryptionSnapshotCheckpoint()
	if err != nil {
		return errors.Wrap(err, "read received snapshot encryption checkpoint")
	}
	expected := f.encryptionCheckpoint
	if stored != expected || present != (expected.Index != 0) || expected.Index > commit {
		return errors.New("received snapshot encryption checkpoint disagrees with the committed candidate")
	}
	if !present {
		return nil
	}
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		return errors.New("received snapshot encryption checkpoint requires a candidate applier")
	}
	sidecar, err := applier.SnapshotCheckpoint()
	if err != nil || sidecar != stored {
		return errors.Join(errors.New("received snapshot encryption checkpoint disagrees with the candidate sidecar"), err)
	}
	return nil
}

type snapshotEncryptionFork struct {
	applier *encryption.Applier
	seal    encryption.SealSnapshotEncryption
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
	*kvFSM, raftengine.StateMachine, error,
) {
	fork, err := f.forkSnapshotEncryption(st, index, cutover, checkpoint)
	if err != nil {
		return nil, nil, err
	}
	candidate := newKVFSMWithHLC(st, NewHLC(), WithActiveTimestampTracker(NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))),
		WithRouteHistory(f.routes, f.shardGroupID),
		WithMVCCActivationAuthorizer(f.mvccActivationAuthorizer), WithMVCCLearnerCompletionAuthorizer(f.mvccLearnerAuthorizer),
		WithRouteActivationAuthorizer(f.routeActivationAuthorizer),
		WithRaftBootstrapIdentity(f.raftBootstrapIdentity.Cluster, f.raftBootstrapIdentity.Group))
	var target raftengine.StateMachine = candidate
	if fork.applier != nil {
		candidate.encryption = fork.applier
		target = &encryptedSnapshotCandidate{kvFSM: candidate, applier: fork.applier, cipher: fork.cipher, sealEncryption: fork.seal}
	}
	candidate.ttlInlineCapabilityDisabled = f.ttlInlineCapabilityDisabled
	if err := candidate.restoreSnapshotRuntime(ceiling, cutover, checkpoint); err != nil {
		return nil, nil, err
	}

	return candidate, target, nil
}
