package kv

import (
	"github.com/bootjp/elastickv/internal/encryption"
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

func (f *kvFSM) forkSnapshotEncryption(st store.MVCCStore, index, cutover uint64, checkpoint encryption.SnapshotCheckpoint) (
	*encryption.Applier, func() (func() error, error), *encryption.Cipher, error,
) {
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		if f.encryption == nil {
			return nil, nil, nil, nil
		}
		return nil, nil, nil, errors.New("encryption applier cannot fork a received snapshot candidate")
	}
	registry, err := store.WriterRegistryFor(st)
	if err != nil {
		return nil, nil, nil, err
	}
	path, err := store.SnapshotCandidateEncryptionPath(st)
	if err != nil {
		return nil, nil, nil, err
	}
	fork, seal, err := applier.SnapshotCandidate(registry, path, index, cutover, checkpoint)
	if err != nil {
		return nil, nil, nil, err
	}
	cipher, err := fork.SnapshotCandidateCipher()
	if err != nil {
		return nil, nil, nil, err
	}
	if err := store.ConfigureSnapshotCandidateEncryption(st, cipher, fork.StateCache()); err != nil {
		return nil, nil, nil, err
	}
	return fork, seal, cipher, nil
}
