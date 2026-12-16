package kv

import (
	"bufio"
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// MVCCSnapshotActivation exposes the candidate's durable activation for
// comparison with the authenticated Raft recovery receipt before exchange.
func (f *kvFSM) MVCCSnapshotActivation() (raftengine.MVCCActivationIdentity, bool, error) {
	metadata, ok := f.store.(store.MVCCActivationStore)
	if !ok {
		return raftengine.MVCCActivationIdentity{}, false, store.ErrNotSupported
	}
	activation, present, err := metadata.ReadMVCCActivation(context.Background())
	return raftengine.MVCCActivationIdentity{
		Group: activation.Group, Lineage: activation.Lineage, Index: activation.Index,
		Term: activation.Term, Digest: activation.EntryDigest,
	}, present, errors.WithStack(err)
}

// SetSnapshotCandidateGenerationStamp binds the selected FSM to the WAL
// prepared after validating the isolated candidate.
func (f *kvFSM) SetSnapshotCandidateGenerationStamp(stamp []byte) error {
	return errors.WithStack(store.SetSnapshotCandidateGenerationStamp(f.store, stamp))
}

func (f *kvFSM) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(raftengine.StateMachine) error, complete func() error,
) error {
	restorer, ok := f.store.(interface {
		RestoreRaftSnapshotCandidateTail(io.Reader, uint64, uint64, []byte, func(store.MVCCStore) error, func() error) error
	})
	if !ok || f.migrationCaptureShadow != nil {
		return errors.Wrap(store.ErrNotSupported, "isolate the received snapshot's committed suffix")
	}
	br := bufio.NewReader(r)
	ceiling, cutover, checkpoint, err := ReadSnapshotHeaderWithCheckpoint(br)
	if err != nil {
		return errors.WithStack(err)
	}
	var publishEncryption func() error
	finalCheckpoint := checkpoint
	applyCandidate := func(st store.MVCCStore) error {
		candidate, target, err := f.prepareSnapshotTailCandidate(st, index, ceiling, cutover, checkpoint)
		if err != nil {
			return err
		}
		if err := apply(target); err != nil {
			return err
		}
		finalCheckpoint = candidate.encryptionCheckpoint
		if encrypted, ok := target.(*encryptedSnapshotCandidate); ok {
			publishEncryption, err = encrypted.prepareEncryptionPublication()
		}
		return err
	}
	completeWithEncryption := snapshotCompleteWithEncryption(complete, &publishEncryption)
	if checked, ok := f.store.(interface {
		RestoreRaftSnapshotCandidateTailChecked(io.Reader, uint64, uint64, []byte,
			func(store.MVCCStore) error, func() error, encryption.SnapshotCheckpoint) error
	}); ok {
		err = checked.RestoreRaftSnapshotCandidateTailChecked(br, index, commit, stamp, applyCandidate, completeWithEncryption, checkpoint)
	} else {
		err = restorer.RestoreRaftSnapshotCandidateTail(br, index, commit, stamp, applyCandidate, completeWithEncryption)
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if err := f.installReceivedSnapshotRaftWrap(publishEncryption != nil); err != nil {
		return err
	}
	return f.restorePublishedSnapshotTail(ceiling, cutover, finalCheckpoint)
}

func (f *kvFSM) installReceivedSnapshotRaftWrap(published bool) error {
	if !published {
		return nil
	}
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		return nil
	}
	if err := applier.InstallPublishedSnapshotRaftWrap(); err != nil {
		return f.invalidateFailedSnapshotRuntime(err)
	}
	return nil
}

func snapshotCompleteWithEncryption(complete func() error, publishEncryption *func() error) func() error {
	return func() error {
		if err := complete(); err != nil {
			return err
		}
		if *publishEncryption != nil {
			if err := (*publishEncryption)(); err != nil {
				return errors.Wrap(err, "publish received snapshot encryption")
			}
		}
		return nil
	}
}

func (f *kvFSM) restorePublishedSnapshotTail(ceiling, cutover uint64, checkpoint encryption.SnapshotCheckpoint) error {
	f.InvalidateTTLInlineRecoveryProof()
	if err := f.reloadMigrationConfiguration(context.Background()); err != nil {
		return f.invalidateFailedSnapshotRuntime(err)
	}
	if err := f.restoreSnapshotRuntime(ceiling, cutover, checkpoint); err != nil {
		return f.invalidateFailedSnapshotRuntime(err)
	}
	return nil
}

func (f *kvFSM) invalidateFailedSnapshotRuntime(err error) error {
	if invalidator, ok := f.store.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.Join(err, invalidator.InvalidateSnapshotRuntime())
	}
	return err
}

// InvalidateSnapshotRuntime fences direct store access after the Raft/FSM
// generation was selected but an outer recovery step failed.
func (f *kvFSM) InvalidateSnapshotRuntime() error {
	if invalidator, ok := f.store.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.WithStack(invalidator.InvalidateSnapshotRuntime())
	}
	return nil
}
