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

func (f *kvFSM) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(raftengine.StateMachine) error, complete func() error,
) error {
	restorer, ok := f.store.(interface {
		RestoreRaftSnapshotCandidateTailChecked(io.Reader, uint64, uint64, []byte, func(store.MVCCStore) error, func() error,
			encryption.SnapshotCheckpoint, store.VersionRetirementCompiler, func(store.SnapshotGenerationReader) error) error
	})
	if !ok || f.migrationCaptureShadow != nil {
		return errors.Wrap(store.ErrNotSupported, "isolate the received snapshot's committed suffix")
	}
	br := bufio.NewReader(r)
	ceiling, cutover, checkpoint, err := ReadSnapshotHeaderWithCheckpoint(br)
	if err != nil {
		return errors.WithStack(err)
	}
	var publishesEncryption bool
	finalCheckpoint := checkpoint
	applyCandidate := func(st store.MVCCStore) error {
		var err error
		finalCheckpoint, publishesEncryption, err = f.applySnapshotTailCandidate(st, index, commit, ceiling, cutover, checkpoint, apply)
		if err != nil {
			return err
		}
		return store.SetSnapshotCandidateRuntimePreparer(st, func(selected store.SnapshotGenerationReader) error {
			f.InvalidateTTLInlineRecoveryProof()
			return f.restoreSnapshotRuntimeFrom(selected, ceiling, cutover, finalCheckpoint)
		})
	}
	finalizeRuntime := func(selected store.SnapshotGenerationReader) error {
		return f.installReceivedSnapshotRaftWrap(publishesEncryption, selected)
	}
	return errors.WithStack(restorer.RestoreRaftSnapshotCandidateTailChecked(br, index, commit, stamp,
		applyCandidate, complete, checkpoint, compileMigrationRetirementSelector, finalizeRuntime))
}

func (f *kvFSM) applySnapshotTailCandidate(st store.MVCCStore, index, commit, ceiling, cutover uint64,
	checkpoint encryption.SnapshotCheckpoint, apply func(raftengine.StateMachine) error,
) (encryption.SnapshotCheckpoint, bool, error) {
	candidate, target, err := f.prepareSnapshotTailCandidate(st, index, ceiling, cutover, checkpoint)
	if err != nil {
		return checkpoint, false, err
	}
	if err := apply(target); err != nil {
		return checkpoint, false, err
	}
	// Read the final durable state through the candidate's store and cipher.
	// The replay caches may not reflect every write in the committed suffix.
	if err := candidate.validateSnapshotTailRuntime(commit); err != nil {
		return checkpoint, false, errors.Wrap(err, "validate received snapshot suffix")
	}
	finalCheckpoint := candidate.encryptionCheckpoint
	encrypted, ok := target.(*encryptedSnapshotCandidate)
	if !ok {
		return finalCheckpoint, false, nil
	}
	publish, err := encrypted.prepareEncryptionPublication()
	if err != nil {
		return checkpoint, false, err
	}
	if err := store.SetSnapshotCandidateEncryptionPublisher(st, publish); err != nil {
		return checkpoint, false, errors.WithStack(err)
	}
	return finalCheckpoint, publish != nil, nil
}

func (f *kvFSM) validateSnapshotTailRuntime(commit uint64) error {
	if err := f.reloadSnapshotControlState(f.store); err != nil {
		return err
	}
	if f.replicatedPins != nil {
		if err := f.replicatedPins.state.validateAppliedBound(commit); err != nil {
			return err
		}
	}
	return f.validateSnapshotTailCheckpoint(commit)
}

func (f *kvFSM) installReceivedSnapshotRaftWrap(published bool, selected encryption.WriterRegistryReader) error {
	if !published {
		return nil
	}
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		return nil
	}
	return errors.WithStack(applier.InstallPublishedSnapshotRaftWrap(selected))
}

// InvalidateSnapshotRuntime fences direct store access after the Raft/FSM
// generation was selected but an outer recovery step failed.
func (f *kvFSM) InvalidateSnapshotRuntime() error {
	if invalidator, ok := f.store.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.WithStack(invalidator.InvalidateSnapshotRuntime())
	}
	return nil
}
