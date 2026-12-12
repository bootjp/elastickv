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
	var publishRuntime func() error
	applyCandidate := func(st store.MVCCStore) error {
		finalCheckpoint, encrypted, err := f.applySnapshotTailCandidate(st, index, commit, ceiling, cutover, checkpoint, apply)
		if err != nil {
			return err
		}
		return store.SetSnapshotCandidateRuntimePreparer(st, func(selected store.SnapshotGenerationReader) error {
			publishRuntime, err = f.prepareSelectedSnapshotRuntime(selected, ceiling, cutover, finalCheckpoint, encrypted)
			return err
		})
	}
	finalizeRuntime := func(store.SnapshotGenerationReader) error {
		if publishRuntime == nil {
			return errors.New("received snapshot runtime was not prepared")
		}
		return publishRuntime()
	}
	return errors.WithStack(restorer.RestoreRaftSnapshotCandidateTailChecked(br, index, commit, stamp,
		applyCandidate, complete, checkpoint, compileMigrationRetirementSelector, finalizeRuntime))
}

// Read the exchanged generation through its private reader. The live store is
// only the eventual write target of the pin journal. All clock observations,
// tracker notifications and control-state changes belong to the probe.
func (f *kvFSM) prepareSelectedSnapshotRuntime(selected store.SnapshotGenerationReader, ceiling, cutover uint64,
	checkpoint encryption.SnapshotCheckpoint, encrypted bool,
) (func() error, error) {
	probe := &kvFSM{store: f.store, hlc: NewHLC(), shardGroupID: f.shardGroupID,
		ttlInlineCapabilityDisabled: f.ttlInlineCapabilityDisabled,
		readTracker:                 NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))}
	var notifyFloor uint64
	probe.readTracker.SetBackupTimestampFloorObserver(func(ts uint64) { notifyFloor = ts })
	if err := probe.restoreSnapshotRuntimeFrom(selected, ceiling, cutover, checkpoint); err != nil {
		return nil, err
	}
	var registry encryption.WriterRegistryReader
	if encrypted {
		var err error
		registry, err = selected.SnapshotWriterRegistry()
		if err != nil {
			return nil, errors.Wrap(err, "stage received snapshot writer registry")
		}
	}
	return func() error {
		if err := f.installReceivedSnapshotRaftWrap(registry); err != nil {
			return err
		}
		f.publishSelectedSnapshotRuntime(probe, ceiling, notifyFloor)
		return nil
	}, nil
}

func (f *kvFSM) publishSelectedSnapshotRuntime(probe *kvFSM, ceiling, notifyFloor uint64) {
	f.InvalidateTTLInlineRecoveryProof()
	f.ApplySnapshotHeader(ceiling, probe.restoredCutover)
	f.encryptionCheckpoint = probe.encryptionCheckpoint
	f.readTracker.ClearBackupPinsForGroup(f.shardGroupID)
	f.migrationConfigurationIndex.Store(probe.migrationConfigurationIndex.Load())
	f.migrationNamespaceVersion.Store(probe.migrationNamespaceVersion.Load())
	f.migrationNamespaceMembers = probe.migrationNamespaceMembers
	f.prepareEvidenceEnabled.Store(probe.prepareEvidenceEnabled.Load())
	f.prepareCreationSealed.Store(probe.prepareCreationSealed.Load())
	f.prepareEvidenceReleaseFloor.Store(probe.prepareEvidenceReleaseFloor.Load())
	f.prepareEvidenceTimestampFloor.Store(probe.prepareEvidenceTimestampFloor.Load())
	f.commitTSFenceEnabled.Store(probe.commitTSFenceEnabled.Load())
	f.backupTimestampFloor.Store(probe.backupTimestampFloor.Load())
	f.backupFloorLoadErr = nil
	f.versionRetirementConfigured = probe.versionRetirementConfigured
	f.versionRetirementLoadErr = nil
	f.replicatedPins = probe.replicatedPins
	f.replicatedPinLoadErr = nil
	f.ttlInlineCapabilityRecorded.Store(probe.ttlInlineCapabilityRecorded.Load())
	f.ttlInlineCapabilityLoadErr = nil
	if f.hlc != nil {
		f.hlc.Observe(probe.hlc.Current())
	}
	if notifyFloor != 0 {
		f.readTracker.observeReplicatedBackupTimestampFloor(notifyFloor)
	}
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

func (f *kvFSM) installReceivedSnapshotRaftWrap(registry encryption.WriterRegistryReader) error {
	if registry == nil {
		return nil
	}
	applier, ok := f.encryption.(*encryption.Applier)
	if !ok {
		return nil
	}
	return errors.WithStack(applier.InstallPublishedSnapshotRaftWrap(registry))
}

// InvalidateSnapshotRuntime fences direct store access after the Raft/FSM
// generation was selected but an outer recovery step failed.
func (f *kvFSM) InvalidateSnapshotRuntime() error {
	if invalidator, ok := f.store.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.WithStack(invalidator.InvalidateSnapshotRuntime())
	}
	return nil
}
