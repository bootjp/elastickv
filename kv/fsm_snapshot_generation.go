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
	owner, err := f.RestorePendingRaftSnapshotGenerationTail(r, index, commit, stamp, apply, complete)
	if err != nil {
		return err
	}
	owner.Publish()
	return nil
}

func (f *kvFSM) RestorePendingRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(raftengine.StateMachine) error, complete func() error,
) (raftengine.ReceivedSnapshotOwner, error) {
	restorer, ok := f.store.(interface {
		RestorePendingRaftSnapshotCandidateTail(io.Reader, uint64, uint64, []byte, func(store.MVCCStore) error, func() error,
			encryption.SnapshotCheckpoint, store.VersionRetirementCompiler, func(store.SnapshotGenerationReader) error) (*store.PendingSnapshotGeneration, error)
	})
	if !ok || f.migrationCaptureShadow != nil {
		return nil, errors.Wrap(store.ErrNotSupported, "isolate the received snapshot's committed suffix")
	}
	br := bufio.NewReader(r)
	ceiling, cutover, checkpoint, err := ReadSnapshotHeaderWithCheckpoint(br)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	live, _ := f.encryption.(*encryption.Applier)
	guard := live.LockSnapshotGeneration()
	defer guard.Release()

	var publishRuntime func()
	var publishEncryption encryption.SnapshotEncryptionPublisher
	applyCandidate := func(st store.MVCCStore) error {
		finalCheckpoint, candidate, err := f.applySnapshotTailCandidate(st, index, commit, ceiling, cutover, checkpoint, apply)
		if err != nil {
			return err
		}
		changed, err := candidate.prepareEncryptionPublication(guard, &publishEncryption)
		if err != nil {
			return err
		}
		var publishWrap func()
		prepareWriter := func(registry encryption.WriterRegistryReader) error {
			publishWrap, err = f.prepareCandidateRaftWrap(candidate, registry)
			return err
		}
		return store.SetSnapshotCandidateRuntimePreparer(st, changed, prepareWriter, func(selected store.SnapshotGenerationReader) error {
			publishRuntime, err = f.prepareSelectedSnapshotRuntime(selected, ceiling, cutover, finalCheckpoint, publishWrap)
			return err
		})
	}
	finalizeRuntime := func(store.SnapshotGenerationReader) error {
		if publishRuntime == nil {
			return errors.New("received snapshot runtime was not prepared")
		}
		if publishEncryption != nil {
			return errors.WithStack(publishEncryption(publishRuntime))
		}
		publishRuntime()
		return nil
	}
	pending, err := restorer.RestorePendingRaftSnapshotCandidateTail(br, index, commit, stamp,
		applyCandidate, complete, checkpoint, compileMigrationRetirementSelector, finalizeRuntime)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if pending == nil {
		return nil, errors.New("missing selected snapshot generation")
	}
	guard.StorageRuntimeInstalled()
	return &receivedSnapshotOwner{live: f, pending: pending, source: pending.Recovery(), encryption: guard}, nil
}

// Read the exchanged generation through its private reader. The live store is
// only the eventual write target of the pin journal. All clock observations,
// tracker notifications and control-state changes belong to the probe.
func (f *kvFSM) prepareSelectedSnapshotRuntime(selected store.SnapshotGenerationReader, ceiling, cutover uint64,
	checkpoint encryption.SnapshotCheckpoint, publishWrap func(),
) (func(), error) {
	probe := &kvFSM{store: f.store, hlc: NewHLC(), shardGroupID: f.shardGroupID,
		ttlInlineCapabilityDisabled: f.ttlInlineCapabilityDisabled,
		readTracker:                 NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))}
	var notifyFloor uint64
	probe.readTracker.SetBackupTimestampFloorObserver(func(ts uint64) { notifyFloor = ts })
	if err := probe.restoreSnapshotRuntimeFrom(selected, ceiling, cutover, checkpoint); err != nil {
		return nil, err
	}
	return func() {
		if publishWrap != nil {
			publishWrap()
		}
		f.publishSelectedSnapshotRuntime(probe, ceiling, notifyFloor)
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
) (encryption.SnapshotCheckpoint, *encryptedSnapshotCandidate, error) {
	candidate, target, err := f.prepareSnapshotTailCandidate(st, index, ceiling, cutover, checkpoint)
	if err != nil {
		return checkpoint, nil, err
	}
	if err := apply(target); err != nil {
		return checkpoint, nil, err
	}
	// Read the final durable state through the candidate's store and cipher.
	// The replay caches may not reflect every write in the committed suffix.
	if err := candidate.validateSnapshotTailRuntime(commit); err != nil {
		return checkpoint, nil, errors.Wrap(err, "validate received snapshot suffix")
	}
	encrypted, _ := target.(*encryptedSnapshotCandidate)
	return candidate.encryptionCheckpoint, encrypted, nil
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

// InvalidateSnapshotRuntime fences direct store access after the Raft/FSM
// generation was selected but an outer recovery step failed.
func (f *kvFSM) InvalidateSnapshotRuntime() error {
	if invalidator, ok := f.store.(interface{ InvalidateSnapshotRuntime() error }); ok {
		return errors.WithStack(invalidator.InvalidateSnapshotRuntime())
	}
	return nil
}
