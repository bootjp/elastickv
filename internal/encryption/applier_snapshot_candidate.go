package encryption

import (
	"reflect"

	"github.com/cockroachdb/errors"
)

// SnapshotCandidate forks the production applier onto the candidate registry
// and a sidecar inside the candidate directory. The keystore's immutable map
// is shared initially, with subsequent installs confined to the fork.
func (a *Applier) SnapshotCandidate(registry WriterRegistryStore, path string, index, cutover uint64, checkpoint SnapshotCheckpoint) (*Applier, func() (*PreparedSnapshotEncryption, func() error, error), error) {
	fork := *a
	fork.registry = registry
	fork.stateCache = NewStateCache()
	fork.raftCutoverWrapInstaller = nil
	fork.snapshotRaftWrapInstaller = nil
	base, baseline, err := a.snapshotCandidateBaseSidecar(index, cutover, checkpoint)
	if err != nil {
		return nil, nil, err
	}
	if a.sidecarPath == "" {
		return &fork, nil, nil
	}
	fork.sidecarPath = path
	var candidateSidecar *Sidecar
	fork.snapshotCandidateSidecar = &candidateSidecar
	if err := a.prepareSnapshotCandidateFork(&fork, path, baseline, &candidateSidecar); err != nil {
		return nil, nil, err
	}

	initial := normalizedSnapshotSidecar(baseline)
	checkpointAdvanced := base != nil && baseline != nil && baseline.RaftAppliedIndex > base.RaftAppliedIndex
	return &fork, func() (*PreparedSnapshotEncryption, func() error, error) {
		next := candidateSidecar
		if reflect.DeepEqual(initial, next) && !checkpointAdvanced {
			return nil, nil, nil
		}
		prepared, err := prepareSnapshotEncryption(base, next)
		if err == nil && checkpointAdvanced {
			prepared.Snapshot = &checkpoint
		}
		return prepared, func() error { return a.publishSnapshotCandidate(&fork, base, next) }, err
	}, nil
}

func normalizedSnapshotSidecar(sidecar *Sidecar) *Sidecar {
	if sidecar == nil {
		return nil
	}
	normalized := *sidecar
	normalized.Version = SidecarVersion
	return &normalized
}

func (a *Applier) prepareSnapshotCandidateFork(fork *Applier, path string, baseline *Sidecar, candidateSidecar **Sidecar) error {
	if a.keystore != nil {
		fork.keystore = NewKeystore()
		fork.keystore.snap.Store(a.keystore.snap.Load())
	}
	if baseline != nil {
		fork.snapshotCandidateBase = baseline.RaftAppliedIndex
		initial := *baseline
		initial.Version = SidecarVersion
		*candidateSidecar = &initial
		if err := WriteSidecar(path, *candidateSidecar); err != nil {
			return err
		}
		fork.stateCache.RefreshFromSidecar(baseline)
	}
	return nil
}

func (a *Applier) snapshotCandidateBaseSidecar(index, cutover uint64, checkpoint SnapshotCheckpoint) (*Sidecar, *Sidecar, error) {
	if a.sidecarPath == "" {
		baseline, err := validateSnapshotEncryptionBase(nil, index, cutover, checkpoint)
		return nil, baseline, err
	}
	base, err := readOptionalSidecar(a.sidecarPath)
	if err != nil {
		return nil, nil, err
	}
	baseline, err := validateSnapshotEncryptionBase(base, index, cutover, checkpoint)
	return base, baseline, err
}

func readOptionalSidecar(path string) (*Sidecar, error) {
	sc, err := ReadSidecar(path)
	if IsNotExist(err) {
		return nil, nil
	}
	return sc, err
}

func validateSnapshotEncryptionBase(base *Sidecar, index, cutover uint64, checkpoint SnapshotCheckpoint) (*Sidecar, error) {
	if base == nil {
		if checkpoint.Index == 0 && cutover == 0 {
			return nil, nil
		}
		return nil, errors.New("received snapshot requires a local encryption baseline")
	}
	if base.RaftEnvelopeCutoverIndex != cutover {
		return nil, errors.New("local Raft envelope cutover differs from the received snapshot")
	}
	if checkpoint.Index != 0 {
		if checkpoint.Index > index || checkpoint.Index < base.RaftAppliedIndex {
			return nil, errors.New("received snapshot encryption checkpoint is outside the accepted snapshot range")
		}
		advanced := *base
		advanced.RaftAppliedIndex = checkpoint.Index
		want, err := SidecarCheckpoint(&advanced)
		if err != nil || checkpoint != want {
			return nil, errors.Join(errors.New("received snapshot encryption checkpoint differs from the local baseline"), err)
		}
		return &advanced, nil
	}
	return base, nil
}

// publishSnapshotCandidate is invoked while the selected FSM's reader fence is
// held. The caller installs the wrapper with the selected registry during
// runtime finalization.
func (a *Applier) publishSnapshotCandidate(fork *Applier, base, next *Sidecar) error {
	a.stateCache.sidecarMutation.Lock()
	defer a.stateCache.sidecarMutation.Unlock()
	live, err := readOptionalSidecar(a.sidecarPath)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(base, live) {
		return errors.New("live encryption sidecar changed during received snapshot replay")
	}
	for _, keyID := range fork.keystore.IDs() {
		dek, _ := fork.keystore.DEK(keyID)
		err := a.keystore.Set(keyID, dek[:])
		clear(dek[:])
		if err != nil {
			return err
		}
	}
	if err := a.persistSidecar(next, "received snapshot"); err != nil {
		return err
	}
	return nil
}

// WithSnapshotRaftWrapInstaller installs the received-snapshot hook. The
// registry is valid only for the duration of the call.
func WithSnapshotRaftWrapInstaller(install func(uint64, uint32, WriterRegistryReader) error) ApplierOption {
	return func(a *Applier) { a.snapshotRaftWrapInstaller = install }
}

// InstallPublishedSnapshotRaftWrap uses the selected registry while public
// store access remains fenced.
func (a *Applier) InstallPublishedSnapshotRaftWrap(registry WriterRegistryReader) error {
	if a.sidecarPath == "" {
		return nil
	}
	sidecar, err := ReadSidecar(a.sidecarPath)
	if err != nil {
		return err
	}
	if sidecar.RaftEnvelopeCutoverIndex == 0 {
		return nil
	}
	if a.snapshotRaftWrapInstaller == nil {
		if a.raftCutoverWrapInstaller != nil {
			return errors.New("applier: received snapshot requires a selected-registry wrap installer")
		}
		return nil
	}
	return errors.Wrap(a.snapshotRaftWrapInstaller(sidecar.RaftEnvelopeCutoverIndex, sidecar.Active.Raft, registry),
		"applier: install raft-cutover wrap on received snapshot")
}

func (a *Applier) SnapshotCandidateCipher() (*Cipher, error) {
	if !a.bootstrapAndRotationConfigured() {
		return nil, nil
	}
	return NewCipher(a.keystore)
}

// SnapshotCandidateCutover returns the candidate's current Raft cutover.
func (a *Applier) SnapshotCandidateCutover() uint64 {
	if cutover := a.stateCache.raftEnvelopeCutover.Load(); cutover != 0 {
		return cutover
	}
	return ^uint64(0)
}
