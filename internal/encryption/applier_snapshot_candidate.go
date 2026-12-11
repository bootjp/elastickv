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
	base, err := a.snapshotCandidateBaseSidecar(index, cutover, checkpoint)
	if err != nil {
		return nil, nil, err
	}
	if a.sidecarPath == "" {
		return &fork, nil, nil
	}
	fork.sidecarPath = path
	var candidateSidecar *Sidecar
	fork.snapshotCandidateSidecar = &candidateSidecar
	if a.keystore != nil {
		fork.keystore = NewKeystore()
		fork.keystore.snap.Store(a.keystore.snap.Load())
	}
	if base != nil {
		fork.snapshotCandidateBase = base.RaftAppliedIndex
		initial := *base
		initial.Version = SidecarVersion
		candidateSidecar = &initial
		if err := WriteSidecar(path, candidateSidecar); err != nil {
			return nil, nil, err
		}
		fork.stateCache.RefreshFromSidecar(base)
	}

	initial := candidateSidecar
	return &fork, func() (*PreparedSnapshotEncryption, func() error, error) {
		next := candidateSidecar
		if reflect.DeepEqual(initial, next) {
			return nil, nil, nil
		}
		prepared, err := prepareSnapshotEncryption(base, next)
		return prepared, func() error { return a.publishSnapshotCandidate(&fork, base, next) }, err
	}, nil
}

func (a *Applier) snapshotCandidateBaseSidecar(index, cutover uint64, checkpoint SnapshotCheckpoint) (*Sidecar, error) {
	if a.sidecarPath == "" {
		return nil, validateSnapshotEncryptionBase(nil, index, cutover, checkpoint)
	}
	base, err := readOptionalSidecar(a.sidecarPath)
	if err != nil {
		return nil, err
	}
	return base, validateSnapshotEncryptionBase(base, index, cutover, checkpoint)
}

func readOptionalSidecar(path string) (*Sidecar, error) {
	sc, err := ReadSidecar(path)
	if IsNotExist(err) {
		return nil, nil
	}
	return sc, err
}

func validateSnapshotEncryptionBase(base *Sidecar, index, cutover uint64, checkpoint SnapshotCheckpoint) error {
	if base == nil {
		if checkpoint.Index == 0 && cutover == 0 {
			return nil
		}
		return errors.New("received snapshot requires a local encryption baseline")
	}
	if base.RaftEnvelopeCutoverIndex != cutover {
		return errors.New("local Raft envelope cutover differs from the received snapshot")
	}
	if checkpoint.Index != 0 {
		if checkpoint.Index > index {
			return errors.New("received snapshot encryption checkpoint exceeds the snapshot index")
		}
		want, err := SidecarCheckpoint(base)
		if err != nil || checkpoint != want {
			return errors.Join(errors.New("received snapshot encryption checkpoint differs from the local baseline"), err)
		}
	}
	return nil
}

// publishSnapshotCandidate is invoked only after the FSM and WAL have been
// durably selected. Registry rows already belong to the selected FSM.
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
	if next.RaftEnvelopeCutoverIndex == 0 {
		return nil
	}
	return a.invokeRaftCutoverWrapInstaller(next.RaftEnvelopeCutoverIndex, next.Active.Raft, "received snapshot")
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
