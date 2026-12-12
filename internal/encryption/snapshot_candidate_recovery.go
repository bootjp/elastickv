package encryption

import (
	"encoding/json"

	"github.com/cockroachdb/errors"
)

// PreparedSnapshotEncryption is covered by the local snapshot generation MAC.
// Sidecar includes wrapped keys and node-local epochs, which a replicated
// SnapshotCheckpoint deliberately excludes.
type PreparedSnapshotEncryption struct {
	Base     *SnapshotCheckpoint
	Snapshot *SnapshotCheckpoint `json:"Snapshot,omitempty"`
	Sidecar  []byte
}

func prepareSnapshotEncryption(base, next *Sidecar) (*PreparedSnapshotEncryption, error) {
	body, err := json.Marshal(next)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	prepared := &PreparedSnapshotEncryption{Sidecar: body}
	if base != nil {
		checkpoint, err := SidecarCheckpoint(base)
		if err != nil {
			return nil, err
		}
		prepared.Base = &checkpoint
	}
	return prepared, nil
}

// Validate checks that the prepared sidecar describes a mutation in the
// committed suffix of the selected snapshot.
func (p *PreparedSnapshotEncryption) Validate(snapshot, commit uint64) error {
	_, err := p.sidecar(snapshot, commit)
	return err
}

func (p *PreparedSnapshotEncryption) sidecar(snapshot, commit uint64) (*Sidecar, error) {
	var sc Sidecar
	if err := json.Unmarshal(p.Sidecar, &sc); err != nil {
		return nil, errors.Wrap(err, "decode prepared snapshot sidecar")
	}
	if err := p.validateSidecarBounds(&sc, snapshot, commit); err != nil {
		return nil, err
	}
	if err := p.validateSidecarCheckpoint(&sc, snapshot); err != nil {
		return nil, err
	}
	if err := validateSidecar(&sc); err != nil {
		return nil, err
	}
	return &sc, nil
}

func (p *PreparedSnapshotEncryption) validateSidecarBounds(sc *Sidecar, snapshot, commit uint64) error {
	if sc.Version != SidecarVersion || sc.RaftAppliedIndex > commit ||
		(p.Base != nil && p.Base.Index >= sc.RaftAppliedIndex) {
		return errors.New("prepared sidecar lies outside the committed snapshot suffix")
	}
	if p.Snapshot != nil && (p.Snapshot.Index > snapshot || (p.Base != nil && p.Base.Index >= p.Snapshot.Index)) {
		return errors.New("prepared sidecar snapshot checkpoint is outside its authenticated baseline")
	}
	return nil
}

func (p *PreparedSnapshotEncryption) validateSidecarCheckpoint(sc *Sidecar, snapshot uint64) error {
	if sc.RaftAppliedIndex <= snapshot {
		if p.Snapshot == nil || p.Snapshot.Index != sc.RaftAppliedIndex {
			return errors.New("prepared sidecar has no matching snapshot checkpoint")
		}
		checkpoint, err := SidecarCheckpoint(sc)
		if err != nil || checkpoint != *p.Snapshot {
			return errors.Join(errors.New("prepared sidecar differs from snapshot checkpoint"), err)
		}
	}
	return nil
}

// Recover publishes the sidecar from an authenticated generation. The caller
// holds directory ownership and verifies WAL selection before publication.
func (p *PreparedSnapshotEncryption) Recover(path string, kek KEKUnwrapper, snapshot, commit uint64, verifySelection func() error) error {
	next, err := p.sidecar(snapshot, commit)
	if err != nil {
		return err
	}
	live, err := readOptionalSidecar(path)
	if err != nil {
		return err
	}
	pending, err := p.reconcileLiveSidecar(live, next)
	if err != nil || !pending {
		return err
	}
	// Validate every wrapped key before replacing the live sidecar.
	// Write wiring hydrates the shared keystore from the published state.
	if err := HydrateKeystoreFromSidecar(NewKeystore(), kek, next); err != nil {
		return err
	}
	if err := verifySelection(); err != nil {
		return err
	}
	return WriteSidecar(path, next)
}

func (p *PreparedSnapshotEncryption) reconcileLiveSidecar(live, next *Sidecar) (bool, error) {
	if live == nil {
		if p.Base == nil {
			return true, nil
		}
		return false, errors.New("selected snapshot requires its previous local sidecar")
	}
	if live.RaftAppliedIndex > next.RaftAppliedIndex {
		return false, nil
	}
	have, err := SidecarCheckpoint(live)
	if err != nil {
		return false, err
	}
	want := p.Base
	if live.RaftAppliedIndex == next.RaftAppliedIndex {
		checkpoint, err := SidecarCheckpoint(next)
		if err != nil {
			return false, err
		}
		want = &checkpoint
	}
	if want == nil || have != *want {
		return false, errors.New("live sidecar differs from the authenticated snapshot state")
	}
	epochAdvanced := mergeSnapshotLocalEpochs(live, next)
	return epochAdvanced || live.RaftAppliedIndex < next.RaftAppliedIndex, nil
}

func mergeSnapshotLocalEpochs(live, next *Sidecar) bool {
	advanced := false
	for id, key := range next.Keys {
		current := live.Keys[id].LocalEpoch
		advanced = advanced || key.LocalEpoch > current
		key.LocalEpoch = max(key.LocalEpoch, current)
		next.Keys[id] = key
	}
	return advanced
}
