package etcd

import (
	"io"

	"github.com/cockroachdb/errors"
)

// An indexed owner freezes the durable marker and the image at the same cut.
// Keep the existing handle ownership rules for FSMs without that contract.
type indexedSnapshotOwner interface {
	CaptureOwnerSnapshotAt(uint64) (Snapshot, error)
}

func indexedOwner(fsm StateMachine) (indexedSnapshotOwner, bool) {
	if policy, ok := fsm.(interface{ AllowUnindexedSnapshotFallback() bool }); ok && policy.AllowUnindexedSnapshotFallback() {
		return nil, false
	}
	owner, ok := fsm.(indexedSnapshotOwner)
	return owner, ok
}

func captureSnapshotAt(fsm StateMachine, index uint64, fallback func() (Snapshot, error)) (Snapshot, error) {
	if owner, ok := indexedOwner(fsm); ok {
		snapshot, err := owner.CaptureOwnerSnapshotAt(index)
		return snapshot, errors.WithStack(err)
	}
	return fallback()
}

// An indexed restorer validates the selected cut before replacing the backing.
func restoreSnapshotAt(fsm StateMachine, index uint64, r io.Reader) error {
	if indexed, ok := fsm.(interface{ RestoreAt(uint64, io.Reader) error }); ok {
		return errors.WithStack(indexed.RestoreAt(index, r))
	}
	return errors.WithStack(fsm.Restore(r))
}
