package kv

import (
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) ValidateSnapshotMarker(index uint64) error {
	return validateStoreSnapshotMarker(f.store, index)
}

func (s *LeaderRoutedStore) ValidateSnapshotMarker(index uint64) error {
	return validateStoreSnapshotMarker(s.local, index)
}

func validateStoreSnapshotMarker(st store.MVCCStore, index uint64) error {
	if validator, ok := st.(interface{ ValidateSnapshotMarker(uint64) error }); ok {
		return errors.WithStack(validator.ValidateSnapshotMarker(index))
	}
	if _, indexed := st.(store.IndexedOwnerSnapshotCapturer); indexed {
		return errors.Wrapf(store.ErrNotSupported, "indexed snapshot marker validation on %T", st)
	}
	return nil
}

func (s *ownedKVSnapshot) DurableAt(index uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return store.SnapshotDurableAt(s.snapshot, index)
}

func (s *kvFSMSnapshot) DurableAt(index uint64) bool {
	return store.SnapshotDurableAt(s.snapshot, index)
}

func (s *slotCheckpoint) DurableAt(index uint64) bool {
	return store.SnapshotDurableAt(s.Snapshot, index)
}
