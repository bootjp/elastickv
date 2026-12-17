package store

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

// CheckV4ActivationFence verifies that this group's dedicated-control activation
// used the empty drain inventory published for fence.
func (s *pebbleStore) CheckV4ActivationFence(ctx context.Context, id raftbootstrap.Identity, fence [32]byte) (err error) {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	view := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, view.Close()) }()

	// liveV4Record verifies the identity and the attempt derived from this
	// snapshot's inventory. Read that same inventory for the fleet predicates.
	record, err := s.liveV4Record(view, id)
	if err != nil || !record.DedicatedControl {
		return errors.Join(ErrNotSupported, err)
	}
	raw, err := s.readMigrationControl(view, migrationDrainInventoryKey)
	if err != nil {
		return err
	}
	inventory, err := decodeMigrationDrainInventory(raw)
	if err != nil {
		return err
	}
	if inventory.FenceDigest != fence || len(inventory.Jobs) != 0 {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "activation requires an empty inventory for the requested fence")
	}
	return errors.WithStack(ctx.Err())
}
