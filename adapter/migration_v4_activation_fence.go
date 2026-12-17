package adapter

import (
	"context"
	"crypto/sha256"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// AcquireV4ActivationFence stops split job reservations for an empty migration
// catalog. It binds every configured migration group, including groups without
// routes, to the identity supplied by the native runtime. The returned digest
// identifies only the catalog witness. Participant drain, membership approval,
// indexed activation and eventual coordinated release require separate protocols.
// Existing clusters do not acquire this fence during startup.
// Retries after catalog or group identity changes fail closed. Only the
// replicated reservation writer is covered; the local CatalogStore.CreateSplitJob
// fixture helper must not be used to create jobs in a running cluster.
func (s *DistributionServer) AcquireV4ActivationFence(ctx context.Context) ([32]byte, error) {
	if err := s.checkV4ActivationFenceReady(ctx); err != nil {
		return [32]byte{}, err
	}
	stamp, err := s.beginCatalogReadSnapshot(ctx, "V11 catalog activation fence")
	if err != nil {
		return [32]byte{}, err
	}
	defer releaseReadPin(s.pinReadTS(stamp.Timestamp()))
	snap, err := s.catalog.SnapshotAt(ctx, stamp.Timestamp())
	if err != nil {
		return [32]byte{}, errors.Wrap(err, "read V11 activation fence catalog snapshot")
	}
	groups, err := s.v4ActivationFenceGroups()
	if err != nil {
		return [32]byte{}, err
	}
	value, held, err := s.catalog.V4ActivationFenceValue(ctx, snap, groups)
	if err != nil {
		return [32]byte{}, errors.Wrap(err, "derive V11 catalog activation fence value")
	}
	if !held {
		// Old reservation writers also update this allocator and refuse to
		// allocate MaxUint64. Both transaction orders conflict at the same key.
		_, err = kv.DispatchWithReadTimestamp(stamp.WithDispatchVoucher(ctx), s.coordinator, &kv.OperationGroup[kv.OP]{
			IsTxn: true, StartTS: snap.ReadTS, ReadKeys: distribution.V4ActivationFenceReadKeys(),
			Elems: []*kv.Elem[kv.OP]{
				{Op: kv.Put, Key: distribution.CatalogV4ActivationFenceKey(), Value: value},
				{Op: kv.Put, Key: distribution.CatalogNextSplitJobIDKey(), Value: distribution.EncodeCatalogNextSplitJobID(math.MaxUint64)},
			},
		})
		if err != nil {
			return [32]byte{}, errors.Wrap(err, "acquire V11 catalog activation fence")
		}
	}
	return sha256.Sum256(value), nil
}

func (s *DistributionServer) checkV4ActivationFenceReady(ctx context.Context) error {
	if s == nil || s.readTracker == nil || s.v4Participant == nil || len(s.knownRaftGroups) == 0 {
		return errors.WithStack(store.ErrNotSupported)
	}
	if err := s.requireReadReady(); err != nil {
		return err
	}
	return s.verifyStartSplitMigrationCatalogReady(ctx)
}

func (s *DistributionServer) v4ActivationFenceGroups() ([]raftbootstrap.Identity, error) {
	groups := make([]raftbootstrap.Identity, 0, len(s.knownRaftGroups))
	for group := range s.knownRaftGroups {
		id, reader, err := s.v4Participant(group)
		if err != nil || reader == nil || id.Group != group {
			return nil, errors.Join(errV4Authority, err)
		}
		groups = append(groups, id)
	}
	return groups, nil
}
