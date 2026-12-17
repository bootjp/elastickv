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

// The first reservation requires a common activation cut even for groups with
// no active route. This observation never substitutes for OCC at reservation.
func (s *DistributionServer) checkV4InitialFleet(ctx context.Context, snap distribution.CatalogSnapshot, source, target uint64) error {
	groups, err := s.v4ActivationFenceGroups()
	if err != nil {
		return err
	}
	value, held, err := s.catalog.V4ActivationFenceValue(ctx, snap, groups)
	if err != nil || !held {
		return errors.Join(errV4Authority, err)
	}
	fence := sha256.Sum256(value)
	if _, ok := s.knownRaftGroups[source]; !ok || source == target {
		return errV4Authority
	}
	if _, ok := s.knownRaftGroups[target]; !ok {
		return errV4Authority
	}
	for _, expected := range groups {
		if err := s.checkV4FleetMember(ctx, expected, fence); err != nil {
			return errors.Wrapf(err, "V11 activation on group %d", expected.Group)
		}
	}
	return nil
}

func (s *DistributionServer) checkV4FleetMember(ctx context.Context, expected distribution.V4ActivationGroup, fence [32]byte) error {
	id, reader, err := s.v4Participant(expected.Group)
	checker, ok := reader.(interface {
		CheckV4ActivationFence(context.Context, raftbootstrap.Identity, [32]byte) error
	})
	if err != nil || id.Group != expected.Group || id.Cluster != expected.Cluster || !ok {
		return errors.Join(errV4Authority, err)
	}
	return errors.WithStack(checker.CheckV4ActivationFence(ctx, id, fence))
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

func (s *DistributionServer) v4ActivationFenceGroups() ([]distribution.V4ActivationGroup, error) {
	groups := make([]distribution.V4ActivationGroup, 0, len(s.knownRaftGroups))
	for group := range s.knownRaftGroups {
		id, reader, err := s.v4Participant(group)
		if err != nil || reader == nil || id.Group != group {
			return nil, errors.Join(errV4Authority, err)
		}
		groups = append(groups, distribution.V4ActivationGroup{Group: id.Group, Cluster: id.Cluster})
	}
	return groups, nil
}
