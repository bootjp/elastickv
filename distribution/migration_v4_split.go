package distribution

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrMigrationApplyBudget = errors.New("protected migration catalog allocation or delta retirement is unavailable")

// CheckProtectedMigrationApplyBudget keeps legacy allocator reconstruction and
// large delta-retention catchups out of an indexed protected migration entry.
func (s *CatalogStore) CheckProtectedMigrationApplyBudget(ctx context.Context, ts, version uint64, reserve bool) error {
	floor, err := s.deltaFloorAt(ctx, ts)
	if err != nil {
		return err
	}
	next := nextCatalogDeltaFloor(floor, version, version+1)
	if floor > version || (floor != 0 && next > floor && next-floor > 1) {
		return ErrMigrationApplyBudget
	}
	if !reserve {
		return nil
	}
	return s.checkV4AllocationMetadata(ctx, ts)
}

func (s *CatalogStore) checkV4AllocationMetadata(ctx context.Context, ts uint64) error {
	route, err := s.nextRouteIDAt(ctx, ts)
	if err != nil {
		return err
	}
	job, err := s.NextProtectedMigrationV4JobID(ctx, ts)
	if err != nil {
		return err
	}
	if route == 0 || route >= math.MaxUint64-1 || job == 0 || job == math.MaxUint64 {
		return ErrMigrationApplyBudget
	}
	return nil
}

// NextProtectedMigrationV4JobID resolves the durable allocator. A catalog
// with no allocator and no job records can atomically allocate its first job.
// Never reconstruct an old allocator by walking live jobs or job history.
func (s *CatalogStore) NextProtectedMigrationV4JobID(ctx context.Context, ts uint64) (uint64, error) {
	id, err := s.nextSplitJobIDAt(ctx, ts)
	if err != nil {
		return 0, err
	}
	if id != 0 {
		if id > store.MaxV4JobID {
			return 0, ErrMigrationApplyBudget
		}
		return id, nil
	}
	scanner, ok := s.store.(interface {
		ScanAtPhysicalLimit(context.Context, []byte, []byte, int, int, uint64) ([]*store.KVPair, bool, error)
	})
	if !ok {
		return 0, ErrMigrationApplyBudget
	}
	const freshAllocatorPhysicalLimit = 64
	for _, prefix := range []string{catalogSplitJobPrefix, catalogSplitJobHistoryPrefix, catalogV4ReservationPrefix} {
		start := []byte(prefix)
		rows, limited, err := scanner.ScanAtPhysicalLimit(ctx, start, prefixScanEnd(start), 1, freshAllocatorPhysicalLimit, ts)
		if err != nil {
			return 0, errors.WithStack(err)
		}
		if limited || len(rows) != 0 {
			return 0, ErrMigrationApplyBudget
		}
	}
	return 1, nil
}

// BuildMigrationSplitFenceAt replaces a baseline route with two children and
// records the right child's fence and reservation in the same catalog batch.
// The caller must apply the batch as one fenced catalog transaction. ABORT
// leaves both children with the original group. A promoted parent must retain
// its exact generation descriptor until a split can attest both child scopes.
func (s *CatalogStore) BuildMigrationSplitFenceAt(ctx context.Context, ts, commitTS, version, target uint64, parent RouteDescriptor, split []byte) (MigrationCut, []*store.KVPairMutation, error) {
	if err := ValidateMigrationV4SourceExport(parent); err != nil {
		return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
	}
	if !s.validMigrationSplit(ts, commitTS, version, target, parent, split) {
		return MigrationCut{}, nil, ErrMigrationDecision
	}
	if _, err := PlanMigrationV4Manifest(split, parent.End); err != nil {
		return MigrationCut{}, nil, err
	}
	if err := s.checkCurrentRoute(ctx, ts, parent, version); err != nil {
		return MigrationCut{}, nil, errors.Join(ErrMigrationDecision, err)
	}
	left, right, err := s.migrationSplitChildren(ctx, ts, commitTS, parent, split)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	cut, reservation, err := s.buildV4Reservation(ctx, ts, version, target, right)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	ops, err := s.migrationSplitBatch(ctx, ts, version, parent.RouteID, left, cut.Source)
	if err != nil {
		return MigrationCut{}, nil, err
	}
	return cut, append(ops, reservation...), nil
}

func (s *CatalogStore) validMigrationSplit(ts, commitTS, version, target uint64, parent RouteDescriptor, split []byte) bool {
	return s.AllowsRouteDescriptorV2Writes() && validFence(ts, version, target, parent) &&
		commitTS > ts && commitTS != math.MaxUint64 &&
		bytes.Compare(split, parent.Start) > 0 && (len(parent.End) == 0 || bytes.Compare(split, parent.End) < 0)
}

func (s *CatalogStore) migrationSplitChildren(ctx context.Context, ts, commitTS uint64, parent RouteDescriptor, split []byte) (RouteDescriptor, RouteDescriptor, error) {
	id, err := s.NextRouteIDAt(ctx, ts)
	if err != nil || id <= parent.RouteID || id >= math.MaxUint64-1 {
		return RouteDescriptor{}, RouteDescriptor{}, errors.Join(ErrMigrationDecision, err)
	}
	for _, child := range []uint64{id, id + 1} {
		if _, err := s.store.GetAt(ctx, CatalogRouteKey(child), ts); !errors.Is(err, store.ErrKeyNotFound) {
			return RouteDescriptor{}, RouteDescriptor{}, errors.Join(ErrMigrationDecision, err)
		}
	}
	left := RouteDescriptor{RouteID: id, Start: bytes.Clone(parent.Start), End: bytes.Clone(split),
		GroupID: parent.GroupID, ParentRouteID: parent.RouteID, SplitAtHLC: commitTS, State: RouteStateActive}
	right := RouteDescriptor{RouteID: id + 1, Start: bytes.Clone(split), End: bytes.Clone(parent.End),
		GroupID: parent.GroupID, ParentRouteID: parent.RouteID, SplitAtHLC: commitTS, State: RouteStateActive}
	return left, right, nil
}

func (s *CatalogStore) migrationSplitBatch(ctx context.Context, ts, version, parent uint64, left, right RouteDescriptor) ([]*store.KVPairMutation, error) {
	delta := CatalogDelta{PreviousVersion: version, Version: version + 1, Mutations: []CatalogRouteMutation{
		{Op: CatalogMutationDelete, RouteID: parent},
		{Op: CatalogMutationUpsert, RouteID: left.RouteID, Route: left},
		{Op: CatalogMutationUpsert, RouteID: right.RouteID, Route: right},
	}}
	ops, err := s.BuildDeltaMutationsAt(ctx, ts, delta)
	if err != nil {
		return nil, err
	}
	ops = append(ops, &store.KVPairMutation{Op: store.OpTypeDelete, Key: CatalogRouteKey(parent)})
	for _, child := range []RouteDescriptor{left, right} {
		raw, err := EncodeRouteDescriptorForCatalogWrite(child, true)
		if err != nil {
			return nil, err
		}
		ops = append(ops, &store.KVPairMutation{Op: store.OpTypePut, Key: CatalogRouteKey(child.RouteID), Value: raw})
	}
	return append(ops,
		&store.KVPairMutation{Op: store.OpTypePut, Key: CatalogVersionKey(), Value: EncodeCatalogVersion(delta.Version)},
		&store.KVPairMutation{Op: store.OpTypePut, Key: CatalogNextRouteIDKey(), Value: EncodeCatalogNextRouteID(right.RouteID + 1)}), nil
}

// ScanPendingMigrationV4At reads one reservation page, newest first. before
// excludes previously visited rows. The cursor advances over terminal jobs.
func (s *CatalogStore) ScanPendingMigrationV4At(ctx context.Context, ts, before uint64) (pending []MigrationCut, next uint64, err error) {
	const pageSize = 8
	prefix := []byte(catalogV4ReservationPrefix)
	end := prefixScanEnd(prefix)
	if before != 0 {
		end = reservationKey(before)
	}
	rows, err := s.store.ReverseScanAt(ctx, prefix, end, pageSize, ts)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	for _, row := range rows {
		if len(row.Key) != len(prefix)+binary.Size(uint64(0)) || !bytes.HasPrefix(row.Key, prefix) {
			return nil, 0, ErrMigrationDecision
		}
		next = binary.BigEndian.Uint64(row.Key[len(prefix):])
		cut, undecided, err := s.pendingMigrationV4At(ctx, next, ts, row.Value)
		if err != nil {
			return nil, 0, err
		}
		if undecided {
			pending = append(pending, cut)
		}
	}
	return pending, next, nil
}

// PendingMigrationV4At revalidates a queued reservation at an applied catalog cut.
func (s *CatalogStore) PendingMigrationV4At(ctx context.Context, job, ts uint64) (MigrationCut, bool, error) {
	raw, err := s.store.GetAt(ctx, reservationKey(job), ts)
	if err != nil {
		return MigrationCut{}, false, errors.WithStack(err)
	}
	return s.pendingMigrationV4At(ctx, job, ts, raw)
}

func (s *CatalogStore) pendingMigrationV4At(ctx context.Context, job, ts uint64, raw []byte) (MigrationCut, bool, error) {
	var empty MigrationCut
	if _, committed, err := s.MigrationDecisionAt(ctx, job, ts); err != nil || committed {
		return empty, false, err
	}
	if _, aborted, err := s.MigrationAbortAt(ctx, job, ts); err != nil || aborted {
		return empty, false, err
	}
	cut, err := decodeReservation(job, raw)
	if err != nil {
		return empty, false, err
	}
	if err := s.checkCurrentRoute(ctx, ts, cut.Source, cut.Version); err != nil {
		return empty, false, err
	}
	if err := s.sameRouteWrite(ctx, ts, cut.Source, reservationKey(job)); err != nil {
		return empty, false, err
	}
	return cut, true, nil
}
