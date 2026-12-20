package distribution

import (
	"bytes"
	"context"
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
	job, err := s.nextSplitJobIDAt(ctx, ts)
	if err != nil {
		return err
	}
	if route == 0 || route >= math.MaxUint64-1 || job == 0 || job == math.MaxUint64 {
		return ErrMigrationApplyBudget
	}
	return nil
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
