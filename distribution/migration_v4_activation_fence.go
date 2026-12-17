package distribution

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"math"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// CatalogV4ActivationFenceKey uses the authenticated V4 catalog namespace.
// Its suffix is disjoint from per-job prepare and ready keys.
func CatalogV4ActivationFenceKey() []byte {
	return []byte(v4PreparePrefix + "v11-activation-fence")
}

// V4ActivationFenceReadKeys are shared by acquisition and job reservation.
func V4ActivationFenceReadKeys() [][]byte {
	return [][]byte{CatalogVersionKey(), CatalogNextSplitJobIDKey(), CatalogV4ActivationFenceKey()}
}

// CheckSplitReservationAt requires the fence key to be absent at the
// reservation's OCC start timestamp. Malformed fences also block reservation.
func (s *CatalogStore) CheckSplitReservationAt(ctx context.Context, ts uint64) error {
	if err := ensureCatalogStore(s); err != nil {
		return err
	}
	_, err := s.store.GetAt(ctx, CatalogV4ActivationFenceKey(), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	return errors.Join(ErrCatalogSplitJobConflict, err)
}

// V4ActivationFenceValue checks the catalog at the supplied applied snapshot.
// A retry must match the persisted bytes and allocator sentinel exactly.
func (s *CatalogStore) V4ActivationFenceValue(ctx context.Context, snap CatalogSnapshot, groups []raftbootstrap.Identity) (value []byte, held bool, err error) {
	if err := ensureCatalogStore(s); err != nil {
		return nil, false, err
	}
	value, err = canonicalV4ActivationFence(snap, groups)
	if err != nil {
		return nil, false, err
	}
	for _, prefix := range []string{catalogSplitJobPrefix, catalogSplitJobHistoryPrefix} {
		entries, err := s.store.ScanAt(ctx, []byte(prefix), prefixScanEnd([]byte(prefix)), 1, snap.ReadTS)
		if err != nil {
			return nil, false, errors.Wrap(err, "check split catalog for V11 activation")
		}
		if len(entries) != 0 {
			return nil, false, errors.Wrap(ErrCatalogSplitJobConflict, "V11 activation requires empty live and historical split catalogs")
		}
	}
	return s.matchV4ActivationFenceAt(ctx, snap.ReadTS, value)
}

func (s *CatalogStore) matchV4ActivationFenceAt(ctx context.Context, ts uint64, value []byte) ([]byte, bool, error) {
	next, err := s.nextSplitJobIDAt(ctx, ts)
	if err != nil {
		return nil, false, err
	}
	old, err := s.store.GetAt(ctx, CatalogV4ActivationFenceKey(), ts)
	switch {
	case errors.Is(err, store.ErrKeyNotFound) && next == 0:
		return value, false, nil
	case err == nil && next == math.MaxUint64 && bytes.Equal(old, value):
		return old, true, nil
	default:
		return nil, false, errors.Wrap(errors.Join(ErrCatalogSplitJobConflict, err), "prior split allocation or incompatible V11 activation fence")
	}
}

func canonicalV4ActivationFence(snap CatalogSnapshot, groups []raftbootstrap.Identity) ([]byte, error) {
	if snap.ReadTS == 0 || snap.Version == 0 || len(snap.Routes) == 0 || len(groups) == 0 {
		return nil, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	ids := slices.Clone(groups)
	slices.SortFunc(ids, func(a, b raftbootstrap.Identity) int { return cmp.Compare(a.Group, b.Group) })
	raw := appendU64([]byte("elastickv/v11/empty-split-catalog/v1\x00"), snap.Version)
	raw = appendU64(raw, uint64(len(ids)))
	for i, id := range ids {
		if id.Cluster == (raftbootstrap.UUID{}) || (i > 0 && id.Group == ids[i-1].Group) {
			return nil, errors.WithStack(ErrCatalogSplitJobConflict)
		}
		raw = appendU64(raw, id.Group)
		raw = append(raw, id.Cluster[:]...)
	}
	return appendV4ActivationFenceRoutes(raw, snap.Routes, ids)
}

func appendV4ActivationFenceRoutes(raw []byte, routes []RouteDescriptor, ids []raftbootstrap.Identity) ([]byte, error) {
	// SnapshotAt returns routes in canonical catalog order.
	raw = appendU64(raw, uint64(len(routes)))
	for _, route := range routes {
		_, covered := slices.BinarySearchFunc(ids, route.GroupID, func(id raftbootstrap.Identity, group uint64) int { return cmp.Compare(id.Group, group) })
		if !covered || route.State != RouteStateActive || route.MigrationJobID != 0 || route.MinWriteTSExclusive != 0 {
			return nil, errors.WithStack(ErrCatalogSplitJobConflict)
		}
		desc, err := EncodeRouteDescriptor(route)
		if err != nil {
			return nil, err
		}
		hash := sha256.Sum256(desc)
		raw = append(raw, hash[:]...)
	}
	return raw, nil
}
