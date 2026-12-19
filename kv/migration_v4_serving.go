package kv

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// GenerationLookup resolves a physical interval against a committed local
// participant record. Never consult another node or a routing cache in apply.
type GenerationLookup func(ctx context.Context, st store.MVCCStore, group, routeID uint64, start, end []byte) (store.GenerationBinding, error)

func WithGenerationLookup(lookup GenerationLookup) FSMOption {
	return func(f *kvFSM) { f.generationLookup = lookup }
}

func (g *ShardGroup) ConfigureGenerationLookup(lookup GenerationLookup) { g.generationLookup = lookup }

func (g *ShardGroup) generationRoute(ctx context.Context, route distribution.Route) bool {
	if route.StagedVisibilityActive || route.MinWriteTSExclusive == 0 {
		return false
	}
	st, ok := g.Store.(store.RaftControlMetadataStore)
	if !ok {
		return false
	}
	// Legacy promoted ranges can also have a write floor. Only an absent
	// activation permits the legacy fallback, never a broken policy.
	_, _, err := store.ReadRoutePolicy(ctx, st)
	return !errors.Is(err, store.ErrKeyNotFound)
}

func (g *ShardGroup) generationFor(ctx context.Context, route distribution.Route, start, end []byte) (store.GenerationBinding, store.RaftControlMetadataStore, error) {
	st, ok := g.Store.(store.RaftControlMetadataStore)
	if !ok || g.generationLookup == nil {
		return store.GenerationBinding{}, nil, ErrRouteCutoverPending
	}
	b, err := g.generationLookup(ctx, g.Store, route.GroupID, route.RouteID, start, end)
	if errors.Is(err, store.ErrKeyNotFound) {
		return store.GenerationBinding{}, nil, ErrRouteCutoverPending
	}
	if err != nil || b.Group != route.GroupID || b.RouteID != route.RouteID || b.Floor != route.MinWriteTSExclusive {
		return store.GenerationBinding{}, nil, errors.Join(ErrRouteCutoverPending, err)
	}
	return b, st, nil
}

func (g *ShardGroup) generationCommit(ctx context.Context, route distribution.Route, key []byte, ts uint64) (uint64, bool, error) {
	b, st, err := g.generationFor(ctx, route, key, nextScanCursor(key))
	if err != nil {
		return 0, false, err
	}
	stamp, exists, err := b.CommitAt(ctx, st, key, ts)
	return stamp, exists, errors.WithStack(err)
}

func (g *ShardGroup) generationPresence(ctx context.Context, route distribution.Route, keys [][]byte, ts uint64) ([]bool, bool, error) {
	out := make([]bool, len(keys))
	for i, key := range keys {
		_, exists, err := g.generationCommit(ctx, route, key, ts)
		if err != nil {
			return nil, true, err
		}
		out[i] = exists
	}
	return out, true, nil
}

func (g *ShardGroup) generationPoint(ctx context.Context, route distribution.Route, key []byte, ts uint64) (store.VersionedValue, error) {
	b, st, err := g.generationFor(ctx, route, key, nextScanCursor(key))
	if err != nil {
		return store.VersionedValue{}, err
	}
	v, err := b.GetAt(ctx, st, key, ts)
	return v, errors.WithStack(err)
}

func (s *ShardStore) scanVisibleRoute(ctx context.Context, g *ShardGroup, route distribution.Route, start, end []byte, limit int, ts uint64, reverse bool) ([]*store.KVPair, error) {
	if routeHasStagedVisibility(route) {
		return s.scanRouteWithStagedVisibility(ctx, g, route, start, end, limit, ts, reverse)
	}
	if g.generationRoute(ctx, route) {
		b, st, err := g.generationFor(ctx, route, start, end)
		if err != nil {
			return nil, err
		}
		rows, err := b.ScanAt(ctx, st, start, end, limit, ts, reverse)
		return rows, errors.WithStack(err)
	}
	if reverse {
		return localReverseScanRows(ctx, g.Store, start, end, limit, ts)
	}
	rows, err := g.Store.ScanAt(ctx, start, end, limit, ts)
	return rows, errors.WithStack(err)
}

// A current scoped token implies an applied owner. Missing its replicated
// decision or generation is a local apply failure, not a client verdict.
var errAppliedGenerationUnavailable = errors.New("applied V4 generation unavailable")

func (f *kvFSM) bindGenerationCAS(ctx context.Context, key []byte, floor uint64) (context.Context, error) {
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok || f.generationLookup == nil {
		return nil, errAppliedGenerationUnavailable
	}
	b, err := f.generationLookup(ctx, f.store, f.shardGroupID, 0, key, nextScanCursor(key))
	if err != nil {
		return nil, errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	if b.Group != f.shardGroupID || b.Floor != floor {
		return nil, errAppliedGenerationUnavailable
	}
	bound, err := b.BindApply(ctx, st)
	if err != nil {
		return nil, errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	return bound, nil
}
