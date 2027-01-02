package server

import (
	"context"
	"log/slog"
	"os"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const redisFenceGCEnv = "ELASTICKV_SINGLE_GROUP_REDIS_FENCE_GC"
const multiGroupRedisFenceGCEnv = "ELASTICKV_MULTI_GROUP_REDIS_FENCE_GC"

func startRedisFenceGC(ctx context.Context, eg *errgroup.Group, cfg noderuntime.RuntimeConfig,
	groups map[uint64]*kv.ShardGroup, domain *clusterbootstrap.BootstrapDomain,
) {
	if domain != nil {
		return
	}
	ids := noderuntime.DataGroupIDs(cfg.Groups)
	if !redisFenceGCEnabled(cfg, ids) {
		return
	}
	var catalogGroupID uint64
	if len(ids) > 1 {
		var err error
		catalogGroupID, err = distribution.CatalogGroupID(cfg.Engine)
		if err != nil {
			slog.WarnContext(ctx, "Redis fence GC requires an established catalog group", "error", err)
			return
		}
	}
	for _, id := range ids {
		if group := groups[id]; group != nil {
			eg.Go(func() error {
				kv.RunRedisFenceGC(ctx, id, group, catalogGroupID)
				return nil
			})
		}
	}
}

func redisFenceGCEnabled(cfg noderuntime.RuntimeConfig, ids []uint64) bool {
	const enabled = "true"
	if len(ids) > 1 {
		return os.Getenv(multiGroupRedisFenceGCEnv) == enabled
	}
	setting := os.Getenv(redisFenceGCEnv)
	return len(cfg.Groups) == 1 && len(ids) == 1 && ids[0] == cfg.DefaultGroup &&
		(setting == "" || setting == enabled)
}

const protectedRedisFenceGCEnv = "ELASTICKV_PROTECTED_REDIS_FENCE_GC"

func startProtectedRedisFenceGC(ctx context.Context, eg *errgroup.Group, root *clusterbootstrap.GroupRuntime,
	catalog *distribution.CatalogStore, groups map[uint64]*kv.ShardGroup, tracker *kv.ActiveTimestampTracker,
) {
	if root == nil || root.BootstrapDomain == nil || !protectedRedisFenceGCEnabled() {
		return
	}
	for id, group := range groups {
		if id == noderuntime.DedicatedTSORaftGroupID || group == nil {
			continue
		}
		eg.Go(func() error {
			kv.RunProtectedRedisFenceGC(ctx, id, group, root.BootstrapDomain.OperationAdmission, tracker, func(ctx context.Context, id uint64) (distribution.MigrationDecision, error) {
				return resolveProtectedRedisFenceCut(ctx, root, catalog, id)
			})
			return nil
		})
	}
}

func protectedRedisFenceGCEnabled() bool {
	const enabled = "true"
	return os.Getenv(protectedRedisFenceGCEnv) == enabled
}

func resolveProtectedRedisFenceCut(ctx context.Context, root *clusterbootstrap.GroupRuntime,
	catalog *distribution.CatalogStore, job uint64,
) (distribution.MigrationDecision, error) {
	read, finish, ts, err := beginProtectedV4RecoveryRead(ctx, root)
	if err != nil {
		return distribution.MigrationDecision{}, err
	}
	_, committed, err := catalog.RecoverMigrationAt(read, job, ts)
	if err == nil && committed == nil {
		err = kv.ErrRedisFenceGCUnsafe
	}
	if err := errors.Join(err, finish(err)); err != nil {
		return distribution.MigrationDecision{}, err
	}
	return *committed, nil
}
