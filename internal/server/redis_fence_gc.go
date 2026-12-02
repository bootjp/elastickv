package server

import (
	"context"
	"log/slog"
	"os"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/kv"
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
