package server

import (
	"context"
	"os"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/kv"
	"golang.org/x/sync/errgroup"
)

const redisFenceGCEnv = "ELASTICKV_SINGLE_GROUP_REDIS_FENCE_GC"

func startRedisFenceGC(ctx context.Context, eg *errgroup.Group, cfg noderuntime.RuntimeConfig,
	groups map[uint64]*kv.ShardGroup, domain *clusterbootstrap.BootstrapDomain,
) {
	setting := os.Getenv(redisFenceGCEnv)
	if domain != nil || len(cfg.Groups) != 1 || (setting != "" && setting != "true") {
		return
	}
	groupID := cfg.Groups[0].ID
	group := groups[groupID]
	if groupID == noderuntime.DedicatedTSORaftGroupID || groupID != cfg.DefaultGroup || group == nil {
		return
	}
	eg.Go(func() error {
		kv.RunRedisFenceGC(ctx, groupID, group)
		return nil
	})
}
