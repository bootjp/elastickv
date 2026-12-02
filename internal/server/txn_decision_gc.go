package server

import (
	"context"
	"math"
	"os"
	"strconv"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const txnDecisionGCEnv = "ELASTICKV_TXN_DECISION_GC"
const txnDecisionGCThroughEnv = "ELASTICKV_TXN_DECISION_GC_THROUGH"

func startTxnDecisionGC(ctx context.Context, eg *errgroup.Group, cfg noderuntime.RuntimeConfig,
	groups map[uint64]*kv.ShardGroup, domain *clusterbootstrap.BootstrapDomain, tracker *kv.ActiveTimestampTracker,
) error {
	ids := noderuntime.DataGroupIDs(cfg.Groups)
	if err := kv.ValidateTxnDecisionGCRoster(ctx, ids, groups); err != nil {
		return errors.WithStack(err)
	}
	if domain != nil || len(ids) == 0 || ids[0] != cfg.DefaultGroup || os.Getenv(txnDecisionGCEnv) == "false" {
		return nil
	}
	var ceiling uint64
	if setting := os.Getenv(txnDecisionGCThroughEnv); setting != "" {
		var err error
		ceiling, err = strconv.ParseUint(setting, 10, 64)
		if err != nil || ceiling == 0 || ceiling == math.MaxUint64 {
			return errors.New("ELASTICKV_TXN_DECISION_GC_THROUGH must be a positive HLC below the maximum")
		}
	}
	eg.Go(func() error {
		kv.RunTxnDecisionGC(ctx, ids, groups, ceiling, tracker)
		return nil
	})
	return nil
}
