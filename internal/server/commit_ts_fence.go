package server

import (
	"context"
	"flag"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

func configureCommitTSFenceActivation(coordinate *kv.ShardedCoordinator, flags consistencyFlags, runtimes []*clusterbootstrap.GroupRuntime) {
	if !flags.commitTSFence {
		return
	}
	if flags.prefixCommitTSFence {
		coordinate.WithPrefixCommitTSFenceActivation()
	} else {
		coordinate.WithCommitTSFenceActivation()
	}
	coordinate.WithCommitTSFenceActivationReady(func() bool {
		return commitTSFenceRuntimesReady(runtimes)
	})
}

// consistencyFlags are rollout gates for cross-group read and commit
// ordering features that every node must understand before they are
// enabled.
type consistencyFlags struct {
	commitTSFence        bool
	prefixCommitTSFence  bool
	versionCAS           bool
	readWatermarkAdvance bool
}

func (f *consistencyFlags) register(fs *flag.FlagSet) {
	fs.BoolVar(&f.versionCAS, "versionCAS", false, "Enable versioned reads and CAS. A fresh activation fixes ownership on one protected data group; multiple data groups require already-applied scoped policies")
	fs.BoolVar(&f.commitTSFence, "commitTSFence", false, "Reserved for replicated catalog bootstrap; activation is rejected until the startup catalog no longer writes outside Raft")
	fs.BoolVar(&f.prefixCommitTSFence, "prefixCommitTSFence", false, "Upgrade the replicated commit timestamp fence to include prefix deletion after upgrading all group replicas and learners. Requires --commitTSFence")
	fs.BoolVar(&f.readWatermarkAdvance, "readWatermarkAdvance", false, "Raise a lagging group's commit watermark before a cross-group snapshot read so late one-phase writes cannot land below the snapshot; enable only after every node runs a binary that understands the advance entry")
}

func validateCommitTSFenceStartup(enabled, protected bool) error {
	if enabled && !protected {
		return errors.New("commitTSFence requires protected Raft catalog bootstrap; legacy startup catalog writes outside Raft")
	}
	return nil
}

func validateNoExistingCommitTSFenceActivation(ctx context.Context, runtimes []*clusterbootstrap.GroupRuntime, protected bool) error {
	for _, rt := range runtimes {
		if rt == nil || rt.Store == nil {
			continue
		}
		active, err := kv.CommitTSFenceEnabled(ctx, rt.Store)
		if err != nil {
			return errors.Wrapf(err, "read commit-ts fence activation for group %d", rt.Spec.ID)
		}
		if active && !protected {
			return errors.WithStack(errors.Newf("group %d has an active commit-ts fence; protected Raft catalog bootstrap is required before startup", rt.Spec.ID))
		}
	}
	return nil
}
