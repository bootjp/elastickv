package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const mvccLearnerSigningDirEnv = "ELASTICKV_MVCC_LEARNER_SIGNING_DIR"

type mvccLearnerInstallReader interface {
	PendingMVCCLearnerInstall(context.Context) (raftengine.LearnerSnapshotCompletion, bool, error)
}

func startMVCCLearnerCompletionWatchers(ctx context.Context, eg *errgroup.Group, runtimes []*clusterbootstrap.GroupRuntime,
	groups map[uint64]*kv.ShardGroup, replica uint64, adminToken string,
) error {
	dir := os.Getenv(mvccLearnerSigningDirEnv)
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) || adminToken == "" {
		return errors.New("MVCC learner completion requires an absolute signing directory and authenticated admin forwarding")
	}
	connCache := prepareAdminConnCache(ctx, eg, true, runtimes...)
	for _, rt := range runtimes {
		if rt == nil || rt.Store == nil {
			continue
		}
		signingPath := filepath.Join(dir, fmt.Sprintf("group-%d.pem", rt.Spec.ID))
		key, err := readMVCCActivationSigningKey(signingPath)
		if os.IsNotExist(errors.UnwrapAll(err)) {
			continue
		}
		if err != nil {
			return err
		}
		if err := startMVCCLearnerCompletionWatcher(ctx, eg, rt, proposerForGroup(rt, groups), connCache, replica, adminToken, key); err != nil {
			return err
		}
	}
	return nil
}

func startMVCCLearnerCompletionWatcher(ctx context.Context, eg *errgroup.Group, rt *clusterbootstrap.GroupRuntime,
	local raftengine.Proposer, connCache *kv.GRPCConnCache, replica uint64, adminToken string, key ed25519.PrivateKey,
) error {
	trust, err := loadMVCCActivationTrust(os.Getenv(mvccActivationDirEnv), rt.Spec.ID)
	if err != nil {
		return err
	}
	if trust == nil || !bytes.Equal(trust.Members[replica], key[ed25519.SeedSize:]) {
		return errors.New("MVCC learner signing key is not pinned for this replica")
	}
	reader, ok := rt.Engine.(mvccLearnerInstallReader)
	if !ok {
		return errors.New("Raft engine cannot report durable MVCC learner installs")
	}
	options := []kv.LeaderAdminProposerOption{kv.WithLeaderAdminToken(adminToken)}
	if rt.BootstrapDomain != nil {
		if rt.BootstrapNetwork == nil {
			return errors.New("protected MVCC learner completion requires the protected peer network")
		}
		options = append(options, kv.WithLeaderAdminStartupControlRPC(rt.Spec.ID,
			func(ctx context.Context, group uint64, address, method string, request, reply any) (bool, error) {
				return true, rt.BootstrapNetwork.Control.Invoke(ctx, group, address, method, request, reply)
			}))
	}
	proposer := kv.NewLeaderAdminProposer(rt.Engine, local, connCache, options...)
	eg.Go(func() error {
		watchMVCCLearnerCompletion(ctx, reader, proposer, key, rt.Spec.ID)
		return nil
	})
	return nil
}

func watchMVCCLearnerCompletion(ctx context.Context, reader mvccLearnerInstallReader, proposer raftengine.Proposer,
	key ed25519.PrivateKey, group uint64,
) {
	ticker := time.NewTicker(mvccActivationPollInterval)
	defer ticker.Stop()

	lastError := ""
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, mvccActivationProposalTimeout)
		err := submitMVCCLearnerCompletion(attempt, reader, proposer, key)
		cancel()
		if err != nil && err.Error() != lastError && ctx.Err() == nil {
			lastError = err.Error()
			slog.Warn("MVCC learner completion delivery failed", "group_id", group, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func submitMVCCLearnerCompletion(ctx context.Context, reader mvccLearnerInstallReader, proposer raftengine.Proposer,
	key ed25519.PrivateKey,
) error {
	proof, ready, err := reader.PendingMVCCLearnerInstall(ctx)
	if err != nil || !ready {
		return errors.WithStack(err)
	}
	statement, err := kv.MVCCLearnerCompletionSigningBytes(proof)
	if err != nil {
		return errors.WithStack(err)
	}
	proof.Signature = ed25519.Sign(key, statement)
	payload, err := kv.MarshalMVCCLearnerCompletion(proof)
	if err != nil {
		return errors.WithStack(err)
	}
	result, err := proposer.ProposeAdmin(ctx, payload)
	if err != nil {
		return errors.WithStack(err)
	}
	if result != nil {
		if rejection, ok := result.Response.(error); ok {
			return errors.WithStack(rejection)
		}
		if result.CommitIndex != 0 {
			return nil
		}
	}
	return errors.WithStack(kv.ErrMVCCLearnerCompletion)
}
