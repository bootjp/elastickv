package server

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type exactRedisFenceReader interface {
	CommittedVersionAt(context.Context, []byte, uint64) (bool, error)
}

type protectedFenceReclamationResult struct {
	key                  []byte
	retired, replacement uint64
}

func assertProtectedV4FenceReclamation(t *testing.T, ctx context.Context, peers []*multiEnablementProcess,
	targets []*clusterbootstrap.GroupRuntime, routes *distribution.Engine, leader *clusterbootstrap.GroupRuntime, client *redis.Client,
	transfer func(),
) protectedFenceReclamationResult {
	t.Helper()
	t.Setenv(protectedRedisFenceGCEnv, "true")
	const list = "z-protected-fence-reclaim-canary"
	key := []byte(store.RedisFencePrefixes()[2] + list)
	require.NoError(t, client.RPush(ctx, list, "first").Err())
	original := protectedListFenceTS(t, ctx, routes, leader, list, leader.Store.LastCommitTS())
	require.Positive(t, original)
	waitForProtectedFencePoints(t, ctx, targets, key, original, true)

	gcCtx, stop := context.WithCancel(ctx)
	var workers errgroup.Group
	defer func() {
		stop()
		require.NoError(t, workers.Wait())
	}()
	trackers := make([]*kv.ActiveTimestampTracker, len(peers))
	for i, peer := range peers {
		trackers[i] = kv.NewActiveTimestampTracker()
		defer trackers[i].Close()
		target := targets[i]
		testutil.RequireType[store.RetentionController](t, target.Store).SetMinRetainedTS(original)
		groups := map[uint64]*kv.ShardGroup{target.Spec.ID: {Engine: target.SnapshotEngine(), Store: target.Store}}
		startProtectedRedisFenceGC(gcCtx, &workers, peer.runtime, distribution.NewCatalogStore(peer.runtime.Store), groups, trackers[i])
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, target := range targets {
			progressStore := testutil.RequireType[store.RedisFenceGCStateReader](t, target.Store)
			progress, err := progressStore.RedisFenceGCProgress(ctx)
			require.NoError(c, err)
			require.GreaterOrEqual(c, progress.ReadFloor, original, "retirement must advance the replicated conflict floor")
		}
	}, enablementE2EWait, 100*time.Millisecond)
	waitForProtectedFencePoints(t, ctx, targets, key, original, true)

	pin := kv.BackupPinID{1}
	deadline, hasDeadline := ctx.Deadline()
	require.True(t, hasDeadline)
	for i, target := range targets {
		require.NoError(t, trackers[i].PinWithDeadlineForGroup(pin, target.Spec.ID, original, deadline))
	}
	require.NoError(t, client.RPush(ctx, list, "replacement").Err())
	replacement := protectedListFenceTS(t, ctx, routes, leader, list, leader.Store.LastCommitTS())
	require.Greater(t, replacement, original)
	waitForProtectedFencePoints(t, ctx, targets, key, replacement, true)
	for _, target := range targets {
		testutil.RequireType[store.RetentionController](t, target.Store).SetMinRetainedTS(original + 1)
	}
	assertProtectedFencePinned(t, ctx, targets, key, original)
	jepsen := startProtectedV4Jepsen(t, ctx, client)
	if jepsen != nil {
		jepsen.waitForMovedWrite(t, ctx, 0)
	}
	transfer()
	releaseProtectedFencePins(t, ctx, trackers, targets, pin, key, original)
	waitForProtectedFencePoints(t, ctx, targets, key, original, false)
	waitForProtectedFencePoints(t, ctx, targets, key, replacement, true)
	if jepsen != nil {
		jepsen.waitForMovedWrite(t, ctx, jepsen.movedWrites.Load())
		<-jepsen.done
		require.NoError(t, jepsen.err)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := client.LRange(ctx, list, 0, -1).Result()
		require.NoError(c, err)
		require.Equal(c, []string{"first", "replacement"}, got)
	}, enablementE2EWait, 100*time.Millisecond)
	return protectedFenceReclamationResult{key: key, retired: original, replacement: replacement}
}

func assertProtectedFencePinned(t *testing.T, ctx context.Context, targets []*clusterbootstrap.GroupRuntime, key []byte, stamp uint64) {
	t.Helper()
	require.Never(t, func() bool {
		for _, target := range targets {
			reader := testutil.RequireType[exactRedisFenceReader](t, target.Store)
			found, err := reader.CommittedVersionAt(ctx, key, stamp)
			if err != nil || !found {
				return true
			}
		}
		return false
	}, 3*time.Second, 100*time.Millisecond, "backup pin blocks physical deletion on every replica")
}

func releaseProtectedFencePins(t *testing.T, ctx context.Context, trackers []*kv.ActiveTimestampTracker,
	targets []*clusterbootstrap.GroupRuntime, pin kv.BackupPinID, key []byte, stamp uint64,
) {
	t.Helper()
	for _, target := range targets {
		reader := testutil.RequireType[exactRedisFenceReader](t, target.Store)
		found, err := reader.CommittedVersionAt(ctx, key, stamp)
		require.NoError(t, err)
		require.True(t, found, "certified point must remain until pins are released")
	}
	for i, target := range targets {
		trackers[i].ReleaseBackupPinForGroup(pin, target.Spec.ID)
	}
}

func waitForProtectedFencePoints(t *testing.T, ctx context.Context, targets []*clusterbootstrap.GroupRuntime,
	key []byte, stamp uint64, expected bool,
) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, target := range targets {
			reader := testutil.RequireType[exactRedisFenceReader](t, target.Store)
			present, err := reader.CommittedVersionAt(ctx, key, stamp)
			require.NoError(c, err)
			require.Equal(c, expected, present, "node %s group %d", target.Spec.Address, target.Spec.ID)
		}
	}, enablementE2EWait, 100*time.Millisecond)
}
