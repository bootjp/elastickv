package server

import (
	"context"
	"fmt"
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

	waitJepsen, jepsenRunning := startProtectedV4Jepsen(t, ctx, client)
	if jepsenRunning {
		waitForProtectedJepsenWrite(t, ctx, client)
	}
	pin := kv.BackupPinID{1}
	for i, target := range targets {
		require.NoError(t, trackers[i].PinWithDeadlineForGroup(pin, target.Spec.ID, original, time.Now().Add(time.Minute)))
	}
	require.NoError(t, client.RPush(ctx, list, "replacement").Err())
	replacement := protectedListFenceTS(t, ctx, routes, leader, list, leader.Store.LastCommitTS())
	require.Greater(t, replacement, original)
	waitForProtectedFencePoints(t, ctx, targets, key, replacement, true)
	for _, target := range targets {
		testutil.RequireType[store.RetentionController](t, target.Store).SetMinRetainedTS(original + 1)
	}
	for _, target := range targets {
		reader := testutil.RequireType[exactRedisFenceReader](t, target.Store)
		require.Never(t, func() bool {
			found, readErr := reader.CommittedVersionAt(ctx, key, original)
			return readErr != nil || !found
		}, 3*time.Second, 100*time.Millisecond, "backup pin blocks physical deletion")
	}
	transfer()
	for i, target := range targets {
		trackers[i].ReleaseBackupPinForGroup(pin, target.Spec.ID)
	}
	waitForProtectedFencePoints(t, ctx, targets, key, original, false)
	waitForProtectedFencePoints(t, ctx, targets, key, replacement, true)
	got, err := client.LRange(ctx, list, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"first", "replacement"}, got)
	waitJepsen()
	return protectedFenceReclamationResult{key: key, retired: original, replacement: replacement}
}

func waitForProtectedJepsenWrite(t *testing.T, ctx context.Context, client *redis.Client) {
	t.Helper()
	keys := make([]string, 24)
	for i := range keys {
		keys[i] = fmt.Sprintf("z-%d", i)
	}
	require.Eventually(t, func() bool {
		count, err := client.Exists(ctx, keys...).Result()
		return err == nil && count > 0
	}, time.Minute, 200*time.Millisecond, "Jepsen must write the moved range before physical collection")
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
