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
	assertProtectedFencePinned(t, ctx, targets, key, original)
	waitJepsen, jepsenDone := startProtectedV4Jepsen(t, ctx, client)
	if jepsenDone != nil {
		waitForProtectedJepsenWrite(t, ctx, client, jepsenDone)
	}
	transfer()
	for i, target := range targets {
		trackers[i].ReleaseBackupPinForGroup(pin, target.Spec.ID)
	}
	waitForProtectedFencePoints(t, ctx, targets, key, original, false)
	waitForProtectedFencePoints(t, ctx, targets, key, replacement, true)
	select {
	case <-jepsenDone:
		t.Fatal("Jepsen finished before physical collection completed")
	default:
	}
	waitJepsen()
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

func waitForProtectedJepsenWrite(t *testing.T, ctx context.Context, client *redis.Client, done <-chan struct{}) {
	t.Helper()
	keys := make([]string, 24)
	for i := range keys {
		keys[i] = fmt.Sprintf("z-%d", i)
	}
	attempt, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			t.Fatal("Jepsen finished before writing the moved range")
		case <-attempt.Done():
			t.Fatal("Jepsen did not write the moved range before the deadline")
		case <-ticker.C:
			count, err := client.Exists(attempt, keys...).Result()
			if err == nil && count > 0 {
				return
			}
		}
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
