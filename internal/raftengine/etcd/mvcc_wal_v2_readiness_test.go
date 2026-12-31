package etcd

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/runtimehealth"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2ReadinessUnderContinuousAppend(t *testing.T) {
	if testing.Short() || !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer overlay and two full inspection windows")
	}
	cluster, replicas := openInspectedCluster(t)
	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, true)
	leader := cluster.requireLeader(0).engine
	cluster.waitForAllApplied(proposeWALV2TestValue(t, leader, 2, "before readiness sampling"))

	servers := make([]*httptest.Server, len(cluster.nodes))
	storages := make([]*nativeRaftStorage, len(cluster.nodes))
	for i, node := range cluster.nodes {
		engine := node.engine
		native, ok := nativeStorageFor(engine.persist)
		require.True(t, ok)
		require.NotNil(t, native.scrub)
		storages[i] = native
		probe := runtimehealth.New(node.peer.ID)
		probe.SetSources([]runtimehealth.Source{{GroupID: cluster.groupID, Engine: func() runtimehealth.Engine { return engine }}})
		probe.MarkServing()
		go probe.Run(t.Context())
		server := httptest.NewServer(probe.Handler())
		server.Client().Timeout = 2 * time.Second
		t.Cleanup(server.Close)
		servers[i] = server
		require.Eventually(t, func() bool {
			return probe.Current(t.Context()).Ready
		}, 5*time.Second, 20*time.Millisecond)
	}

	window := storages[0].scrub.policy.maxAge + 5*time.Second
	runWALV2ReadinessWindow(t, leader, servers, storages, window, 3, true)
	follower := cluster.nodes[2]
	require.Equal(t, raftengine.StateFollower, follower.engine.State())
	follower.server.Stop()
	require.NoError(t, follower.engine.Close())
	follower.adminEngine.Store(nil)
	follower.engine = nil
	runWALV2ReadinessWindow(t, leader, servers[:2], storages[:2], window, 10000, false)
}

func runWALV2ReadinessWindow(t *testing.T, leader *Engine, servers []*httptest.Server, storages []*nativeRaftStorage, window time.Duration, firstTS uint64, stallFollower bool) {
	t.Helper()
	before := make([]time.Time, len(storages))
	for i, s := range storages {
		s.mu.Lock()
		before[i] = s.scrub.lastVerified
		s.mu.Unlock()
	}
	ctx, cancel := context.WithTimeout(t.Context(), window)
	defer cancel()
	stall := make(chan bool, 1)
	if stallFollower {
		go func() { stall <- holdWALV2FollowerThroughDeadline(ctx, storages[1], before[1]) }()
	}
	writes := make(chan walV2ReadinessWrites, 1)
	go func() { writes <- driveWALV2ReadinessWrites(ctx, leader, firstTS) }()

	check := time.NewTicker(100 * time.Millisecond)
	defer check.Stop()
	samples := make([]int, len(servers))
	failures := make([]int, len(servers))
	var lastFailure string
sampling:
	for {
		select {
		case <-ctx.Done():
			break sampling
		case <-check.C:
			for i, server := range servers {
				response, err := server.Client().Get(server.URL + "/readyz")
				require.NoError(t, err)
				body, err := io.ReadAll(response.Body)
				require.NoError(t, response.Body.Close())
				require.NoError(t, err)
				samples[i]++
				if response.StatusCode != http.StatusOK {
					failures[i]++
					lastFailure = response.Status + " " + string(body)
				}
			}
		}
	}
	result := <-writes
	if stallFollower {
		require.True(t, <-stall, "test must hold the follower storage lock across the original verification deadline")
	}
	longestGap := max(result.longestGap, time.Since(result.lastCommit))
	t.Logf("%d live voters, %s, /readyz samples %v, failed %v, %d committed writes, %d rejected writes, longest commit gap %s",
		len(servers), window, samples, failures, result.committed, result.rejected, longestGap.Round(time.Millisecond))
	require.Equal(t, make([]int, len(servers)), failures, "%s", lastFailure)
	require.Less(t, longestGap, storages[0].scrub.policy.interval, "commits must continue throughout the inspection window")
	require.Zero(t, result.rejected, "first rejected write: %v", result.firstFailure)
	for i, s := range storages {
		s.mu.Lock()
		at, first := s.scrub.lastVerified, s.scrub.firstScan
		s.mu.Unlock()
		require.NotNil(t, first)
		require.Equal(t, "background", first.mode)
		require.True(t, at.After(before[i]), "voter %d did not advance its verification deadline", i)
		remaining := time.Until(at.Add(s.scrub.policy.maxAge))
		require.Positive(t, remaining, "voter %d verification deadline expired", i)
		t.Logf("voter %d advanced full verification by %s, %s until deadline", i, at.Sub(before[i]).Round(time.Millisecond), remaining.Round(time.Millisecond))
	}
	require.Equal(t, raftengine.StateLeader, leader.State())
}

// A short disk stall makes an expired inspection visible to the HTTP sampler
// even when exclusive readback on the test machine would finish within one tick.
func holdWALV2FollowerThroughDeadline(ctx context.Context, s *nativeRaftStorage, lastVerified time.Time) bool {
	deadline := lastVerified.Add(s.scrub.policy.maxAge)
	select {
	case <-ctx.Done():
		return false
	case <-time.After(time.Until(deadline.Add(-200 * time.Millisecond))):
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-ctx.Done():
		return false
	case <-time.After(2 * time.Second):
		return true
	}
}

type walV2ReadinessWrites struct {
	committed, rejected int
	firstFailure        error
	longestGap          time.Duration
	lastCommit          time.Time
}

func driveWALV2ReadinessWrites(ctx context.Context, leader *Engine, ts uint64) walV2ReadinessWrites {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	value := []byte(strings.Repeat("v", 8<<10))
	result := walV2ReadinessWrites{lastCommit: time.Now()}
	for {
		select {
		case <-ctx.Done():
			return result
		case <-tick.C:
		}
		payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: ts,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("wal-v2"), Value: value}},
		}}})
		if err == nil {
			_, err = leader.Propose(ctx, payload)
		}
		ts++
		if ctx.Err() != nil {
			return result
		}
		if err != nil {
			result.rejected++
			if result.firstFailure == nil {
				result.firstFailure = err
			}
			continue
		}
		result.committed++
		now := time.Now()
		result.longestGap = max(result.longestGap, now.Sub(result.lastCommit))
		result.lastCommit = now
	}
}
