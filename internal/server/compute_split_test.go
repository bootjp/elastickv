package server

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/distribution/autosplit"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/serverwiring"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// Keep the same compute channel while the ingress loses leadership and
// ownership of one of the two strings moves to another Raft group.
func TestComputeTransferAndSplit(t *testing.T) {
	nodes, endpoints, clients, source := splitAcceptanceCluster(t, true)
	ingress := nodes[source]
	compute := startComputeIngress(t, ingress)
	key := []byte("cache:z")
	wrapped := []byte("!redis|str|cache:z")
	other := []byte("cache:a")
	for _, k := range [][]byte{other, wrapped} {
		require.Eventually(t, func() bool { return rawPutWithTimeout(clients[source], k, []byte("before")) == nil }, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	}
	get := func(k []byte) string {
		return string(adapter.RedisComputeCommand(t.Context(), compute, [][]byte{[]byte("GET"), k}))
	}
	check := func(k []byte, want string) {
		t.Helper()
		var reply string
		require.Eventually(t, func() bool {
			reply = get(k)
			return !strings.HasPrefix(reply, "-TRYAGAIN ")
		}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		require.Equal(t, want, reply, "key %q", k)
	}
	const before = "$6\r\nbefore\r\n"
	check(key, before)
	check(other, before)
	target := (source + 1) % len(nodes)
	admin, ok := ingress.engineForGroup(1).(raftengine.Admin)
	require.True(t, ok)
	checkComputeDuringTransition(t, func() string { return get(key) }, before, func() {
		ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2ERPCRequestTimeout)
		err := admin.TransferLeadershipToServer(ctx, endpoints[target].id, endpoints[target].raftAddrs[1])
		cancel()
		require.NoError(t, err)
		waitForGroupLeaderOnNode(t, nodes, 1, target, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		check(key, before)
		waitComputeCutover(t, nodes[target])
	})
	assertBootstrapSplitMigrationDataMoved(t, nodes, wrapped, []byte("before"))
	check(key, before)
	group2 := waitForGroupLeader(t, nodes, 2, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	require.Eventually(t, func() bool { return rawPutWithTimeout(clients[group2], wrapped, []byte("after")) == nil }, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
	check(key, "$5\r\nafter\r\n")
	check(other, before)
}

func startComputeIngress(t *testing.T, node *bootstrapE2ENode) pb.ComputeReadClient {
	t.Helper()
	ca := testutil.NewComputeCA(t)
	flags := parseStorageFlags(t, append([]string{"--storageOnly"}, computeArgs(t, ca, "127.0.0.1:0")...)...)
	_, _, _, _, err := resolveValidatedRuntimeInputs(flags)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	eg, ctx := errgroup.WithContext(ctx)
	t.Cleanup(func() { cancel(); require.NoError(t, eg.Wait()) })
	gate := &clusterbootstrap.StartupPublicKVGate{}
	gate.MarkReady()
	runner := runtimeServerRunner{ctx: ctx, lc: &net.ListenConfig{}, storageOnly: true, compute: flags.listeners.compute.resolved,
		publicKVGate: gate, shardStore: node.shardStore, coordinate: clusterbootstrap.NewStartupGatedCoordinator(node.coordinate, gate), readTracker: node.readTracker}
	require.NoError(t, runner.prepareComputeListener())
	addr := runner.computeListener.Addr().String()
	runComputeServer(ctx, eg, runner.computeServer, runner.computeListener)
	return pb.NewComputeReadClient(dialComputeTest(t, ca, addr, "compute.example"))
}

// Arm the reader before the transfer and keep it running through the split.
// Validate every reply, including the last outstanding GET before returning.
func checkComputeDuringTransition(t *testing.T, get func() string, expected string, transition func()) {
	t.Helper()
	started := make(chan struct{})
	done := make(chan struct{})
	var reader errgroup.Group
	reader.Go(func() error {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		actual := get()
		close(started)
		for {
			if actual != expected && !strings.HasPrefix(actual, "-TRYAGAIN ") {
				return errors.Newf("unexpected read during transfer or split: %q", actual)
			}
			select {
			case <-done:
				return nil
			case <-ticker.C:
				actual = get()
			}
		}
	})
	defer func() {
		close(done)
		require.NoError(t, reader.Wait())
	}()
	<-started
	transition()
}

func waitComputeCutover(t *testing.T, leader *bootstrapE2ENode) {
	t.Helper()
	snapshot, err := leader.distCatalog.Snapshot(t.Context())
	require.NoError(t, err)
	require.Len(t, snapshot.Routes, 1)
	result, err := (serverwiring.DistributionSplitter{Server: leader.distServer}).SplitRange(t.Context(), autosplit.SplitRequest{
		ExpectedCatalogVersion: snapshot.Version, RouteID: snapshot.Routes[0].RouteID, SplitKey: []byte("cache:m"), TargetGroupID: 2,
	})
	require.NoError(t, err)
	require.NotZero(t, result.JobID)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		jobs, err := leader.distCatalog.ListSplitJobs(ctx)
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		require.Equal(t, result.JobID, jobs[0].JobID)
		if jobs[0].Phase == distribution.SplitJobPhaseDone {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("split stopped at %d: %s", jobs[0].Phase, jobs[0].LastError)
		case <-ticker.C:
		}
	}
}
