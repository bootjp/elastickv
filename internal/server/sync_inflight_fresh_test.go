package server

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/casbenchmark"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestSyncInflightFreshRequiresEveryMember(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	processes := startVersionCASStressCluster(t, base, multiEnablementIdentities(t, base))
	defer multiEnablementStop(t, processes)
	leader := multiEnablementLeader(t, processes)
	coord := clusterbootstrap.NewStartupGatedCoordinator(leader.coordinate, leader.gate)
	tracker := kv.NewActiveTimestampTracker()
	defer tracker.Close()
	address := grpctest.Serve(t, func(server *grpc.Server) {
		casbenchmark.Register(server, leader.shards, coord, tracker, clusterbootstrap.BootstrapRequestAdmissionForCoordinator(coord))
	})
	client := grpctest.Dial(t, address)
	key := []byte("bench1535/quorum")
	put := func(value string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := leader.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: []byte(value)}}})
		require.NoError(t, err)
	}
	put("seed")
	version, ok, err := leader.runtime.Store.LatestCommitTS(t.Context(), key)
	require.NoError(t, err)
	require.True(t, ok)
	fresh := func(version uint64) (uint64, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		result := new(pb.CompareAndSwapResponse)
		err := client.Invoke(ctx, casbenchmark.Prefix+"Fresh", &pb.CompareAndSwapRequest{Key: key, Value: []byte("fresh"), ExpectedCommitTs: version}, result)
		return result.GetNewCommitTs(), err
	}
	version, err = fresh(version)
	require.NoError(t, err)
	require.Positive(t, version)
	for _, member := range processes {
		if member != leader {
			multiEnablementStop(t, []*multiEnablementProcess{member})
			break
		}
	}
	_, err = fresh(version)
	require.ErrorContains(t, err, "replica capability check failed")
	before := leader.runtime.Engine.Status().CommitIndex
	put("quorum")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	owned, op, err := leader.domain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	index, err := leader.runtime.Engine.LinearizableRead(owned)
	require.NoError(t, err)
	require.Greater(t, index, before)
}
