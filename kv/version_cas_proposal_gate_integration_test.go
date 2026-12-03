package kv

import (
	"context"
	"crypto/sha256"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestAdaptiveCASProposesOneEntryForWaitingContenders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f, st := newCommitTSFenceFSM(t)
	enableCASApplyForTest(t, f)
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("before"), 10, 0))
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{Version: 1, Routes: []distribution.RouteDescriptor{
		{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive},
	}}))
	group := &ShardGroup{Engine: &recordingTSOEngine{state: raftengine.StateLeader}, Store: st}
	group.ConfigureVersionReadAdmission(func(context.Context) error { return nil })
	proxy := NewLeaderProxyForShardGroup(group, WithVersionCASAdmission(func(ctx context.Context) (context.Context, error) {
		return raftengine.WithVersionCASProof(ctx, raftengine.VersionCASProof{Term: 1, ConfigurationIndex: 1}), nil
	}))
	group.Txn = proxy
	groups := map[uint64]*ShardGroup{1: group}
	shards := NewShardStore(routes, groups)
	coord := NewShardedCoordinator(routes, groups, 1, NewHLC(), shards).WithAdaptiveVersionCASPrecheck(nil)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	var checks, proposals atomic.Int32
	check := proxy.tm.versionCASPrecheck
	proxy.tm.versionCASPrecheck = func(ctx context.Context, req *pb.Request) bool {
		checks.Add(1)
		return check(ctx, req)
	}
	apply := make(chan struct{})
	var releaseApply sync.Once
	unblock := func() { releaseApply.Do(func() { close(apply) }) }
	t.Cleanup(unblock)
	entered := make(chan struct{}, 8)
	var mu sync.Mutex
	index := uint64(1)
	proxy.tm.proposer = casCatalogProposer(func(ctx context.Context, payload []byte) (*raftengine.ProposalResult, error) {
		proposals.Add(1)
		entered <- struct{}{}
		select {
		case <-apply:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		mu.Lock()
		defer mu.Unlock()
		index++
		f.SetApplyIndex(index)
		return &raftengine.ProposalResult{CommitIndex: index, Response: f.Apply(payload)}, nil
	})
	results := make(chan error, 8)
	commit := func() {
		req := casApplyRequest(15, 20, 10, "key", "after")
		req.ObservedRouteVersion = 0
		_, err := group.ForwardTransaction(1).Commit(ctx, []*pb.Request{req})
		results <- err
	}
	go func() {
		req := casApplyRequest(0, 0, 10, "key", "after")
		req.ObservedRouteVersion = 0
		_, err := proxy.commitWithLocalStamp(ctx, []*pb.Request{req}, func(_ context.Context, requests []*pb.Request) (uint64, error) {
			requests[0].Ts = 15
			requests[0].Mutations[0].Value = EncodeTxnMeta(TxnMeta{PrimaryKey: []byte("key"), CommitTS: 20})
			return 20, nil
		})
		results <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for range 7 {
		go commit()
	}
	require.Eventually(t, func() bool { return checks.Load() >= 8 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, proposals.Load())
	unblock()
	successes := 0
	for range 8 {
		err := <-results
		if err == nil {
			successes++
		} else {
			require.True(t, IsCertifiedCASPrecheckMismatch(err), "%v", err)
		}
	}
	require.Equal(t, 1, successes)
	require.EqualValues(t, 1, proposals.Load(), "losers do not persist rejected entries")
	requireCASProgress(t, f, 2)
	row, err := store.GetVersionAt(t.Context(), st, []byte("key"), 30)
	require.NoError(t, err)
	require.EqualValues(t, 20, row.TS)
}

type casGateForwardServer struct {
	pb.UnimplementedInternalServer
	gate   *casProposalGate
	closed chan struct{}
}

func (s *casGateForwardServer) ForwardCompareAndSwapV2(ctx context.Context, req *pb.ForwardRequest) (*pb.ForwardResponse, error) {
	key := req.GetRequests()[0].GetMutations()[1].GetKey()
	release, err := s.gate.acquire(ctx, s.closed, sha256.Sum256(key), func() bool { return false })
	if err != nil {
		return nil, err
	}
	defer release()
	return &pb.ForwardResponse{Success: true, CommitIndex: 2, CommitTs: 20}, nil
}

func TestCASProposalGateReleasesBeforeLeadershipRetry(t *testing.T) {
	gate := newCASProposalGate(4)
	server := &casGateForwardServer{gate: gate, closed: make(chan struct{})}
	address := grpctest.Serve(t, func(s *grpc.Server) { pb.RegisterInternalServer(s, server) })
	engine := newStubFollowerEngine(address)
	engine.StateValue = raftengine.StateLeader
	engine.StatusValue.State = raftengine.StateLeader
	engine.VerifyErr = raftengine.ErrNotLeader
	proxy := NewLeaderProxyWithEngine(engine, WithVersionCASAdmission(func(ctx context.Context) (context.Context, error) { return ctx, nil }))
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	proxy.tm.versionCASProposals = gate
	proxy.tm.versionCASPrecheck = func(context.Context, *pb.Request) bool { return false }
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := casApplyRequest(0, 0, 10, "key", "after")
	req.ObservedRouteVersion = 0
	resp, err := proxy.Commit(ctx, []*pb.Request{req})
	require.NoError(t, err, "a retry returning to this group must not wait on its caller's own lane")
	require.EqualValues(t, 2, resp.CommitIndex)
	require.Empty(t, gate.active)
	require.Empty(t, gate.slots)
}
