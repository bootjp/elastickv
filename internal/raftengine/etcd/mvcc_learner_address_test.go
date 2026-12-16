package etcd

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestMVCCDemotionMovesVerifiedRoute(t *testing.T) {
	t.Run("sync WAL tail", func(t *testing.T) { checkMVCCDemotionMovesVerifiedRoute(t, false, "wal-tail", "explicit") })
	t.Run("async checkpoint", func(t *testing.T) { checkMVCCDemotionMovesVerifiedRoute(t, true, "checkpoint", "explicit") })
}

func TestMVCCAddresslessDemotionPersistsVerifiedRoute(t *testing.T) {
	for _, async := range []bool{false, true} {
		for _, boundary := range []string{"wal-tail", "checkpoint"} {
			t.Run(boundary+"/async="+strconv.FormatBool(async), func(t *testing.T) {
				checkMVCCDemotionMovesVerifiedRoute(t, async, boundary, "implicit")
			})
		}
	}
}

func TestMVCCAddresslessLearnerRetryKeepsConcurrentAddress(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run("async="+strconv.FormatBool(async), func(t *testing.T) {
			checkMVCCDemotionMovesVerifiedRoute(t, async, "checkpoint", "retry")
		})
	}
}

func checkMVCCDemotionMovesVerifiedRoute(t *testing.T, async bool, boundary, mode string) {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	for i, node := range nodes {
		peers[i].Suffrage = SuffrageVoter
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	f := newMVCCPromotionTestFixture(t)
	yNode, xNode, cNode := nodes[0], nodes[1], nodes[2]
	xNew := listenLateAddressUpdate(t, "127.0.0.1:0")
	address := xNew.Addr().String()
	var probes atomic.Int32
	var x, c *Engine
	var receipt mvccWALRecoveryReceipt
	var index, term uint64
	var participation raftengine.LearnerSnapshotRequest

	require.True(t, t.Run("transfer and demote", func(sub *testing.T) {
		ctx, cancel := context.WithTimeout(sub.Context(), 4*mvccLearnerTestWait)
		defer cancel()
		y, base, initial := openLateAddressUpdateFollower(sub, yNode, peers, f, async, boundary, 100*time.Millisecond)
		receipt = initial
		sub.Setenv(snapshotEveryEnvVar, strconv.Itoa(defaultSnapshotEvery))
		xConfig := lateAddressUpdateSourceConfig(t, xNode, peers, f, base)
		xConfig.TickInterval = time.Minute
		advertised := xNode.peer.Address
		if mode == "implicit" {
			advertised = address
			xConfig.LocalAddress = address
		}
		var err error
		x, err = Open(t.Context(), xConfig)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, x.Close()) })
		old := serveLateAddressUpdate(t, xNode.lis, x.transport)
		moved := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if info.FullMethod == pb.EtcdRaft_CheckSnapshotRoutes_FullMethodName {
				probes.Add(1)
			}
			return handler(ctx, req)
		}))
		x.transport.Register(moved)
		go func() { _ = moved.Serve(xNew) }()
		t.Cleanup(moved.Stop)
		c = openSnapshotRouteStartupNode(t, lateAddressUpdateSourceConfig(t, cNode, peers, f, base), cNode.lis)
		transferLearnerAddressLeadership(sub, ctx, y, x, c, advertised, async && boundary == "wal-tail")
		switch mode {
		case "implicit":
			old.Stop()
			index = addLearnerAfterStorageSettles(sub, ctx, y, x.localID, "")
		case "retry":
			index = demoteAfterPausedLearnerRetry(sub, ctx, y, xNode.peer, address, &probes)
		default:
			index = addLearnerAfterStorageSettles(sub, ctx, y, x.localID, address)
		}
		old.Stop()
		term = y.Status().Term
		assert.Positive(sub, probes.Load(), "admission must probe the proposed listener")
		if mode != "implicit" {
			checkDemotedPeerRoute(sub, y, xNode.peer, address, term)
		}
		participation = learnerAddressParticipation(sub, y, x.nodeID)
		checkLateAddressQuorum(sub, y, x)
		require.NoError(sub, y.Close())
	}))

	var durable mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(yNode.dir, mvccWALCommitFile, &durable))
	require.GreaterOrEqual(t, durable.Boundary.Commit, index)
	require.Equal(t, boundary == "checkpoint", durable.Boundary.SnapshotIndex >= index,
		"expected %s recovery at configuration %d, snapshot index %d", boundary, index, durable.Boundary.SnapshotIndex)
	y := openLateAddressNode(t, yNode.dir, yNode.peer.Address, f.auth[1],
		mvccSnapshotCrashJournal(yNode.dir, receipt), async, 5*time.Millisecond, listenLateAddressUpdate(t, yNode.peer.Address))
	route, err := y.transport.peerFor(x.nodeID)
	require.NoError(t, err)
	require.Equal(t, address, route.Address, "recovered route for demoted learner")
	checkDemotedPeerRoute(t, y, xNode.peer, address, term)
	require.Equal(t, participation, learnerAddressParticipation(t, y, x.nodeID))
	if leader := snapshotRouteTestLeader(t, []*Engine{y, c}); leader != y {
		ctx, cancel := context.WithTimeout(t.Context(), mvccLearnerTestWait)
		defer cancel()
		require.NoError(t, leader.TransferLeadershipToServer(ctx, y.localID, y.localAddress))
	}
	checkLateAddressQuorum(t, y, x)
}

func transferLearnerAddressLeadership(t *testing.T, ctx context.Context, y, x, c *Engine, advertised string, pinWALTail bool) {
	t.Helper()
	require.Same(t, c, snapshotRouteTestLeader(t, []*Engine{x, c}))
	if pinWALTail {
		pin, err := c.ProposeAdmin(ctx, kv.EncodeBackupPinEntry(kv.BackupPinEntry{
			PinID: kv.BackupPinID{1}, ReadTS: 1, Deadline: time.Now().Add(time.Minute),
		}))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return y.AppliedIndex() >= pin.CommitIndex }, mvccLearnerTestWait, 10*time.Millisecond)
	}
	require.NoError(t, c.TransferLeadershipToServer(ctx, x.localID, ""))
	require.Eventually(t, func() bool {
		route := y.transport.verifiedRoute(x.nodeID)
		return route.term == x.Status().Term && route.peer.Address == advertised
	}, mvccLearnerTestWait, 10*time.Millisecond)
	require.NoError(t, x.TransferLeadershipToServer(ctx, y.localID, y.localAddress))
	require.Eventually(t, func() bool {
		status := y.Status()
		appliedTerm, err := y.storage.Term(status.AppliedIndex)
		return status.State == raftengine.StateLeader && err == nil && appliedTerm == status.Term
	}, mvccLearnerTestWait, 10*time.Millisecond)
}

func learnerAddressParticipation(t *testing.T, e *Engine, node uint64) raftengine.LearnerSnapshotRequest {
	t.Helper()
	view, err := e.mvccParticipationView(t.Context())
	require.NoError(t, err)
	return view.members[node]
}

func addLearnerAfterStorageSettles(t *testing.T, ctx context.Context, e *Engine, id, address string) uint64 {
	t.Helper()
	var index uint64
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var err error
		index, err = e.AddLearner(ctx, id, address, 0)
		if errors.Is(err, errTTLInlineAdmissionStoragePending) || errors.Is(err, errTTLInlineAdmissionSnapshotPending) {
			collect.Errorf("waiting for leader startup storage work: %v", err)
			return
		}
		assert.NoError(collect, err)
	}, mvccLearnerTestWait, 10*time.Millisecond)
	return index
}

type pausedMembershipRetryContext struct {
	context.Context
	once             sync.Once
	resolved, resume chan struct{}
}

func (ctx *pausedMembershipRetryContext) Err() error {
	ctx.once.Do(func() {
		close(ctx.resolved)
		select {
		case <-ctx.resume:
		case <-ctx.Done():
		}
	})
	return ctx.Context.Err()
}

func demoteAfterPausedLearnerRetry(t *testing.T, ctx context.Context, leader *Engine, peer Peer, address string, probes *atomic.Int32) uint64 {
	t.Helper()
	retry := &pausedMembershipRetryContext{Context: ctx, resolved: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan adminResult, 1)
	go func() {
		index, err := leader.AddLearner(retry, peer.ID, "", 0)
		done <- adminResult{index: index, err: err}
	}()
	// The first context check is at submission, after public API resolution.
	select {
	case <-retry.resolved:
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	committed := addLearnerAfterStorageSettles(t, ctx, leader, peer.ID, address)
	participation := learnerAddressParticipation(t, leader, peer.NodeID)
	require.Equal(t, committed, leader.Status().ConfigurationIndex)
	beforeRetry := probes.Load()
	close(retry.resume)
	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.Greater(t, result.index, committed)
		require.Greater(t, probes.Load(), beforeRetry, "retry admission must probe the committed listener")
		require.Equal(t, participation, learnerAddressParticipation(t, leader, peer.NodeID))
		return result.index
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
		return 0
	}
}

func checkDemotedPeerRoute(t *testing.T, engine *Engine, old Peer, address string, term uint64) {
	t.Helper()
	config, err := engine.Configuration(t.Context())
	require.NoError(t, err)
	require.Contains(t, config.Servers, raftengine.Server{ID: old.ID, Address: address, Suffrage: string(SuffrageLearner)})
	require.False(t, engine.transport.rememberVerifiedRoute(verifiedPeerRoute{peer: old, term: term}))
	route, err := engine.transport.peerFor(old.NodeID)
	require.NoError(t, err)
	require.Equal(t, address, route.Address)
}
