package etcd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMVCCExistingVoterRetryPreservesVerifiedRoute(t *testing.T) {
	t.Run("sync WAL tail", func(t *testing.T) { checkMVCCExistingVoterRetry(t, false, "wal-tail") })
	t.Run("async checkpoint", func(t *testing.T) { checkMVCCExistingVoterRetry(t, true, "checkpoint") })
}

func checkMVCCExistingVoterRetry(t *testing.T, async bool, boundary string) {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	for i, node := range nodes {
		peers[i].Suffrage = SuffrageVoter
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	f := newMVCCPromotionTestFixture(t)
	yNode, xNode, cNode := nodes[0], nodes[1], nodes[2]
	xNew := listenLateAddressUpdate(t, "127.0.0.1:0")
	var receipt mvccWALRecoveryReceipt
	var xConfig OpenConfig
	var index uint64
	require.True(t, t.Run("transfer and retry", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*mvccLearnerTestWait)
		defer cancel()
		y, base, initial := openLateAddressUpdateFollower(t, yNode, peers, f, async, boundary, 100*time.Millisecond)
		receipt = initial
		xConfig = lateAddressUpdateSourceConfig(t, xNode, peers, f, base)
		xConfig.LocalAddress, xConfig.TickInterval = xNew.Addr().String(), time.Minute
		x := openSnapshotRouteStartupNode(t, xConfig, xNew)
		old := serveLateAddressUpdate(t, xNode.lis, x.transport)
		c := openSnapshotRouteStartupNode(t, lateAddressUpdateSourceConfig(t, cNode, peers, f, base), cNode.lis)
		require.Same(t, c, snapshotRouteTestLeader(t, []*Engine{x, c}))
		require.NoError(t, c.TransferLeadershipToServer(ctx, x.localID, xNode.peer.Address))
		require.Eventually(t, func() bool {
			route, err := y.transport.peerFor(x.nodeID)
			return err == nil && route.Address == xConfig.LocalAddress
		}, mvccLearnerTestWait, 10*time.Millisecond)
		old.Stop()
		require.NoError(t, x.TransferLeadershipToServer(ctx, y.localID, y.localAddress))
		require.Eventually(t, func() bool {
			status := y.Status()
			term, err := y.storage.Term(status.AppliedIndex)
			return status.State == raftengine.StateLeader && err == nil && term == status.Term
		}, mvccLearnerTestWait, 10*time.Millisecond)
		index = addVoterAfterStorageSettles(t, ctx, y, x.localID, "")
		if boundary == "wal-tail" {
			entries, err := y.storage.Entries(index, index+1, 1)
			require.NoError(t, err)
			change, err := baselineConfChange(entries[0])
			require.NoError(t, err)
			require.Equal(t, raftpb.ConfChangeAddNode, change.GetChanges()[0].GetType())
		}
		require.NoError(t, y.Close())
	}))

	var durable mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(yNode.dir, mvccWALCommitFile, &durable))
	require.GreaterOrEqual(t, durable.Boundary.Commit, index)
	if boundary == "checkpoint" {
		require.GreaterOrEqual(t, durable.Boundary.SnapshotIndex, index)
	} else {
		require.Less(t, durable.Boundary.SnapshotIndex, index)
	}
	y := openLateAddressNode(t, yNode.dir, yNode.peer.Address, f.auth[1],
		mvccSnapshotCrashJournal(yNode.dir, receipt), async, 20*time.Millisecond, listenLateAddressUpdate(t, yNode.peer.Address))
	configuration, err := y.Configuration(t.Context())
	require.NoError(t, err)
	require.Contains(t, configuration.Servers, raftengine.Server{ID: xNode.peer.ID, Address: xNode.peer.Address, Suffrage: string(SuffrageVoter)})
	route, err := y.transport.peerFor(xNode.peer.NodeID)
	require.NoError(t, err)
	require.Equal(t, xConfig.LocalAddress, route.Address)

	recoveredApplied := y.AppliedIndex()
	xConfig.StateMachine = &mvccSnapshotRouteTestFSM{testStateMachine: &testStateMachine{}}
	x := openSnapshotRouteStartupNode(t, xConfig, listenLateAddressUpdate(t, xConfig.LocalAddress))
	require.Same(t, y, snapshotRouteTestLeader(t, []*Engine{x, y}))
	require.Eventually(t, func() bool { return y.AppliedIndex() > recoveredApplied }, mvccLearnerTestWait, 10*time.Millisecond)
	checkLateAddressQuorum(t, y, x)
}

func TestMVCCAddresslessVoterRetryKeepsConcurrentAddress(t *testing.T) {
	t.Run("sync WAL tail", func(t *testing.T) { checkMVCCAddresslessVoterRetry(t, false, "wal-tail") })
	t.Run("async checkpoint", func(t *testing.T) { checkMVCCAddresslessVoterRetry(t, true, "checkpoint") })
}

func checkMVCCAddresslessVoterRetry(t *testing.T, async bool, boundary string) {
	t.Helper()
	nodes, peers := newTransportTestNodes(t, 3)
	for i, node := range nodes {
		peers[i].Suffrage = SuffrageVoter
		t.Cleanup(func() { _ = node.lis.Close() })
	}
	f := newMVCCPromotionTestFixture(t)
	yNode, xNode, cNode := nodes[0], nodes[1], nodes[2]
	moved := listenLateAddressUpdate(t, "127.0.0.1:0")
	address := moved.Addr().String()
	var receipt mvccWALRecoveryReceipt
	var index uint64
	require.True(t, t.Run("pause and update", func(sub *testing.T) {
		ctx, cancel := context.WithTimeout(sub.Context(), 4*mvccLearnerTestWait)
		defer cancel()
		y, base, initial := openLateAddressUpdateFollower(sub, yNode, peers, f, async, boundary, 100*time.Millisecond)
		receipt = initial
		xConfig := lateAddressUpdateSourceConfig(sub, xNode, peers, f, base)
		xConfig.TickInterval = time.Minute
		x := openSnapshotRouteStartupNode(sub, xConfig, moved)
		old := serveLateAddressUpdate(sub, xNode.lis, x.transport)
		c := openSnapshotRouteStartupNode(sub, lateAddressUpdateSourceConfig(sub, cNode, peers, f, base), cNode.lis)
		transferLearnerAddressLeadership(sub, ctx, y, x, c, xNode.peer.Address, false)
		checkVoterAddress(sub, y, xNode.peer, xNode.peer.Address)
		index = retryVoterAfterAddressUpdate(sub, ctx, y, xNode.peer, address, old.Stop)
		checkVoterAddress(sub, y, xNode.peer, address)
		checkLateAddressQuorum(sub, y, x)
		require.NoError(sub, y.Close())
	}))

	var durable mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(yNode.dir, mvccWALCommitFile, &durable))
	require.GreaterOrEqual(t, durable.Boundary.Commit, index)
	require.Equal(t, boundary == "checkpoint", durable.Boundary.SnapshotIndex >= index)
	y := openLateAddressNode(t, yNode.dir, yNode.peer.Address, f.auth[1],
		mvccSnapshotCrashJournal(yNode.dir, receipt), async, 20*time.Millisecond, listenLateAddressUpdate(t, yNode.peer.Address))
	checkVoterAddress(t, y, xNode.peer, address)
}

func retryVoterAfterAddressUpdate(t *testing.T, ctx context.Context, leader *Engine, peer Peer, address string, retireOld func()) uint64 {
	t.Helper()
	retry := &pausedMembershipRetryContext{Context: ctx, resolved: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan adminResult, 1)
	go func() {
		index, err := leader.AddVoter(retry, peer.ID, "", 0)
		done <- adminResult{index: index, err: err}
	}()
	// Submission checks the context after AddVoter has resolved the old address.
	select {
	case <-retry.resolved:
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	committed := addVoterAfterStorageSettles(t, ctx, leader, peer.ID, address)
	checkVoterAddress(t, leader, peer, address)
	term := leader.Status().Term
	require.Equal(t, committed, leader.Status().ConfigurationIndex)
	retireOld()
	close(retry.resume)
	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.Greater(t, result.index, committed)
		require.Equal(t, term, leader.Status().Term)
		return result.index
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
		return 0
	}
}

func checkVoterAddress(t *testing.T, engine *Engine, peer Peer, address string) {
	t.Helper()
	configuration, err := engine.Configuration(t.Context())
	require.NoError(t, err)
	require.Contains(t, configuration.Servers, raftengine.Server{ID: peer.ID, Address: address, Suffrage: string(SuffrageVoter)})
	route, err := engine.transport.peerFor(peer.NodeID)
	require.NoError(t, err)
	require.Equal(t, address, route.Address)
}

func addVoterAfterStorageSettles(t *testing.T, ctx context.Context, engine *Engine, id, address string) uint64 {
	t.Helper()
	var index uint64
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var err error
		index, err = engine.AddVoter(ctx, id, address, 0)
		if errors.Is(err, errTTLInlineAdmissionStoragePending) || errors.Is(err, errTTLInlineAdmissionSnapshotPending) {
			collect.Errorf("waiting for leader storage work: %v", err)
			return
		}
		assert.NoError(collect, err)
	}, mvccLearnerTestWait, 10*time.Millisecond)
	return index
}
