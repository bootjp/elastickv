package kv

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type decisionGCTransaction struct {
	primary, secondary []byte
	start, finish      uint64
	phase              pb.Phase
}

func TestTxnDecisionGCImportRetainsHistoricalIntentsWithoutReopeningThem(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 25*time.Second)
	defer stop()
	nodes := newRedisFenceGCTestClusterForGroup(t, 1)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	seedDecisionGCRetention(t, ctx, leader, nodes, 600)
	w := txnDecisionGCWorker{ids: []uint64{1}, groups: map[uint64]*ShardGroup{1: leader.group}, cursors: make(map[uint64][]byte)}
	require.NoError(t, w.step(ctx, 1))
	require.Greater(t, requireDecisionGCState(t, ctx, leader).Floor, uint64(100))

	const jobID = 17
	current := func(key string) *pb.MVCCVersion {
		return &pb.MVCCVersion{Key: txnIntentKey([]byte(key)), CommitTs: 150,
			Value: encodeTxnIntent(txnIntent{StartTS: 100})}
	}
	resolved := func(row *pb.MVCCVersion, ts uint64) *pb.MVCCVersion {
		return &pb.MVCCVersion{Key: row.GetKey(), CommitTs: ts, Tombstone: true}
	}
	apply := func(seq uint64, rows ...*pb.MVCCVersion) any {
		raw, err := MarshalMigrationImportCommand(&pb.ImportRangeVersionsRequest{
			JobId: jobID, BracketId: 1, BatchSeq: seq, Versions: rows,
		})
		require.NoError(t, err)
		result, err := leader.group.Engine.Propose(ctx, raw)
		require.NoError(t, err)
		require.NotNil(t, result)
		return result.Response
	}
	same, prior, live := current("same-batch"), current("prior-batch"), current("live")
	require.IsType(t, store.ImportVersionsResult{}, apply(1, same, resolved(same, 220), resolved(prior, 220)))
	require.IsType(t, store.ImportVersionsResult{}, apply(2, prior))
	for _, tombstoneTS := range []uint64{149, 150} {
		verdict, ok := apply(3, resolved(live, tombstoneTS), live).(error)
		require.True(t, ok)
		require.ErrorIs(t, verdict, store.ErrTxnDecisionRetired)
	}
	for _, node := range nodes {
		for _, row := range []*pb.MVCCVersion{same, prior} {
			key := distribution.MigrationStagedDataKey(jobID, row.GetKey())
			require.Eventually(t, func() bool {
				present, err := node.group.Store.CommittedVersionAt(ctx, key, row.GetCommitTs())
				return err == nil && present
			}, 5*time.Second, 10*time.Millisecond)
			_, err := node.group.Store.GetAt(ctx, key, math.MaxUint64)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		}
	}
}

func TestTxnDecisionGCWaitsForAllRaftGroupsAndResumes(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SEND_STREAM", "false")
	ctx, stop := context.WithTimeout(t.Context(), 35*time.Second)
	defer stop()
	primaryNodes := newRedisFenceGCTestClusterForGroup(t, 1)
	secondaryNodes := newRedisFenceGCTestClusterForGroup(t, 2)
	primary := waitRedisFenceGCLeader(t, primaryNodes, "")
	secondary := waitRedisFenceGCLeader(t, secondaryNodes, "")
	const floor = 600
	txns := []decisionGCTransaction{
		{[]byte("a-commit"), []byte("z-commit"), 100, 200, pb.Phase_COMMIT},
		{[]byte("a-rollback"), []byte("z-rollback"), 110, 220, pb.Phase_ABORT},
	}
	for _, txn := range txns {
		require.NoError(t, redisFenceGCTestPropose(t, ctx, secondary, txn.request(pb.Phase_PREPARE, txn.secondary)))
		require.NoError(t, redisFenceGCTestPropose(t, ctx, primary, txn.request(pb.Phase_PREPARE, txn.primary)))
		require.NoError(t, redisFenceGCTestPropose(t, ctx, primary, txn.request(txn.phase, txn.primary)))
		assertDecisionGCLockIntent(t, ctx, secondary.group.Store, txn.secondary, true)
	}

	seedDecisionGCRetention(t, ctx, primary, primaryNodes, floor+201)
	groups := map[uint64]*ShardGroup{1: primary.group, 2: secondary.group}
	w := txnDecisionGCWorker{ids: []uint64{1, 2}, groups: groups, cursors: make(map[uint64][]byte)}
	require.NoError(t, w.step(ctx, 1))
	require.Zero(t, requireDecisionGCState(t, ctx, primary).Floor, "a group with no retained boundary must stop automatic GC")
	seedDecisionGCRetention(t, ctx, secondary, secondaryNodes, floor+1)

	assertDecisionGCWaitsForReplicaAndLocks(t, ctx, &w, primary, secondary, secondaryNodes, txns)
	assertDecisionGCRosterChangesKeepRecords(t, ctx, primary, secondary, txns)
	secondary = transferDecisionGCLeadership(t, ctx, secondary, secondaryNodes)
	groups[2] = secondary.group

	resolveDecisionGCSecondaries(t, ctx, groups, secondary, txns)
	assertDecisionGCWaitsForBackupPin(t, ctx, &w, primary, secondary)
	assertDecisionGCWaitsForMigrationGuard(t, ctx, &w, primary, secondary, txns)
	checkpoint := advanceDecisionGCToFirstSweep(t, ctx, &w, primary, txns[0].decisionKey())
	require.EqualValues(t, floor, checkpoint.Floor, "automatic GC must use the lowest group retention boundary")
	assertDecisionGCPausesDuringRemoteChanges(t, ctx, &w, primary, secondary, secondaryNodes, txns[0])

	primary = transferDecisionGCLeadership(t, ctx, primary, primaryNodes)
	require.Equal(t, checkpoint, requireDecisionGCState(t, ctx, primary))
	groups[1] = primary.group
	require.Eventually(t, func() bool {
		if w.step(ctx, 1) != nil {
			return false
		}
		state, err := readTxnDecisionGC(ctx, primary.group.Store)
		return err == nil && state.Done
	}, 5*time.Second, 10*time.Millisecond)
	for _, txn := range txns {
		assertRetiredDecisionTxn(t, ctx, primary, secondary, txn)
	}
	require.Eventually(t, func() bool {
		if w.reclaim(ctx, 1, primary.group, floor) != nil {
			return false
		}
		for _, txn := range txns {
			present, err := primary.group.Store.CommittedVersionAt(ctx, txn.decisionKey(), txn.finish)
			if err != nil || present {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, redisFenceGCTestWrite(t, ctx, primary, 1001, 1002, nil,
		[]*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("fresh"), Value: []byte("ok")}}))
	assertDecisionGCAutomaticallyAdvances(t, ctx, &w, primary, secondary, floor+100)
}

func assertDecisionGCRosterChangesKeepRecords(t *testing.T, ctx context.Context, primary, secondary *redisFenceGCTestNode, txns []decisionGCTransaction) {
	t.Helper()
	joiningNodes := newRedisFenceGCTestClusterForGroup(t, 3)
	joining := waitRedisFenceGCLeader(t, joiningNodes, "")
	groups := map[uint64]*ShardGroup{1: primary.group, 2: secondary.group, 3: joining.group}
	for _, ids := range [][]uint64{{1}, {2}, {1, 2, 3}, {1, 3}} {
		require.ErrorContains(t, ValidateTxnDecisionGCRoster(ctx, ids, groups), "differ from the persisted",
			"changed startup roster %v while the secondary has live recovery state", ids)
	}
	for _, txn := range txns {
		_, err := primary.group.Store.GetAt(ctx, txn.decisionKey(), math.MaxUint64)
		require.NoError(t, err)
		assertDecisionGCLockIntent(t, ctx, secondary.group.Store, txn.secondary, true)
	}
}

func assertDecisionGCAutomaticallyAdvances(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary, secondary *redisFenceGCTestNode, want uint64) {
	t.Helper()
	retention, ok := secondary.group.Store.(store.RetentionController)
	require.True(t, ok)
	retention.SetMinRetainedTS(want + 1)
	require.Eventually(t, func() bool {
		if w.step(ctx, 2) != nil || w.step(ctx, 1) != nil {
			return false
		}
		state, err := readTxnDecisionGC(ctx, primary.group.Store)
		return err == nil && state.Floor == want
	}, 5*time.Second, 10*time.Millisecond)
}

func assertDecisionGCWaitsForReplicaAndLocks(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary, secondary *redisFenceGCTestNode, secondaryNodes []*redisFenceGCTestNode, txns []decisionGCTransaction) {
	t.Helper()
	floor := w.retainedFloor() - 1
	oldReplica := secondaryNodes[0]
	if oldReplica == secondary {
		oldReplica = secondaryNodes[1]
	}
	oldReplica.legacyProbe.Store(true)
	require.Error(t, w.step(ctx, 1))
	require.Zero(t, requireDecisionGCState(t, ctx, primary).Floor)
	oldReplica.legacyProbe.Store(false)
	require.NoError(t, w.step(ctx, 1))
	require.NoError(t, w.step(ctx, 2))
	require.EqualValues(t, floor, requireDecisionGCState(t, ctx, secondary).Floor)
	for range 8 {
		require.NoError(t, w.step(ctx, 1))
		require.NoError(t, w.step(ctx, 2))
	}
	require.NotZero(t, requireDecisionGCState(t, ctx, primary).DrainedIndex)
	require.Zero(t, requireDecisionGCState(t, ctx, secondary).DrainedIndex)
	require.Zero(t, requireDecisionGCState(t, ctx, primary).RetiredThrough())
	for _, txn := range txns {
		_, err := primary.group.Store.GetAt(ctx, txn.decisionKey(), math.MaxUint64)
		require.NoError(t, err, "an unresolved secondary still needs the primary decision")
		require.ErrorIs(t, redisFenceGCTestPropose(t, ctx, secondary, txn.request(pb.Phase_PREPARE, []byte("new-old-lock"))), store.ErrTxnDecisionRetired)
	}

}

func assertDecisionGCWaitsForBackupPin(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary, secondary *redisFenceGCTestNode) {
	t.Helper()
	w.tracker = primary.backupTracker
	pin := BackupPinEntry{PinID: BackupPinID{7}, ReadTS: primary.group.Store.LastCommitTS(), Deadline: time.Now().Add(time.Minute)}
	result, err := primary.group.Engine.Propose(ctx, EncodeBackupPinEntry(pin))
	require.NoError(t, err)
	require.Nil(t, result.Response)
	for range 8 {
		require.NoError(t, w.step(ctx, 1))
		require.NoError(t, w.step(ctx, 2))
	}
	require.NotZero(t, requireDecisionGCState(t, ctx, secondary).DrainedIndex)
	require.Zero(t, requireDecisionGCState(t, ctx, primary).RetiredThrough())
	result, err = primary.group.Engine.Propose(ctx, EncodeBackupReleaseEntry(BackupReleaseEntry{PinID: pin.PinID}))
	require.NoError(t, err)
	require.Nil(t, result.Response)
}

func assertDecisionGCWaitsForMigrationGuard(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary, secondary *redisFenceGCTestNode, txns []decisionGCTransaction) {
	t.Helper()
	guard := &pb.TargetStagedReadinessRequest{
		JobId: 7, MigrationJobId: 7, RouteStart: []byte("z"), Armed: true,
		ExpectedCutoverVersion: 2, MinWriteTsExclusive: secondary.group.Store.LastCommitTS(),
	}
	for _, armed := range []bool{true, false} {
		guard.Armed = armed
		raw, err := MarshalTargetStagedReadinessCommand(guard)
		require.NoError(t, err)
		result, err := secondary.group.Engine.Propose(ctx, raw)
		require.NoError(t, err)
		require.Nil(t, result.Response)
		if armed {
			require.ErrorIs(t, w.stepLeader(ctx, 1, primary.group, requireDecisionGCState(t, ctx, primary)), ErrRedisFenceGCUnsafe)
			for _, txn := range txns {
				_, err := primary.group.Store.GetAt(ctx, txn.decisionKey(), math.MaxUint64)
				require.NoError(t, err)
			}
		}
	}
}

func advanceDecisionGCToFirstSweep(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary *redisFenceGCTestNode, commitKey []byte) store.TxnDecisionGCState {
	t.Helper()
	floor := w.retainedFloor() - 1
	for range 16 {
		require.NoError(t, w.step(ctx, 2))
		state := requireDecisionGCState(t, ctx, primary)
		err := w.stepLeader(ctx, 1, primary.group, state)
		require.True(t, err == nil || errors.Is(err, errTxnDecisionGCPending), "%v", err)
		state = requireDecisionGCState(t, ctx, primary)
		if len(state.Cursor) != 0 {
			break
		}
	}
	checkpoint := requireDecisionGCState(t, ctx, primary)
	require.EqualValues(t, floor, checkpoint.RetiredThrough())
	require.Equal(t, append([]byte{0xff}, txnRollbackPrefixBytes...), checkpoint.Cursor)
	require.False(t, checkpoint.Done)
	_, err := primary.group.Store.GetAt(ctx, commitKey, math.MaxUint64)
	require.ErrorIs(t, err, store.ErrTxnDecisionRetired)
	st, ok := primary.group.Store.(txnDecisionGCWorkerStore)
	require.True(t, ok)
	rollbackPage, err := st.PlanTxnDecisionGC(ctx, checkpoint.Cursor, floor, false)
	require.NoError(t, err)
	require.Len(t, rollbackPage.Candidates, 1, "the second prefix is still pending")

	return checkpoint
}

func assertDecisionGCPausesDuringRemoteChanges(t *testing.T, ctx context.Context, w *txnDecisionGCWorker, primary, secondary *redisFenceGCTestNode, nodes []*redisFenceGCTestNode, txn decisionGCTransaction) {
	t.Helper()
	follower := nodes[0]
	if follower == secondary {
		follower = nodes[1]
	}
	checkpoint := requireDecisionGCState(t, ctx, primary)
	assertPaused := func() {
		t.Helper()
		require.Error(t, w.step(ctx, 1))
		require.Error(t, w.reclaim(ctx, 1, primary.group, checkpoint.Floor))
		require.Equal(t, checkpoint, requireDecisionGCState(t, ctx, primary))
		present, err := primary.group.Store.CommittedVersionAt(ctx, txn.decisionKey(), txn.finish)
		require.NoError(t, err)
		require.True(t, present, "replica-local physical removal must also pause")
	}

	follower.olderProtocol.Store(true)
	assertPaused()
	follower.olderProtocol.Store(false)
	for _, node := range nodes {
		node.holdConf.Store(true)
		defer node.holdConf.Store(false)
	}
	remover, ok := secondary.group.Engine.(interface {
		RemoveServer(context.Context, string, uint64) (uint64, error)
	})
	require.True(t, ok)
	before := secondary.group.Engine.Status()
	done := make(chan error, 1)
	go func() {
		_, err := remover.RemoveServer(ctx, follower.peer.ID, before.ConfigurationIndex)
		done <- err
	}()
	require.Eventually(t, func() bool { return secondary.group.Engine.Status().PendingConfChange }, 5*time.Second, 10*time.Millisecond)
	assertPaused()

	proposer, ok := secondary.group.Engine.(raftengine.TermFencedProposer)
	require.True(t, ok)
	fenced := raftengine.WithProposalConfigurationFence(ctx, before.ConfigurationIndex)
	_, err := proposer.ProposeIfTerm(fenced, before.Term, []byte("must not be appended during a ConfChange"))
	require.ErrorIs(t, err, raftengine.ErrProposalConfigurationChanged)
	for _, node := range nodes {
		node.holdConf.Store(false)
	}
	require.NoError(t, <-done)
	require.Eventually(t, func() bool {
		view := secondary.group.Engine.Status()
		_, err := w.confirmReplicas(ctx, 1)
		return view.ConfigurationIndex > before.ConfigurationIndex && !view.PendingConfChange && err == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func (txn decisionGCTransaction) request(phase pb.Phase, key []byte) *pb.Request {
	return &pb.Request{IsTxn: true, Phase: phase, Ts: txn.start, Mutations: []*pb.Mutation{
		txnMetaMutation(txn.primary, txn.finish),
		{Op: pb.Op_PUT, Key: key, Value: []byte("value")},
	}}
}

func (txn decisionGCTransaction) decisionKey() []byte {
	if txn.phase == pb.Phase_COMMIT {
		return txnCommitKey(txn.primary, txn.start)
	}
	return txnRollbackKey(txn.primary, txn.start)
}

func seedDecisionGCRetention(t *testing.T, ctx context.Context, leader *redisFenceGCTestNode, nodes []*redisFenceGCTestNode, floor uint64) {
	t.Helper()
	require.NoError(t, redisFenceGCTestWrite(t, ctx, leader, 900, 1000, nil,
		[]*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("watermark"), Value: []byte("ok")}}))
	for _, node := range nodes {
		require.Eventually(t, func() bool { return node.group.Store.LastCommitTS() >= 1000 }, 5*time.Second, 10*time.Millisecond)
		retention, ok := node.group.Store.(store.RetentionController)
		require.True(t, ok)
		retention.SetMinRetainedTS(floor)
	}
}

func requireDecisionGCState(t *testing.T, ctx context.Context, node *redisFenceGCTestNode) store.TxnDecisionGCState {
	t.Helper()
	state, err := readTxnDecisionGC(ctx, node.group.Store)
	require.NoError(t, err)
	return state
}

func assertDecisionGCLockIntent(t *testing.T, ctx context.Context, st store.MVCCStore, key []byte, want bool) {
	t.Helper()
	for _, internal := range [][]byte{txnLockKey(key), txnIntentKey(key)} {
		exists, err := st.ExistsAt(ctx, internal, math.MaxUint64)
		require.NoError(t, err)
		require.Equal(t, want, exists, "%s", internal)
	}
}

func resolveDecisionGCSecondaries(t *testing.T, ctx context.Context, groups map[uint64]*ShardGroup, secondary *redisFenceGCTestNode, txns []decisionGCTransaction) {
	t.Helper()
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, []byte("m"), 1)
	routes.UpdateRoute([]byte("m"), nil, 2)
	shards := NewShardStore(routes, groups)
	t.Cleanup(func() { require.NoError(t, shards.Close()) })
	txnManager := NewTransactionWithProposer(secondary.group.Engine)
	defer txnManager.Close()
	secondary.group.Txn = txnManager
	defer func() { secondary.group.Txn = nil }()
	resolver := &LockResolver{store: shards}
	for _, txn := range txns {
		raw, err := secondary.group.Store.GetAt(ctx, txnLockKey(txn.secondary), math.MaxUint64)
		require.NoError(t, err)
		lock, err := decodeTxnLock(raw)
		require.NoError(t, err)
		require.NoError(t, resolver.resolveExpiredLock(ctx, secondary.group, txn.secondary, lock))
		assertDecisionGCLockIntent(t, ctx, secondary.group.Store, txn.secondary, false)
		value, err := secondary.group.Store.GetAt(ctx, txn.secondary, math.MaxUint64)
		if txn.phase == pb.Phase_COMMIT {
			require.NoError(t, err)
			require.Equal(t, []byte("value"), value)
		} else {
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		}
	}
}

func transferDecisionGCLeadership(t *testing.T, ctx context.Context, previous *redisFenceGCTestNode, nodes []*redisFenceGCTestNode) *redisFenceGCTestNode {
	t.Helper()
	next := nodes[0]
	if next == previous {
		next = nodes[1]
	}
	leader, ok := previous.group.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, ok)
	require.NoError(t, leader.TransferLeadershipToServer(ctx, next.peer.ID, next.peer.Address))
	return waitRedisFenceGCLeader(t, nodes, next.peer.ID)
}

func assertRetiredDecisionTxn(t *testing.T, ctx context.Context, primary, secondary *redisFenceGCTestNode, txn decisionGCTransaction) {
	t.Helper()
	for _, phase := range []pb.Phase{pb.Phase_PREPARE, pb.Phase_COMMIT, pb.Phase_ABORT, pb.Phase_NONE} {
		require.ErrorIs(t, redisFenceGCTestPropose(t, ctx, primary, txn.request(phase, txn.primary)), store.ErrTxnDecisionRetired)
		require.ErrorIs(t, redisFenceGCTestPropose(t, ctx, secondary, txn.request(phase, txn.secondary)), store.ErrTxnDecisionRetired)
	}
	assertDecisionGCLockIntent(t, ctx, primary.group.Store, txn.primary, false)
	assertDecisionGCLockIntent(t, ctx, secondary.group.Store, txn.secondary, false)
	_, err := primary.group.Store.GetAt(ctx, txn.decisionKey(), math.MaxUint64)
	require.ErrorIs(t, err, store.ErrTxnDecisionRetired)
}

func TestTxnDecisionGCDrainChecksOrphanAndStagedIntent(t *testing.T) {
	t.Parallel()
	floor := uint64(50)
	intent := txnIntentKey([]byte("orphan"))
	staged := distribution.MigrationStagedDataKey(17, intent)
	old := encodeTxnIntent(txnIntent{StartTS: floor, Op: txnIntentOpPut, Value: []byte("pending")})
	fresh := encodeTxnIntent(txnIntent{StartTS: floor + 1, Op: txnIntentOpPut, Value: []byte("new")})
	for _, check := range []struct {
		stage uint8
		key   []byte
	}{
		{txnDecisionGCDrainStaging, staged},
		{txnDecisionGCDrainIntents, intent},
	} {
		state := store.TxnDecisionGCState{Floor: floor, DrainStage: check.stage}
		require.ErrorIs(t, checkTxnDecisionGCDrainRows([]*store.KVPair{{Key: check.key, Value: old}}, state), errTxnDecisionGCPending)
		require.ErrorIs(t, checkTxnDecisionGCDrainRows([]*store.KVPair{{Key: check.key, Value: []byte("malformed")}}, state), errTxnDecisionGCPending)
		require.NoError(t, checkTxnDecisionGCDrainRows([]*store.KVPair{{Key: check.key, Value: fresh}}, state))
	}
}
