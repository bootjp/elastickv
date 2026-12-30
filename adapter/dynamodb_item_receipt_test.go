package adapter

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The original append commits, then a successful reuse writes no second
// receipt. The client sees a conflict for both replies. Even after an
// activation cut the first receipt must remain sufficient evidence.
func TestItemWriteDedupLostNoOpReply(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	coord := &lostItemNoOpCoordinator{dedupTestCoordinator: newDedupTestCoordinator(st, 1, true)}
	schema, server := newDedupItemWriteServer(st, coord, true)
	seedDedupItem(t, st, schema, "1", "2")

	plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.Equal(t, []string{"1", "2", "3"}, readListValues(t, server, schema))
	require.Equal(t, 2, coord.dispatches)
	require.Equal(t, 1, coord.probeNoOps)
	require.Equal(t, coord.attemptIDs[0], coord.attemptIDs[1])
}

type lostItemNoOpCoordinator struct {
	*dedupTestCoordinator
}

func (c *lostItemNoOpCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	resp, err := c.dedupTestCoordinator.Dispatch(ctx, req)
	if err == nil && req.PrevCommitTS != 0 && c.dispatches == 2 && c.probeNoOps == 1 {
		return nil, store.ErrWriteConflict
	}
	return resp, err
}

type itemFormatStore struct {
	forwardRecovered bool
	forwardTable     bool
	store.MVCCStore
	store.ExactValueReader
	active          bool
	route           uint64
	probes          int
	receiptProbeKey []byte
}

func (s *itemFormatStore) DynamoItemReceiptsActive(_ context.Context, key []byte) (bool, error) {
	s.probes++
	s.receiptProbeKey = bytes.Clone(key)
	return s.active, nil
}
func (s *itemFormatStore) ReadFenceRouteVersion() uint64 { return s.route }

type itemFormatCoordinator struct {
	*dedupTestCoordinator
	writes            []kv.OperationGroup[kv.OP]
	after             func()
	err               error
	remote            bool
	otherDefault      bool
	rejectBeforeApply bool
	allowFollowup     bool
	beforeConflict    func(uint64)
	firstLock         func(*kv.OperationGroup[kv.OP]) error
}

func (c *itemFormatCoordinator) IsLeader() bool             { return !c.otherDefault }
func (c *itemFormatCoordinator) IsLeaderForKey([]byte) bool { return !c.remote }
func (c *itemFormatCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	if isDynamoSnapshotSealRequest(req) {
		return c.dedupTestCoordinator.Dispatch(ctx, req)
	}
	record := *req
	record.ReadKeys = make([][]byte, len(req.ReadKeys))
	for i, key := range req.ReadKeys {
		record.ReadKeys[i] = bytes.Clone(key)
	}
	c.writes = append(c.writes, record)
	if c.allowFollowup && len(c.writes) > 1 {
		return c.occAdapterCoordinator.Dispatch(ctx, req)
	}
	if c.firstLock != nil {
		if len(c.writes) == 1 {
			return nil, c.firstLock(req)
		}
		return c.occAdapterCoordinator.Dispatch(ctx, req)
	}
	if c.rejectBeforeApply {
		return nil, c.err
	}
	if len(c.writes) > 1 {
		if c.beforeConflict != nil {
			c.beforeConflict(req.CommitTS)
		}
		return nil, store.ErrWriteConflict
	}
	return c.applyFirstWrite(ctx, req)
}

func (c *itemFormatCoordinator) applyFirstWrite(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	resp, err := c.occAdapterCoordinator.Dispatch(ctx, req)
	if err != nil {
		return nil, err
	}
	if c.after != nil {
		c.after()
	}
	if c.err != nil {
		return nil, c.err
	}
	return resp, nil
}

func newItemFormatServer(t *testing.T, active bool) (*DynamoDBServer, *itemFormatStore, *itemFormatCoordinator) {
	t.Helper()
	local := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	reader, ok := local.(store.ExactValueReader)
	require.True(t, ok)
	st := &itemFormatStore{MVCCStore: local, ExactValueReader: reader, active: active}
	coord := &itemFormatCoordinator{dedupTestCoordinator: newDedupTestCoordinator(local, 0, false)}
	schema, server := newDedupItemWriteServer(st, coord, true)
	seedDedupItem(t, local, schema, "1", "2")
	return server, st, coord
}

func TestItemWriteDedupPreservesFormatAcrossCut(t *testing.T) {
	t.Parallel()
	for _, active := range []bool{false, true} {
		server, st, coord := newItemFormatServer(t, active)
		coord.after = func() { st.active = !active }
		coord.err = store.ErrWriteConflict
		plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
		require.NoError(t, err)
		require.NotNil(t, plan)
		require.Len(t, coord.writes, 2)
		first, second := coord.writes[0], coord.writes[1]
		require.Equal(t, active, first.DynamoItemReceipt)
		require.Equal(t, first.DynamoItemReceipt, second.DynamoItemReceipt)
		require.Equal(t, first.CommitTS, second.PrevCommitTS)
		require.Equal(t, first.TxnAttemptID, second.TxnAttemptID)
		require.Equal(t, first.PrimaryKey, second.PrimaryKey)
		require.Equal(t, kv.ObservedRouteVersionZero, second.ObservedRouteVersion)
		key, err := dedupItemTable().itemKeyFromAttributes(appendListInput().Key)
		require.NoError(t, err)
		require.Contains(t, first.ReadKeys, dynamoItemSnapshotSealKey("jepsen_append", 1, key))
		require.Equal(t, first.ReadKeys, second.ReadKeys)
		require.Equal(t, 1, st.probes, "a reuse must not renegotiate")
		require.Equal(t, []string{"1", "2", "3"}, readListValues(t, server, dedupItemTable()))
	}
}

func TestItemWriteDedupDeleteSelectsItemReceipt(t *testing.T) {
	server, st, coord := newItemFormatServer(t, true)
	in := deleteItemInput{TableName: "jepsen_append", Key: appendListInput().Key}
	_, err := server.deleteItemWithRetry(t.Context(), in)
	require.NoError(t, err)
	require.Len(t, coord.writes, 1)
	write := coord.writes[0]
	key, err := dedupItemTable().itemKeyFromAttributes(in.Key)
	require.NoError(t, err)
	require.Equal(t, key, write.PrimaryKey)
	require.True(t, write.DynamoItemReceipt)
	require.Equal(t, kv.Del, write.Elems[0].Op)
	_, err = st.GetAt(t.Context(), key, write.CommitTS)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestItemWriteDedupPrimaryBeforeGSI(t *testing.T) {
	t.Parallel()
	server, st, coord := newItemFormatServer(t, true)
	item := dynamoItemKey("table", 1, []byte("a\x00\x01"), nil)
	gsi := legacyDynamoGSIKey("table", 1, "index", "a", "", "a", "")
	elems := []*kv.Elem[kv.OP]{{Op: kv.Put, Key: item, Value: []byte("value")}, {Op: kv.Put, Key: gsi, Value: item}}
	require.Equal(t, gsi, kv.PrimaryKeyForElems(elems))
	_, _, err := server.itemWriteFirstAttempt(t.Context(), "jepsen_append", appendListInput().Key, func(uint64) (*itemWritePlan, error) {
		return &itemWritePlan{generation: 1, req: &kv.OperationGroup[kv.OP]{IsTxn: true, Elems: elems}}, nil
	})
	require.NoError(t, err)
	require.Len(t, coord.writes, 1)
	require.Equal(t, item, coord.writes[0].PrimaryKey)
	require.Equal(t, item, st.receiptProbeKey)
	require.True(t, coord.writes[0].DynamoItemReceipt)
}

func TestItemWriteDedupRouteChangedOrOwnerLost(t *testing.T) {
	t.Parallel()
	for _, changeRoute := range []bool{false, true} {
		server, st, coord := newItemFormatServer(t, true)
		coord.after = func() {
			if changeRoute {
				st.route++
			} else {
				coord.remote = true
			}
		}
		coord.err = store.ErrWriteConflict
		plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
		if changeRoute {
			require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		} else {
			require.NoError(t, err)
			require.NotNil(t, plan)
		}
		require.Len(t, coord.writes, 1)
		require.Equal(t, []string{"1", "2", "3"}, readListValues(t, server, dedupItemTable()))
	}
}

func TestItemWriteDedupSplitLeadershipAndForwardedReceipt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                         string
		active, remote, otherDefault bool
	}{
		{"split V5", true, false, true},
		{"follower V5", true, true, false},
		{"follower V4", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, st, coord := newItemFormatServer(t, tc.active)
			coord.otherDefault, coord.remote = tc.otherDefault, tc.remote
			coord.err = kv.ErrTransactionOutcomeUnknown
			plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
			require.Len(t, coord.writes, 1)
			write := coord.writes[0]
			require.Zero(t, write.CommitTS, "the ingress must leave timestamp allocation to the owner")
			require.Len(t, write.TxnAttemptID, 16)
			require.Equal(t, tc.active, write.DynamoItemReceipt)
			require.Equal(t, 1, st.probes)
			require.NoError(t, err, "a matching receipt proves the lost response")
			require.NotNil(t, plan)
			require.Equal(t, []string{"1", "2", "3"}, readListValues(t, server, dedupItemTable()))
			primary := kv.PrimaryKeyForElems(write.Elems)
			if tc.active {
				primary = write.Elems[0].Key
				require.Equal(t, primary, write.PrimaryKey)
			}
			ts, found, err := st.LatestCommitTS(t.Context(), primary)
			require.NoError(t, err)
			require.True(t, found)
			meta := kv.TxnMeta{PrimaryKey: primary, AttemptID: write.TxnAttemptID, CommitTS: ts, DynamoItemReceipt: tc.active}
			receipt, err := meta.AttemptReceiptMutation()
			require.NoError(t, err)
			value, present, err := st.CommittedValueAt(t.Context(), receipt.Key, ts)
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, receipt.Value, value)
		})
	}
}

func TestItemWriteDedupForwardedMissingReceiptStops(t *testing.T) {
	t.Parallel()
	for _, active := range []bool{true, false} {
		server, _, coord := newItemFormatServer(t, active)
		coord.remote, coord.rejectBeforeApply = true, true
		coord.err = store.ErrWriteConflict
		_, err := server.updateItemWithRetry(t.Context(), appendListInput())
		require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		require.Len(t, coord.writes, 1)
		require.Zero(t, coord.writes[0].CommitTS)
		require.Len(t, coord.writes[0].TxnAttemptID, 16)
		require.Equal(t, []string{"1", "2"}, readListValues(t, server, dedupItemTable()))
	}
}

func TestItemWriteDedupNoDowngradeOnRecertification(t *testing.T) {
	t.Parallel()
	server, _, coord := newItemFormatServer(t, true)
	WithDynamoTxnAttemptCapabilityGate(func(context.Context, []byte) error { return kv.ErrTxnAttemptInactive })(server)
	_, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.ErrorIs(t, err, kv.ErrDynamoReceiptInactive)
	require.Empty(t, coord.writes)
}

type receiptForwardTxn struct {
	forwardObserverTxn
}

func (x *receiptForwardTxn) Commit(_ context.Context, reqs []*pb.Request) (*kv.TransactionResponse, error) {
	x.reqs = reqs
	return &kv.TransactionResponse{CommitIndex: 9, CommitTS: 123}, nil
}

func TestItemWriteDedupRemoteOwnerWireTimestamp(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, 1)
	txn := &receiptForwardTxn{}
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	groups := map[uint64]*kv.ShardGroup{1: {Engine: &casRPCFollower{}, Store: st, Txn: txn}}
	shards := kv.NewShardStore(routes, groups)
	coord := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), shards)
	d := NewDynamoDBServer(nil, shards, coord, WithDynamoOnePhaseTxnDedup(true))
	key := dynamoItemKey("table", 1, []byte("a\x00\x01"), nil)
	req := &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: 10, Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: []byte("value")}}}
	legacy, err := d.prepareItemAttempt(ctx, req, d.itemAttemptRoute())
	require.NoError(t, err)
	require.False(t, legacy)
	require.Len(t, req.TxnAttemptID, 16)
	require.NoError(t, d.commitItemWrite(ctx, kv.ReadTimestamp{}, req))
	require.Len(t, txn.reqs, 1)
	meta, err := kv.DecodeTxnMeta(txn.reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.Zero(t, meta.CommitTS, "the owner must issue the commit timestamp")
	require.Equal(t, req.TxnAttemptID, meta.AttemptID)
	require.False(t, meta.DynamoItemReceipt)
	owner := NewInternalWithEngine(nil, nil, kv.NewHLC(), nil)
	stamped, err := owner.fillForwardedTxnCommitTS(ctx, txn.reqs, req.StartTS)
	require.NoError(t, err)
	require.Greater(t, stamped, req.StartTS)
	after, err := kv.DecodeTxnMeta(txn.reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.Equal(t, meta.AttemptID, after.AttemptID)
	require.Equal(t, stamped, after.CommitTS)
	require.False(t, after.DynamoItemReceipt)
}

func TestItemWriteDedupForwardedV5Stamp(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, 1)
	txn := &receiptForwardTxn{}
	server, st, coord := newItemFormatServer(t, true)
	coord.remote = true
	key := dynamoItemKey("table", 1, []byte("a\x00\x01"), nil)
	seal := dynamoItemSnapshotSealKey("table", 1, key)
	req := &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: 10, ReadKeys: [][]byte{seal}, Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: []byte("body")}}}
	legacy, err := server.prepareItemAttempt(ctx, req, server.itemAttemptRoute())
	require.NoError(t, err)
	require.False(t, legacy)
	require.True(t, req.DynamoItemReceipt)
	require.Len(t, req.TxnAttemptID, 16)
	require.Zero(t, req.CommitTS)

	groups := map[uint64]*kv.ShardGroup{1: {Engine: &casRPCFollower{}, Store: st, Txn: txn}}
	shards := kv.NewShardStore(routes, groups)
	c := kv.NewShardedCoordinator(routes, groups, 1, kv.NewHLC(), shards)
	req.ObservedRouteVersion = kv.EncodeObservedRouteVersion(shards.ReadFenceRouteVersion())
	_, err = c.Dispatch(ctx, req)
	require.ErrorIs(t, err, kv.ErrInvalidRequest, "only a leader-issued dispatch may hand off a pending item")
	require.Empty(t, txn.reqs)
	_, err = kv.DispatchWithLeaderIssuedCommitTS(ctx, c, req)
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)
	wire := txn.reqs[0].Mutations[0].Value
	require.True(t, kv.HasDynamoItemMeta(txn.reqs[0]))
	_, err = kv.DecodeTxnMeta(wire)
	require.Error(t, err, "pending metadata must never be a committed V5 frame")
	owner := NewInternalWithEngine(nil, nil, kv.NewHLC(), nil)
	missing := proto.CloneOf(txn.reqs[0])
	missing.Ts = 0
	_, err = owner.stampTimestamps(ctx, &pb.ForwardRequest{IsTxn: true, Requests: []*pb.Request{missing}})
	require.ErrorIs(t, err, kv.ErrInvalidRequest)
	require.Zero(t, missing.Ts, "the receiver may not invent an OCC read timestamp")
	require.Equal(t, wire, missing.Mutations[0].Value)
	stamped, err := owner.stampTimestamps(ctx, &pb.ForwardRequest{IsTxn: true, Requests: txn.reqs})
	require.NoError(t, err)
	require.Equal(t, req.StartTS, txn.reqs[0].Ts)
	require.Equal(t, [][]byte{seal}, txn.reqs[0].ReadKeys)
	after, err := kv.DecodeTxnMeta(txn.reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.True(t, after.DynamoItemReceipt)
	require.Equal(t, req.TxnAttemptID, after.AttemptID)
	require.Equal(t, key, after.PrimaryKey)
	require.Greater(t, stamped, req.StartTS)
	require.Equal(t, stamped, after.CommitTS)
}

func TestItemWriteDedupForwardedCapability(t *testing.T) {
	t.Parallel()
	for _, active := range []bool{false, true} {
		server, _, coord := newItemFormatServer(t, active)
		coord.remote = true
		WithDynamoTxnAttemptCapabilityGate(func(context.Context, []byte) error { return kv.ErrTxnAttemptInactive })(server)
		_, err := server.updateItemWithRetry(t.Context(), appendListInput())
		if active {
			require.ErrorIs(t, err, kv.ErrDynamoReceiptInactive)
			require.Empty(t, coord.writes)
			continue
		}
		require.NoError(t, err)
		require.Len(t, coord.writes, 1)
		require.Empty(t, coord.writes[0].TxnAttemptID)
		require.Zero(t, coord.writes[0].CommitTS)
	}
}

type itemLockProposer struct{ raftengine.Proposer }

func (*itemLockProposer) Propose(context.Context, []byte) (*raftengine.ProposalResult, error) {
	return &raftengine.ProposalResult{CommitIndex: 12, Response: kv.ErrTxnLocked}, nil
}

func TestItemWriteDedupFirstLockVerdict(t *testing.T) {
	tm := kv.NewTransactionWithProposer(&itemLockProposer{})
	req := &pb.Request{IsTxn: true, Phase: pb.Phase_NONE, Ts: 10, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 12})},
		{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}}}
	_, verdict := tm.Commit(t.Context(), []*pb.Request{req})
	require.ErrorIs(t, verdict, kv.ErrTxnLocked)
	require.True(t, kv.IsCertifiedOnePhaseConflict(verdict))
	require.True(t, reconcileFirstItemFailure(true, 12, verdict))
	require.False(t, reconcileFirstItemFailure(true, 12, kv.ErrTxnLocked))
	checkItemStampedLock(t, verdict)
	for _, item := range []bool{false, true} {
		checkItemForwardLockVerdict(t, req, verdict, item)
	}
	server, _, _ := newItemFormatServer(t, true)
	plan := &itemWritePlan{req: &kv.OperationGroup[kv.OP]{IsTxn: true, TxnAttemptID: []byte("original-attempt"), PrimaryKey: legacyDynamoItemKey("t", 1, "a", ""), DynamoItemReceipt: true}}
	_, reuse, err := server.resolveFirstItemFailure(t.Context(), "t", plan, verdict)
	require.ErrorIs(t, err, kv.ErrTxnLocked)
	require.NotErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
	require.Nil(t, reuse)
	_, _, err = server.resolveFirstItemFailure(t.Context(), "t", plan, kv.ErrTxnLocked)
	require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
}

func checkItemForwardLockVerdict(t *testing.T, req *pb.Request, verdict error, item bool) {
	t.Helper()
	req = proto.CloneOf(req)
	key := legacyDynamoItemKey("t", 1, "a", "")
	gsi := legacyDynamoGSIKey("t", 1, "idx", "a", "", "a", "")
	meta := kv.TxnMeta{PrimaryKey: key, AttemptID: []byte("original-attempt"), DynamoItemReceipt: item, CommitTS: 12}
	if !item {
		meta.PrimaryKey = gsi
	}
	req.Mutations[1].Key = key
	req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: gsi, Value: key})
	for _, prev := range []uint64{0, 11} {
		meta.PrevCommitTS = prev
		req.Mutations[0].Value = kv.EncodeTxnMeta(meta)
		wire := forwardCommitStatus([]*pb.Request{req}, verdict)
		reason, decision, ok := kv.DecodeForwardDecisionStatus(wire, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
		require.True(t, ok)
		if prev == 0 {
			require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
			require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED, decision)
		} else {
			require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
		}
	}
}

func (s *itemFormatStore) CanForwardDynamoItemReceipt(context.Context, []byte) (bool, error) {
	return s.forwardRecovered, nil
}

func TestItemWriteDedupRecoveredFollower(t *testing.T) {
	server, st, coord := newItemFormatServer(t, true)
	coord.remote = true
	st.forwardRecovered = true
	WithDynamoTxnAttemptCapabilityGate(func(context.Context, []byte) error { return kv.ErrTxnAttemptInactive })(server)
	_, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.NoError(t, err)
	require.Len(t, coord.writes, 1)
	require.True(t, coord.writes[0].DynamoItemReceipt)
	require.Zero(t, coord.writes[0].CommitTS)
	require.Len(t, coord.writes[0].TxnAttemptID, 16)
}

func (s *itemFormatStore) CanForwardDynamoTableReceipt(context.Context, []byte) (bool, error) {
	return s.forwardTable, nil
}

func TestItemWriteDedupRecoveredTableReceipt(t *testing.T) {
	server, st, coord := newItemFormatServer(t, false)
	coord.remote = true
	coord.err = raftengine.ErrLeadershipLost
	st.forwardTable = true
	WithDynamoTxnAttemptCapabilityGate(func(context.Context, []byte) error { return kv.ErrTxnAttemptInactive })(server)
	plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.Len(t, coord.writes, 1)
	require.Len(t, coord.writes[0].TxnAttemptID, 16)
	require.False(t, coord.writes[0].DynamoItemReceipt)
	require.Zero(t, coord.writes[0].CommitTS)
}

func TestItemWriteDedupStampedLostReply(t *testing.T) {
	for _, active := range []bool{false, true} {
		for _, absent := range []bool{false, true} {
			server, _, coord := newItemFormatServer(t, active)
			coord.rejectBeforeApply = absent
			coord.err = raftengine.ErrLeadershipLost
			plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
			require.Len(t, coord.writes, 1)
			require.NotZero(t, coord.writes[0].CommitTS)
			if absent {
				require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
				continue
			}
			require.NoError(t, err)
			require.NotNil(t, plan)
		}
	}
}

func checkItemStampedLock(t *testing.T, verdict error) {
	t.Helper()
	server, _, coord := newItemFormatServer(t, true)
	coord.firstLock = func(req *kv.OperationGroup[kv.OP]) error {
		competing := *req
		competing.TxnAttemptID = []byte("different-writer")
		_, err := coord.occAdapterCoordinator.Dispatch(t.Context(), &competing)
		require.NoError(t, err)
		return verdict
	}
	plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.Len(t, coord.writes, 2)
	first, next := coord.writes[0], coord.writes[1]
	require.NotZero(t, first.CommitTS)
	require.Greater(t, next.StartTS, first.StartTS)
	require.NotEqual(t, first.TxnAttemptID, next.TxnAttemptID)
	require.Zero(t, next.PrevCommitTS)
	require.Equal(t, []string{"1", "2", "3", "3"}, readListValues(t, server, dedupItemTable()))
}

func TestItemWriteDedupLostReplyRecreatedTable(t *testing.T) {
	server, st, coord := newItemFormatServer(t, true)
	coord.allowFollowup = true
	coord.err = raftengine.ErrLeadershipLost
	schema := dedupItemTable()
	old, err := schema.itemKeyFromAttributes(appendListInput().Key)
	require.NoError(t, err)
	coord.after = func() {
		schema.Generation = 2
		writer := newDynamoFixtureWriter(t, st)
		writer.nextTS = coord.writes[0].CommitTS + 1
		writer.writeSchema(schema)
	}
	plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
	require.NoError(t, err)
	require.NotNil(t, plan)
	require.Equal(t, uint64(2), plan.generation)
	_, err = st.GetAt(t.Context(), old, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	require.Equal(t, []string{"3"}, readListValues(t, server, schema))
}

func TestItemWriteDedupSupersededFirstProof(t *testing.T) {
	for _, active := range []bool{false, true} {
		server, st, coord := newItemFormatServer(t, active)
		coord.err = store.ErrWriteConflict
		coord.beforeConflict = func(ts uint64) {
			first := coord.writes[0]
			key := kv.PrimaryKeyForElems(first.Elems)
			if active {
				key = first.PrimaryKey
			}
			next, err := kv.TxnMeta{PrimaryKey: key, CommitTS: ts + 1, AttemptID: []byte("different-writer"), DynamoItemReceipt: active}.AttemptReceiptMutation()
			require.NoError(t, err)
			require.NoError(t, st.PutAt(t.Context(), next.Key, next.Value, ts+1, 0))
		}
		plan, err := server.updateItemWithRetry(t.Context(), appendListInput())
		require.NoError(t, err)
		require.NotNil(t, plan)
		require.Len(t, coord.writes, 2)
		require.Equal(t, []string{"1", "2", "3"}, readListValues(t, server, dedupItemTable()))
	}
}
