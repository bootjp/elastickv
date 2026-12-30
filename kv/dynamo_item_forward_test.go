package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestDynamoItemSplitLeaderStampsAndAppliesReceipt(t *testing.T) {
	t.Parallel()
	t.Run("unchanged", func(t *testing.T) { checkSplitItemSeal(t, false) })
	t.Run("conflict", func(t *testing.T) { checkSplitItemSeal(t, true) })
}

func checkSplitItemSeal(t *testing.T, conflict bool) {
	t.Helper()
	seal := []byte(DynamoSealPrefix + "table|1|seal")
	ctx := t.Context()
	key := []byte(DynamoItemPrefix + "table|1|item\x00\x01")
	routes := distribution.NewEngine()
	routes.UpdateRoute(nil, nil, 1)
	st := store.NewMVCCStore()
	other := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()); require.NoError(t, other.Close()) })
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
	require.True(t, ok)
	activateItemTestFSM(t, fsm)
	owner := &recordingTSOEngine{state: raftengine.StateLeader}
	owner.apply = func(data []byte) error {
		fsm.SetApplyIndex(4)
		result := fsm.Apply(data)
		if result == nil {
			return nil
		}
		err, ok := result.(error)
		if !ok {
			return ErrInvalidRequest
		}
		return err
	}
	otherEngine := &recordingTSOEngine{state: raftengine.StateFollower}
	groups := map[uint64]*ShardGroup{
		1: {Engine: owner, Store: st, Txn: NewLeaderProxyWithEngine(owner)},
		2: {Engine: otherEngine, Store: other, Txn: NewLeaderProxyWithEngine(otherEngine)},
	}
	c := NewShardedCoordinator(routes, groups, 2, NewHLC(), NewShardStore(routes, groups))
	require.False(t, c.IsLeader())
	require.True(t, c.IsLeaderForKey(key))
	req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, TxnAttemptID: []byte("original-attempt"), DynamoItemReceipt: true, PrimaryKey: key, ReadKeys: [][]byte{seal},
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("value")}}}
	if conflict {
		require.NoError(t, st.PutAt(ctx, seal, []byte("new"), 15, 0))
	}
	resp, err := DispatchWithLeaderIssuedCommitTS(ctx, c, req)
	if conflict {
		require.ErrorIs(t, err, store.ErrWriteConflict)
		for _, k := range [][]byte{key, TxnMeta{PrimaryKey: key, DynamoItemReceipt: true}.attemptReceiptKey()} {
			_, present, readErr := st.LatestCommitTS(ctx, k)
			require.NoError(t, readErr)
			require.False(t, present)
		}
		return
	}
	require.NoError(t, err)
	require.Greater(t, resp.CommitTS, req.StartTS)
	require.Empty(t, otherEngine.proposedPayloads())
	proposals := owner.proposedPayloads()
	require.Len(t, proposals, 1)
	frame, err := DecodeDynamoItemRaftPayload(proposals[0])
	require.NoError(t, err)
	require.Equal(t, [][]byte{seal}, frame.ReadKeys)
	meta, _, err := extractTxnMeta(frame.Mutations)
	require.NoError(t, err)
	require.True(t, meta.DynamoItemReceipt)
	require.Equal(t, req.TxnAttemptID, meta.AttemptID)
	require.Equal(t, resp.CommitTS, meta.CommitTS)
	found, err := txnReceiptAtKey(ctx, st, meta.AttemptID, resp.CommitTS, meta.attemptReceiptKey())
	require.NoError(t, err)
	require.True(t, found)
	_, present, err := st.LatestCommitTS(ctx, txnAttemptReceiptKey(key))
	require.NoError(t, err)
	require.False(t, present, "the table receipt must not be written")
}

func TestDynamoItemRejectsCrossShardReadDependency(t *testing.T) {
	key := []byte(DynamoItemPrefix + "table|1|item\x00\x01")
	routes := distribution.NewEngine()
	applyComposed1Snapshot(t, routes, 7, []distribution.RouteDescriptor{
		{RouteID: 1, End: []byte("m"), GroupID: 1},
		{RouteID: 2, Start: []byte("m"), GroupID: 2},
	})
	group1 := &recordingTSOEngine{state: raftengine.StateLeader}
	group2 := &recordingTSOEngine{state: raftengine.StateLeader}
	store1, store2 := store.NewMVCCStore(), store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, store1.Close()); require.NoError(t, store2.Close()) })
	groups := map[uint64]*ShardGroup{
		1: {Engine: group1, Store: store1, Txn: NewLeaderProxyWithEngine(group1)},
		2: {Engine: group2, Store: store2, Txn: NewLeaderProxyWithEngine(group2)},
	}
	coord := NewShardedCoordinator(routes, groups, 1, NewHLC(), NewShardStore(routes, groups))
	req := &OperationGroup[OP]{
		IsTxn: true, StartTS: 10, PrimaryKey: key, ReadKeys: [][]byte{[]byte("other")},
		TxnAttemptID: []byte("original-attempt"), DynamoItemReceipt: true,
		Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("value")}},
	}
	_, err := DispatchWithLeaderIssuedCommitTS(t.Context(), coord, req)
	require.ErrorIs(t, err, ErrDynamoReceiptInactive)
	require.Empty(t, group1.proposedPayloads())
	require.Empty(t, group2.proposedPayloads())
}

func pendingItemRequest(meta TxnMeta) *pb.Request {
	req := newOnePhaseTxnRequest(10, meta, 1, nil, 0, nil)
	req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: meta.PrimaryKey, Value: []byte("value")})
	return req
}

func TestDynamoItemPendingStampRoundTrip(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		id := rapid.SliceOfN(rapid.Byte(), 16, 16).Draw(t, "id")
		tail := rapid.SliceOfN(rapid.Byte(), 1, 128).Draw(t, "item")
		m := TxnMeta{AttemptID: id, PrimaryKey: memcomparable.AppendSegment([]byte(DynamoItemPrefix+"table|1|"), tail), DynamoItemReceipt: true}
		r := pendingItemRequest(m)
		raw := r.Mutations[0].Value
		if _, err := DecodeTxnMeta(raw); err == nil {
			t.Fatal("durable decoder accepted pending data")
		}
		if _, err := marshalDynamoItemFrame(r); err == nil {
			t.Fatal("Raft frame accepted pending data")
		}
		decoded, err := DecodeTxnMetaForLeaderStamp(r)
		if err != nil || !decoded.DynamoItemReceipt || decoded.CommitTS != 0 || !bytes.Equal(raw, encodeOnePhaseTxnMeta(decoded)) {
			t.Fatalf("lost identity in transit: %v", err)
		}
		decoded.CommitTS = rapid.Uint64Range(11, 1<<60).Draw(t, "commit")
		r.Mutations[0].Value = EncodeTxnMeta(decoded)
		if _, err := marshalDynamoItemFrame(r); err != nil {
			t.Fatalf("owner failed to stamp: %v", err)
		}
	})
}

func TestDynamoItemPendingStampRejectsInvalidShape(t *testing.T) {
	t.Parallel()
	meta := TxnMeta{PrimaryKey: []byte(DynamoItemPrefix + "table|1|a\x00\x01"), AttemptID: []byte("original-attempt"), DynamoItemReceipt: true}
	for name, mutate := range map[string]func(*pb.Request){
		"not one phase":     func(r *pb.Request) { r.Phase = pb.Phase_PREPARE },
		"mismatched target": func(r *pb.Request) { r.Mutations[1].Key = []byte(DynamoItemPrefix + "table|1|b\x00\x01") },
		"no timestamp":      func(r *pb.Request) { r.Ts = 0 },
		"truncation":        func(r *pb.Request) { raw := r.Mutations[0].Value; r.Mutations[0].Value = raw[:len(raw)-1] },
		"unstamped retry":   func(r *pb.Request) { m := meta; m.PrevCommitTS = 4; r.Mutations[0].Value = encodeDynamoItemMeta(m) },
	} {
		t.Run(name, func(t *testing.T) {
			req := pendingItemRequest(meta)
			mutate(req)
			_, err := DecodeTxnMetaForLeaderStamp(req)
			require.ErrorIs(t, err, ErrTxnInvalidMeta)
		})
	}
}

func TestDynamoItemForwardedLostReplyOnlyAcceptsNewMatchingReceipt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	key := []byte(DynamoItemPrefix + "table|1|item\x00\x01")
	for _, active := range []bool{false, true} {
		st := store.NewMVCCStore()
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, ObservedRouteVersion: ObservedRouteVersionZero, TxnAttemptID: []byte("original-attempt"), DynamoItemReceipt: active,
			Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("value")}}}
		if active {
			req.PrimaryKey = key
		}
		check := func(want bool) {
			t.Helper()
			landed, err := ResolveDynamoAttempt(ctx, st, req, nil)
			if want {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			}
			require.Equal(t, want, landed)
		}
		writeReceipt := func(id string, ts uint64, item bool) {
			t.Helper()
			meta := TxnMeta{PrimaryKey: key, AttemptID: []byte(id), CommitTS: ts, DynamoItemReceipt: item}
			receipt, err := meta.AttemptReceiptMutation()
			require.NoError(t, err)
			require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, ts, 0))
		}
		require.NoError(t, st.PutAt(ctx, key, req.Elems[0].Value, 15, 0))
		check(false)
		writeReceipt("original-attempt", 10, active)
		writeReceipt("original-attempt", 16, !active)
		check(false)
		meta := TxnMeta{PrimaryKey: key, AttemptID: req.TxnAttemptID, CommitTS: 18, DynamoItemReceipt: active}
		receipt, err := meta.AttemptReceiptMutation()
		require.NoError(t, err)
		receipt.Value[len(receipt.Value)-1] ^= 1
		require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 18, 0))
		check(false)
		writeReceipt("original-attempt", 20, active)
		req.ObservedRouteVersion = 0
		check(false)
		req.ObservedRouteVersion = ObservedRouteVersionZero
		check(true)
		writeReceipt("different-writer", 25, active)
		check(false)
	}
}

func TestDynamoItemForwardedFirstAttemptProof(t *testing.T) {
	t.Parallel()
	meta := TxnMeta{PrimaryKey: []byte(DynamoItemPrefix + "table|1|a\x00\x01"), AttemptID: []byte("original-attempt"), DynamoItemReceipt: true}
	req := pendingItemRequest(meta)
	batch := []*pb.Request{req}
	for _, tc := range []struct {
		reason pb.ForwardFailureReason
		want   error
	}{
		{pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, store.ErrWriteConflict},
		{pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE, ErrRouteWriteFenced},
	} {
		proof := ForwardDecisionStatus(pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY, tc.reason, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED)
		err := classifyForwardRPCError(proof, batch)
		require.ErrorIs(t, err, tc.want)
		require.NotErrorIs(t, err, ErrTransactionOutcomeUnknown)
		// Neither a malformed request, a prior dispatch nor another
		// operation in the batch can be cleared by this proof.
		retry := meta
		retry.PrevCommitTS = 11
		invalid := pendingItemRequest(retry)
		invalid.Mutations[0].Value = encodeDynamoItemMeta(retry)
		retry.CommitTS = 15
		malformed := pendingItemRequest(meta)
		malformed.Mutations[1].Key = []byte("other")
		raw := pendingItemRequest(meta)
		raw.IsTxn = false
		stale := meta
		stale.CommitTS = req.Ts
		for _, bad := range [][]*pb.Request{{invalid}, {pendingItemRequest(retry)}, {malformed}, {raw}, {pendingItemRequest(stale)}, {req, req}} {
			err = classifyForwardRPCError(proof, bad)
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
			require.NotErrorIs(t, err, tc.want)
		}
	}
	require.ErrorIs(t, classifyForwardRPCError(ForwardWriteConflictStatus(), batch), ErrTransactionOutcomeUnknown)
}
