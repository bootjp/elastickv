package adapter

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func newSQSReceiptGroup(t *testing.T) (*kv.ShardStore, *kv.ShardedCoordinator, *kv.ShardGroup) {
	t.Helper()
	clock := kv.NewHLC()
	st := store.NewMVCCStore()
	t.Cleanup(func() { st.Close() })
	routes := distribution.NewEngine()
	require.NoError(t, routes.ApplySnapshot(distribution.CatalogSnapshot{
		Version: 1,
		Routes:  []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1, State: distribution.RouteStateActive}},
	}))
	fsm := kv.NewKvFSMWithHLC(st, clock, kv.WithRouteHistory(kv.WrapDistributionEngine(routes), 1))
	engine, stop := newSingleRaftForS3Test(t, "sqs-receipts", fsm)
	t.Cleanup(stop)
	group := &kv.ShardGroup{Engine: engine, Store: st, Txn: kv.NewLeaderProxyWithEngine(engine)}
	groups := map[uint64]*kv.ShardGroup{1: group}
	sharded := kv.NewShardStore(routes, groups)
	coord := kv.NewShardedCoordinator(routes, groups, 1, clock, sharded)
	t.Cleanup(func() { require.NoError(t, coord.Close()) })
	return sharded, coord, group
}

func activateSQSReceipts(t *testing.T, group *kv.ShardGroup) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- group.RunTxnAttemptActivation(ctx, 1, nil, func(context.Context, string) error { return nil })
	}()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()
	require.Eventually(t, func() bool { return group.CheckTxnAttempt(ctx) == nil }, 10*time.Second, 10*time.Millisecond)
}

func TestSQSBatchReceiptRaft(t *testing.T) {
	ctx := t.Context()
	sharded, coord, group := newSQSReceiptGroup(t)
	consumer := NewSQSServer(nil, sharded, coord)
	defer consumer.Stop()
	_, err := consumer.createQueueCore(ctx, &sqsCreateQueueInput{QueueName: "q"})
	require.NoError(t, err)
	entries := []sqsSendMessageBatchEntryInput{{Id: "a", MessageBody: "hello"}}
	t.Run("membership changed after local check", func(t *testing.T) {
		require.ErrorIs(t, group.CheckTxnAttempt(ctx), kv.ErrTxnAttemptInactive)
		// Simulate a stale positive adapter check. The real Raft owner
		// must downgrade the first proposal, leaving no V4 proof.
		landed := &sqsLandedBatchCoordinator{Coordinator: coord}
		s := NewSQSServer(nil, sharded, landed, WithSQSOnePhaseTxnDedup(true), WithSQSTxnAttemptCapabilityGate(func(context.Context, []byte) error { return nil }))
		defer s.Stop()
		_, _, err := s.sendMessageBatchWithRetry(ctx, "q", entries)
		require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		require.Len(t, landed.attempts, 1)
		req := landed.attempts[0]
		require.Len(t, req.TxnAttemptID, txnAttemptIDSize)
		value, err := group.Store.GetAt(ctx, req.Elems[0].Key, ^uint64(0))
		require.NoError(t, err)
		require.Equal(t, req.Elems[0].Value, value)
		require.NoError(t, consumer.purgeQueueCore(ctx, "q"))
	})

	activateSQSReceipts(t, group)
	gate := WithSQSTxnAttemptCapabilityGate(func(ctx context.Context, _ []byte) error { return group.CheckTxnAttempt(ctx) })
	t.Run("consumer deletes before sender sees conflict", func(t *testing.T) {
		landed := &sqsLandedBatchCoordinator{Coordinator: coord}
		s := NewSQSServer(nil, sharded, landed, WithSQSOnePhaseTxnDedup(true), gate)
		defer s.Stop()
		var delivered string
		landed.afterApply = func(req *kv.OperationGroup[kv.OP], commitTS uint64) {
			require.Equal(t, req.CommitTS, commitTS)
			require.EqualValues(t, 1, req.ObservedRouteVersion)
			msgs, err := consumer.receiveMessageCore(ctx, "q", sqsReceiveMessageInput{})
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			raw, err := json.Marshal(msgs[0])
			require.NoError(t, err)
			var msg struct{ ReceiptHandle string }
			require.NoError(t, json.Unmarshal(raw, &msg))
			handle, err := decodeReceiptHandle(msg.ReceiptHandle)
			require.NoError(t, err)
			delivered = handle.MessageIDHex
			require.NoError(t, consumer.deleteMessageCore(ctx, "q", handle))
		}
		sent, failed, err := s.sendMessageBatchWithRetry(ctx, "q", entries)
		require.NoError(t, err)
		require.Empty(t, failed)
		require.Len(t, sent, 1)
		require.Equal(t, delivered, sent[0].MessageId)
		require.Len(t, landed.attempts, 1)
		for _, e := range landed.attempts[0].Elems {
			_, err := group.Store.GetAt(ctx, e.Key, ^uint64(0))
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		}
	})
	t.Run("replan then confirm the surviving entry", func(t *testing.T) {
		const name = "partial"
		_, err := consumer.createQueueCore(ctx, &sqsCreateQueueInput{QueueName: name})
		require.NoError(t, err)
		landed := &sqsLandedBatchCoordinator{Coordinator: coord}
		landed.beforeDispatch = func() {
			require.NoError(t, consumer.setQueueAttributesCore(ctx, name, map[string]string{"MaximumMessageSize": "1024"}))
		}
		s := NewSQSServer(nil, sharded, landed, WithSQSOnePhaseTxnDedup(true), gate)
		defer s.Stop()
		// Reject both entries on the stale read. Only the small one
		// survives revalidation. Its first successful apply loses the ACK.
		sent, failed, err := s.sendMessageBatchWithRetry(ctx, name, []sqsSendMessageBatchEntryInput{
			{Id: "big", MessageBody: strings.Repeat("x", 1025)},
			{Id: "small", MessageBody: "valid"},
		})
		require.NoError(t, err)
		require.Len(t, sent, 1)
		require.Equal(t, "small", sent[0].Id)
		require.Len(t, failed, 1)
		require.Equal(t, "big", failed[0].Id)
		require.Equal(t, sqsErrMessageTooLong, failed[0].Code)
		require.Len(t, landed.attempts, 2)
		first, last := landed.attempts[0], landed.attempts[1]
		require.NotEqual(t, first.TxnAttemptID, last.TxnAttemptID)
		require.Greater(t, last.CommitTS, first.CommitTS)
		require.Len(t, last.Elems, 3)
		require.Equal(t, first.Elems[3].Key, last.Elems[0].Key)
		_, err = group.Store.GetAt(ctx, first.Elems[0].Key, ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		value, err := group.Store.GetAt(ctx, last.Elems[0].Key, ^uint64(0))
		require.NoError(t, err)
		rec, err := decodeSQSMessageRecord(value)
		require.NoError(t, err)
		require.Equal(t, rec.MessageID, sent[0].MessageId)
	})
	t.Run("definitive OCC rejection", func(t *testing.T) {
		landed := &sqsLandedBatchCoordinator{Coordinator: coord}
		landed.beforeDispatch = func() {
			require.NoError(t, consumer.setQueueAttributesCore(ctx, "q", map[string]string{"MaximumMessageSize": "1024"}))
		}
		s := NewSQSServer(nil, sharded, landed, WithSQSOnePhaseTxnDedup(true), gate)
		defer s.Stop()
		sent, failed, err := s.sendMessageBatchWithRetry(ctx, "q", []sqsSendMessageBatchEntryInput{{Id: "big", MessageBody: strings.Repeat("x", 1025)}})
		require.NoError(t, err)
		require.Empty(t, sent)
		require.Len(t, failed, 1)
		require.Equal(t, sqsErrMessageTooLong, failed[0].Code)
		require.Len(t, landed.attempts, 1)
		_, err = group.Store.GetAt(ctx, landed.attempts[0].Elems[0].Key, ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	})
}
