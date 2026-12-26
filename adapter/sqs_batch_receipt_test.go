package adapter

import (
	"context"
	"strconv"
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/kvtest"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// Return a retryable conflict after the first successful apply, with an
// opportunity for another client to act before the sender sees the error.
type sqsLandedBatchCoordinator struct {
	kv.Coordinator
	attempts       []*kv.OperationGroup[kv.OP]
	beforeDispatch func()
	follower       bool
	landed         bool
	failure        error
	afterApply     func(*kv.OperationGroup[kv.OP], uint64)
}

func (c *sqsLandedBatchCoordinator) IsLeaderForKey(key []byte) bool {
	return !c.follower && c.Coordinator.IsLeaderForKey(key)
}

func (c *sqsLandedBatchCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.attempts = append(c.attempts, req)
	if c.beforeDispatch != nil && len(c.attempts) == 1 {
		c.beforeDispatch()
	}
	resp, err := c.Coordinator.Dispatch(ctx, req)
	if err == nil && !c.landed {
		c.landed = true
		if c.afterApply != nil {
			c.afterApply(req, resp.CommitTS)
		}
		if c.failure != nil {
			return nil, c.failure
		}
		return nil, store.ErrWriteConflict
	}
	return resp, err
}

func TestSQSBatchReceiptPreservesLandedSend(t *testing.T) {
	t.Setenv("ELASTICKV_SQS_ONEPHASE_DEDUP", "1")
	for _, action := range []string{"receive", "delete", "attributes"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			st := store.NewMVCCStore()
			defer st.Close()
			seedStandardQueue(t, st)
			local := newLocalAdapterCoordinatorWithOptions(st, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, ValidateReadKeys: true})
			coord := &sqsLandedBatchCoordinator{Coordinator: local}
			s := NewSQSServer(nil, st, coord)
			defer s.Stop()
			var rec *sqsMessageRecord
			coord.afterApply = func(req *kv.OperationGroup[kv.OP], ts uint64) {
				var err error
				rec, err = decodeSQSMessageRecord(req.Elems[0].Value)
				require.NoError(t, err)
				switch action {
				case "receive":
					rec.ReceiveCount++
					rec.CurrentReceiptToken = []byte("rotated")
					rec.VisibleAtMillis += 30000
					value, err := encodeSQSMessageRecord(rec)
					require.NoError(t, err)
					require.NoError(t, st.PutAt(ctx, req.Elems[0].Key, value, ts+1, 0))
				case "delete":
					for _, e := range req.Elems {
						require.NoError(t, st.DeleteAt(ctx, e.Key, ts+1))
					}
				case "attributes":
					value, err := encodeSQSQueueMeta(&sqsQueueMeta{Name: "q", Generation: 1, MaximumMessageSize: 3})
					require.NoError(t, err)
					require.NoError(t, st.PutAt(ctx, sqsQueueMetaKey("q"), value, ts+1, 0))
				}
			}
			sent, failed, err := s.sendMessageBatchWithRetry(ctx, "q", []sqsSendMessageBatchEntryInput{{Id: "a", MessageBody: "alpha"}, {Id: "empty"}})
			require.NoError(t, err)
			require.Len(t, sent, 1)
			require.Equal(t, rec.MessageID, sent[0].MessageId)
			require.Equal(t, rec.MD5OfBody, sent[0].MD5OfMessageBody)
			require.Len(t, failed, 1)
			require.Equal(t, "empty", failed[0].Id)
			first := coord.attempts[0]
			if action == "delete" {
				for _, e := range first.Elems {
					_, err := st.GetAt(ctx, e.Key, ^uint64(0))
					require.ErrorIs(t, err, store.ErrKeyNotFound)
				}
			} else {
				value, err := st.GetAt(ctx, first.Elems[0].Key, ^uint64(0))
				require.NoError(t, err)
				got, err := decodeSQSMessageRecord(value)
				require.NoError(t, err)
				require.Equal(t, rec, got)
			}
			require.Len(t, coord.attempts, 1)
			require.Contains(t, first.ReadKeys, first.Elems[0].Key)
			require.Len(t, first.TxnAttemptID, txnAttemptIDSize)
			require.Greater(t, first.CommitTS, first.StartTS)
		})
	}
}

type sqsReceiptReadStore struct {
	store.MVCCStore
	version    uint64
	reads      int
	onRead     func()
	probeError error
}

func (s *sqsReceiptReadStore) ReadFenceRouteVersion() uint64 { return s.version }
func (s *sqsReceiptReadStore) TxnAttemptCommitted(ctx context.Context, id []byte, ts uint64, primary []byte) (bool, error) {
	s.reads++
	if s.onRead != nil {
		s.onRead()
	}
	if s.probeError != nil {
		return false, s.probeError
	}
	return kv.TxnAttemptCommitted(ctx, s.MVCCStore, id, ts, primary)
}

func TestSQSBatchReceiptFences(t *testing.T) {
	type fixture struct {
		t     *testing.T
		st    *sqsReceiptReadStore
		coord *sqsLandedBatchCoordinator
	}
	for _, tc := range []struct {
		name          string
		want          error
		writes, reads int
		gateErr       error
		setup         func(*fixture)
	}{
		{"inactive", kv.ErrTransactionOutcomeUnknown, 1, 0, kv.ErrTxnAttemptInactive, nil},
		{"probe fails", kv.ErrTransactionOutcomeUnknown, 1, 1, nil, func(f *fixture) { f.st.probeError = context.DeadlineExceeded }},
		{"joined dispatch", kv.ErrTransactionOutcomeUnknown, 1, 0, nil, func(f *fixture) {
			f.coord.failure = errors.Join(store.ErrWriteConflict, kv.ErrTransactionOutcomeUnknown)
		}},
		{"joined capability", kv.ErrTransactionOutcomeUnknown, 0, 0, errors.Join(kv.ErrTxnAttemptInactive, kv.ErrTransactionOutcomeUnknown), nil},
		{"hidden capability error", kv.ErrTransactionOutcomeUnknown, 0, 0, errors.WithSecondaryError(kv.ErrTxnAttemptInactive, kv.ErrTransactionOutcomeUnknown), nil},
		{"lease lost", kv.ErrTransactionOutcomeUnknown, 1, 0, nil, func(f *fixture) {
			f.coord.afterApply = func(*kv.OperationGroup[kv.OP], uint64) { f.coord.follower = true }
		}},
		{"lease lost in probe", kv.ErrTransactionOutcomeUnknown, 1, 1, nil, func(f *fixture) {
			f.st.onRead = func() { f.coord.follower = true }
		}},
		{"route changed", kv.ErrTransactionOutcomeUnknown, 1, 0, nil, func(f *fixture) {
			f.coord.afterApply = func(*kv.OperationGroup[kv.OP], uint64) { f.st.version++ }
		}},
		{"route changed in probe", kv.ErrTransactionOutcomeUnknown, 1, 1, nil, func(f *fixture) {
			f.st.onRead = func() { f.st.version++ }
		}},
		{"superseded", nil, 1, 1, nil, func(f *fixture) {
			f.coord.afterApply = func(req *kv.OperationGroup[kv.OP], ts uint64) {
				id, err := newTxnAttemptID()
				require.NoError(f.t, err)
				mut, err := kv.TxnAttemptReceiptMutation(id, kv.PrimaryKeyForElems(req.Elems))
				require.NoError(f.t, err)
				require.NoError(f.t, f.st.PutAt(f.t.Context(), mut.Key, mut.Value, ts+1, 0))
			}
		}},
		{"zero version", nil, 1, 1, nil, func(f *fixture) { f.st.version = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			base := store.NewMVCCStore()
			defer base.Close()
			seedStandardQueue(t, base)
			st := &sqsReceiptReadStore{MVCCStore: base, version: 5}
			local := newLocalAdapterCoordinatorWithOptions(base, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, ValidateReadKeys: true})
			landed := &sqsLandedBatchCoordinator{Coordinator: local}
			if tc.setup != nil {
				tc.setup(&fixture{st: st, coord: landed, t: t})
			}
			s := NewSQSServer(nil, st, landed, WithSQSOnePhaseTxnDedup(true), WithSQSTxnAttemptCapabilityGate(func(context.Context, []byte) error { return tc.gateErr }))
			defer s.Stop()
			sent, failed, err := s.sendMessageBatchWithRetry(ctx, "q", []sqsSendMessageBatchEntryInput{{Id: "one", MessageBody: "first"}, {Id: "two", MessageBody: "second"}})
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, failed)
			require.Len(t, landed.attempts, tc.writes)
			require.Equal(t, tc.reads, st.reads)
			if tc.want == nil {
				require.Len(t, sent, 2)
				req := landed.attempts[0]
				require.ElementsMatch(t, [][]byte{sqsQueueMetaKey("q"), sqsQueueGenKey("q"), req.Elems[0].Key, req.Elems[3].Key}, req.ReadKeys)
				want := st.version
				if want == 0 {
					want = kv.ObservedRouteVersionZero
				}
				require.Equal(t, want, req.ObservedRouteVersion)
			} else {
				require.Empty(t, sent)
			}
			if tc.gateErr != nil && tc.writes != 0 {
				require.Empty(t, landed.attempts[0].TxnAttemptID)
				require.Zero(t, landed.attempts[0].CommitTS)
			}
		})
	}
}

func TestSQSBatchReceiptRollout(t *testing.T) {
	ctx := t.Context()
	base := store.NewMVCCStore()
	defer base.Close()
	seedStandardQueue(t, base)
	local := newLocalAdapterCoordinatorWithOptions(base, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, ValidateReadKeys: true})
	t.Setenv("ELASTICKV_SQS_ONEPHASE_DEDUP", "")
	off := NewSQSServer(nil, base, local)
	defer off.Stop()
	require.False(t, off.onePhaseTxnDedup)
	t.Setenv("ELASTICKV_SQS_ONEPHASE_DEDUP", "1")
	override := NewSQSServer(nil, base, local, WithSQSOnePhaseTxnDedup(false))
	defer override.Stop()
	require.False(t, override.onePhaseTxnDedup)
	never := WithSQSTxnAttemptCapabilityGate(func(context.Context, []byte) error { t.Fatal("unexpected receipt activation check"); return nil })
	s := NewSQSServer(nil, base, local, never)
	defer s.Stop()
	require.True(t, s.onePhaseTxnDedup)
	sent, failed, err := s.sendMessageBatchWithRetry(ctx, "q", []sqsSendMessageBatchEntryInput{{Id: "empty"}})
	require.NoError(t, err)
	require.Empty(t, sent)
	require.Len(t, failed, 1)
	_, err = s.createQueueCore(ctx, &sqsCreateQueueInput{QueueName: "b.fifo", Attributes: map[string]string{"FifoQueue": "true"}})
	require.NoError(t, err)
	sent, failed, err = s.sendMessageBatchWithRetry(ctx, "b.fifo", []sqsSendMessageBatchEntryInput{{Id: "a", MessageBody: "fifo", MessageGroupId: "g", MessageDeduplicationId: "d"}})
	require.NoError(t, err)
	require.Len(t, sent, 1)
	require.NotEmpty(t, sent[0].SequenceNumber)
	require.Empty(t, failed)
}

// HTTP requests arrive at the default leader. The SQS shard can have
// another leader, reached through the coordinator's existing proxy.
type sqsForwardedBatch struct {
	*distributionCoordinatorStub
	req *kv.OperationGroup[kv.OP]
}

func (*sqsForwardedBatch) IsLeaderForKey([]byte) bool { return false }

func (c *sqsForwardedBatch) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.req = req
	return c.distributionCoordinatorStub.Dispatch(ctx, req)
}

func TestSQSBatchReceiptSplitLeadership(t *testing.T) {
	for _, tc := range []struct {
		name          string
		defaultLeader bool
		result, want  error
	}{
		{"forwarded", true, nil, nil},
		{"uncertain after apply", true, store.ErrWriteConflict, kv.ErrTransactionOutcomeUnknown},
		{"not ingress leader", false, nil, kv.ErrLeaderNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			defer st.Close()
			seedStandardQueue(t, st)
			coord := &sqsForwardedBatch{distributionCoordinatorStub: newDistributionCoordinatorStub(st, tc.defaultLeader)}
			coord.afterDispatch = func(context.Context, store.MVCCStore, uint64) error { return tc.result }
			never := WithSQSTxnAttemptCapabilityGate(func(context.Context, []byte) error {
				t.Fatal("cannot check the remote owner's activation locally")
				return nil
			})
			s := NewSQSServer(nil, st, coord, WithSQSOnePhaseTxnDedup(true), never)
			defer s.Stop()
			sent, failed, err := s.sendMessageBatchWithRetry(t.Context(), "q", []sqsSendMessageBatchEntryInput{{Id: "a", MessageBody: "alpha"}})
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, failed)
			if tc.want == nil {
				require.Len(t, sent, 1)
			} else {
				require.Empty(t, sent)
			}
			if !tc.defaultLeader {
				require.Zero(t, coord.dispatchCalls)
				return
			}
			require.Equal(t, 1, coord.dispatchCalls)
			require.Empty(t, coord.req.TxnAttemptID)
			require.Zero(t, coord.req.CommitTS)
			value, err := st.GetAt(t.Context(), coord.req.Elems[0].Key, ^uint64(0))
			require.NoError(t, err)
			require.Equal(t, coord.req.Elems[0].Value, value)
		})
	}
}

func TestSQSBatchReceiptPhaseD(t *testing.T) {
	st := store.NewMVCCStore()
	defer st.Close()
	seedStandardQueue(t, st)
	coord := newPhaseDVoucherCoordinator(st)
	s := NewSQSServer(nil, st, coord, WithSQSOnePhaseTxnDedup(true))
	defer s.Stop()
	sent, failed, err := s.sendMessageBatchWithRetry(t.Context(), "q", []sqsSendMessageBatchEntryInput{{Id: "one", MessageBody: "alpha"}})
	require.NoError(t, err)
	require.Empty(t, failed)
	require.Len(t, sent, 1)
	require.Equal(t, 1, coord.vouchCalls)
	require.Equal(t, uint64(100), coord.lastRequestedCommitTS)
	// The batch advanced the watermark past the Phase D floor (10).
	// The next operation uses a valid post-D start without a voucher.
	require.NoError(t, s.purgeQueueCore(t.Context(), "q"))
	require.Equal(t, uint64(100), coord.lastStartTS)
	require.Equal(t, 1, coord.vouchCalls)
}

// Measure adapter encoding and local OCC work separately from Raft and
// network time. Both modes send one full standard batch per iteration.
func BenchmarkSQSBatchReceipt(b *testing.B) {
	entries := make([]sqsSendMessageBatchEntryInput, sqsBatchMaxEntries)
	for i := range entries {
		entries[i] = sqsSendMessageBatchEntryInput{Id: strconv.Itoa(i), MessageBody: "payload"}
	}
	for _, enabled := range []bool{false, true} {
		b.Run(strconv.FormatBool(enabled), func(b *testing.B) {
			st := store.NewMVCCStore()
			defer st.Close()
			local := newLocalAdapterCoordinatorWithOptions(st, kvtest.LocalOptions{OCC: kvtest.OCCTransactions, ValidateReadKeys: true})
			s := NewSQSServer(nil, st, local, WithSQSOnePhaseTxnDedup(enabled))
			defer s.Stop()
			_, err := s.createQueueCore(b.Context(), &sqsCreateQueueInput{QueueName: "bench"})
			require.NoError(b, err)
			b.ReportAllocs()
			for b.Loop() {
				sent, failed, err := s.sendMessageBatchWithRetry(b.Context(), "bench", entries)
				if err != nil || len(failed) != 0 || len(sent) != len(entries) {
					b.Fatalf("send got %d successes, %d failures, %v", len(sent), len(failed), err)
				}
			}
		})
	}
}
