package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestResolveDynamoAttemptHistory(t *testing.T) {
	t.Parallel()
	primary := []byte(DynamoItemPrefix + "table|1|one\x00\x01")
	req := &OperationGroup[OP]{
		IsTxn: true, StartTS: 10, TxnAttemptID: []byte("original-attempt"),
		Elems: []*Elem[OP]{{Op: Put, Key: primary, Value: []byte("ours")}},
	}
	ctx := t.Context()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	check := func(candidates []uint64, want bool, unknown bool) {
		t.Helper()
		found, err := ResolveDynamoAttempt(ctx, st, req, candidates)
		if unknown {
			require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, want, found)
	}
	// No OCC barrier yet. A missing receipt may still be in flight.
	check([]uint64{20}, false, true)
	require.NoError(t, st.PutAt(ctx, primary, req.Elems[0].Value, 20, 0))
	// An identical value is not an attempt receipt.
	check([]uint64{20}, false, true)
	check([]uint64{20, 21, 22}, false, true)
	check([]uint64{21}, false, false)
	check([]uint64{0}, false, true)
	check([]uint64{10}, false, true)
	req.StartTS = 0
	check([]uint64{21}, false, true)
	req.StartTS = 10
	receipt, err := TxnAttemptReceiptMutation(req.TxnAttemptID, primary)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 20, 0))
	check([]uint64{20, 30, 40}, true, false)
	other, err := TxnAttemptReceiptMutation([]byte("different-writer"), primary)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, other.Key, other.Value, 50, 0))
	// A newer receipt cannot erase a retained exact proof, or authorize
	// replay of an unknown candidate if no such proof is available.
	check([]uint64{20, 30, 40}, true, false)
	check([]uint64{21, 30, 40}, false, true)
	check([]uint64{50}, false, true)
}

func TestResolveDynamoAttemptCompactedDowngrade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte(DynamoItemPrefix + "table|1|one\x00\x01")
	req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, TxnAttemptID: []byte("original-attempt"), Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("appended once")}}}
	// First dispatch lost its response after a V4 downgrade. A later write
	// supersedes the primary. Neither entry carries an attempt receipt.
	require.NoError(t, st.PutAt(ctx, key, req.Elems[0].Value, 20, 0))
	require.NoError(t, st.PutAt(ctx, key, []byte("later"), 30, 0))
	landed, err := ResolveDynamoAttempt(ctx, st, req, []uint64{20})
	require.False(t, landed)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.NoError(t, st.Compact(ctx, 30))
	exists, err := st.CommittedVersionAt(ctx, key, 20)
	require.NoError(t, err)
	require.False(t, exists)
	landed, err = ResolveDynamoAttempt(ctx, st, req, []uint64{20})
	require.False(t, landed)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)
}

func TestResolveDynamoAttemptMiddleProof(t *testing.T) {
	for _, item := range []bool{false, true} {
		st := store.NewMVCCStore()
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
		req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, PrimaryKey: key, DynamoItemReceipt: item, TxnAttemptID: []byte("original-attempt"), Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("ours")}}}
		for _, v := range []struct {
			ts uint64
			id string
		}{{30, "original-attempt"}, {50, "different-writer"}} {
			m, err := TxnMeta{PrimaryKey: key, DynamoItemReceipt: item, CommitTS: v.ts, AttemptID: []byte(v.id)}.AttemptReceiptMutation()
			require.NoError(t, err)
			require.NoError(t, st.PutAt(t.Context(), key, []byte(v.id), v.ts, 0))
			require.NoError(t, st.PutAt(t.Context(), m.Key, m.Value, v.ts, 0))
		}
		found, err := ResolveDynamoAttempt(t.Context(), st, req, []uint64{20, 30, 40})
		require.NoError(t, err)
		require.True(t, found)
	}
}

type delayedItemApplyStore struct {
	store.MVCCStore
	store.ExactValueReader
	onAbsentCandidate func()
}

func (s *delayedItemApplyStore) CommittedVersionAt(ctx context.Context, key []byte, ts uint64) (bool, error) {
	present, err := s.MVCCStore.CommittedVersionAt(ctx, key, ts)
	if err == nil && !present && s.onAbsentCandidate != nil {
		apply := s.onAbsentCandidate
		s.onAbsentCandidate = nil
		apply()
	}
	return present, err
}

func TestResolveDynamoAttemptDoesNotUseLateBarrier(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	ctx := t.Context()
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	req := &OperationGroup[OP]{IsTxn: true, StartTS: 10, PrimaryKey: key, DynamoItemReceipt: true, TxnAttemptID: []byte("original-attempt"), Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("pending")}}}
	meta := TxnMeta{PrimaryKey: key, DynamoItemReceipt: true, CommitTS: 20, AttemptID: req.TxnAttemptID}
	receipt, err := meta.AttemptReceiptMutation()
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, key, []byte("before"), 10, 0))
	reader, ok := st.(store.ExactValueReader)
	require.True(t, ok)
	delayed := &delayedItemApplyStore{MVCCStore: st, ExactValueReader: reader, onAbsentCandidate: func() {
		require.NoError(t, st.PutAt(ctx, key, req.Elems[0].Value, 20, 0))
		require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 20, 0))
	}}
	landed, err := ResolveDynamoAttempt(ctx, delayed, req, []uint64{20})
	require.False(t, landed)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}
