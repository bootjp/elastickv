package kv

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestResolveDynamoAttemptHistory(t *testing.T) {
	t.Parallel()
	primary := []byte(DynamoItemPrefix + "table|1|one")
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
	check([]uint64{21}, false, false)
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
