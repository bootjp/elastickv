package kv

import (
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestDynamoItemReceiptMigrationUsesItemRoute(t *testing.T) {
	primary := []byte(DynamoItemPrefix + "table|1|item")
	receipt := store.DynamoItemReceiptKey(primary)
	start := []byte("!txn|meta|")
	bracket := distribution.MigrationBracket{Start: start, End: store.PrefixScanEnd(start), RequiresRouteKeyCheck: true}
	route := dynamoRouteKey(primary)
	require.Equal(t, route, routeFilterKey(receipt))
	require.True(t, bracket.ContainsRoutedKey(receipt, route, store.PrefixScanEnd(route), routeFilterKey))
	require.False(t, bracket.ContainsRoutedKey(receipt, []byte("r"), []byte("s"), routeFilterKey))
}

// The first two operations are planned against the same snapshot. The
// unchanged V4 receipt serializes their commits even on different items.
func TestDynamoReceiptConflictAtActivation(t *testing.T) {
	t.Parallel()
	first := []byte(DynamoItemPrefix + "table|1|item-a")
	second := []byte(DynamoItemPrefix + "table|1|item-b")
	for _, tc := range []struct {
		name     string
		item     bool
		key      []byte
		conflict bool
	}{
		{"mixed V4", false, second, true},
		{"activated distinct items", true, second, false},
		{"activated same item", true, first, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMVCCStore()
			fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
			require.True(t, ok)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			if tc.item {
				activateItemTestFSM(t, fsm)
			}
			write := func(key []byte, ts uint64, value string) error {
				req := onePhaseReq(10, ts, 0, key, []byte(value))
				if tc.item {
					return applyItemAttempt(t, fsm, req)
				}
				return applyFSMRequest(t, fsm, req)
			}
			require.NoError(t, write(first, 20, "a"))
			err := write(tc.key, 30, "b")
			if tc.conflict {
				require.ErrorIs(t, err, store.ErrWriteConflict)
			} else {
				require.NoError(t, err)
			}
			found, err := st.CommittedVersionAt(t.Context(), tc.key, 30)
			require.NoError(t, err)
			require.Equal(t, !tc.conflict, found)
		})
	}
}

func applyItemAttempt(t *testing.T, fsm *kvFSM, req *pb.Request) error {
	t.Helper()
	req.Mutations[0].Value[0] = txnMetaVersionV5
	payload, err := marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req}, false)
	require.NoError(t, err)
	fsm.SetApplyIndex(fsm.pendingApplyIdx + 1)
	v := fsm.Apply(payload)
	if v == nil {
		return nil
	}
	verdict, ok := v.(error)
	require.True(t, ok, "unexpected verdict %T", v)
	return verdict
}

func activateItemTestFSM(t *testing.T, fsm *kvFSM) {
	t.Helper()
	n := raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}
	fsm.SetApplyIndex(2)
	require.Nil(t, fsm.Apply(attemptMarker(1, n)))
	fsm.SetApplyIndex(3)
	require.Nil(t, fsm.Apply(dynamoActivationMarker(1, n)))
}

func TestDynamoItemReceiptGeneration(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
	require.True(t, ok)
	activateItemTestFSM(t, fsm)
	reader, ok := st.(store.ExactValueReader)
	require.True(t, ok)
	for i, suffix := range []string{"table|1|a", "table|2|a"} {
		key := []byte(DynamoItemPrefix + suffix)
		ts := uint64(20 + 10*i)
		req := onePhaseReq(ts-5, ts, 0, key, []byte("v"))
		require.NoError(t, applyItemAttempt(t, fsm, req))
		digest := sha256.Sum256(key)
		receipt := append([]byte(store.DynamoItemReceiptPrefix), key...)
		receipt = append(receipt, digest[:]...)
		raw, found, err := reader.CommittedValueAt(t.Context(), receipt, ts)
		require.NoError(t, err)
		require.True(t, found)
		id := sha256.Sum256(append(key, 'v'))
		require.Equal(t, append(id[:16:16], digest[:]...), raw)
	}
}

func TestDynamoItemRetryAfterUnappliedAttempt(t *testing.T) {
	f := dynamoReceiptFixture(t)
	activateItemTestFSM(t, f)
	key := []byte(DynamoItemPrefix + "table|1|a")
	ctx := t.Context()
	// The first dispatch at 30 never reached apply.
	for _, cut := range []struct{ commit, previous uint64 }{{50, 30}, {60, 50}} {
		req := itemReceiptRequest(key, 21, cut.commit, cut.previous, "after")
		require.NoError(t, applyItemAttempt(t, f, req))
		meta, err := DecodeTxnMeta(req.Mutations[0].Value)
		require.NoError(t, err)
		v, err := f.store.GetAt(ctx, key, 50)
		require.NoError(t, err)
		require.Equal(t, "after", string(v))
		match, err := txnReceiptAtKey(ctx, f.store, meta.AttemptID, 50, meta.attemptReceiptKey())
		require.NoError(t, err)
		require.True(t, match)
		for _, k := range [][]byte{key, meta.attemptReceiptKey()} {
			ts, ok, err := f.store.LatestCommitTS(ctx, k)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, uint64(50), ts)
		}
	}
}
