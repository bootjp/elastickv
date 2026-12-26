package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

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
