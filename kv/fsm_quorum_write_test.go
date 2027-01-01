package kv

import (
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestQuorumWriteRequiresExactDurableApply(t *testing.T) {
	t.Setenv("ELASTICKV_FSM_SYNC_MODE", "sync")
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := newKVFSMWithHLC(st, NewHLC())
	payload, err := proto.Marshal(&pb.Request{
		Ts:        10,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("value")}},
	})
	require.NoError(t, err)
	entry := append([]byte{raftEncodeSingle}, payload...)
	const index = 6
	fsm.SetApplyIndex(index)
	require.NoError(t, fsm.SetDurableAppliedIndex(index-1))
	require.False(t, fsm.CanShareQuorumWriteSuccess(entry), "a previous entry's durable marker cannot certify this entry")
	require.Nil(t, fsm.Apply(entry))
	require.True(t, fsm.CanShareQuorumWriteSuccess(entry), "ordinary MVCC apply must persist this entry's marker")
}
