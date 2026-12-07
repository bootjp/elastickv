package kv

import (
	"errors"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRedisKeyIndexPublishesWithRaftEntry(t *testing.T) {
	t.Parallel()
	st, err := store.NewPebbleStore(t.TempDir(), store.WithRedisKeyIndex())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	indexStore, ok := st.(interface {
		RedisKeyIndexView() (store.RedisKeyIndexView, bool)
	})
	require.True(t, ok)
	index, ok := indexStore.RedisKeyIndexView()
	require.True(t, ok)
	rejected := g17FSM(t, &g17FailingEntryStore{MVCCStore: st, err: errors.New("commit failed")})
	require.Implements(t, (*interface{ HaltApply() error })(nil), rejected.Apply(g17TwoPutEntry(t)))
	candidates, err := index.Scan(t.Context(), nil, nil, 10)
	require.NoError(t, err)
	require.Empty(t, candidates)
	require.False(t, g17Exists(t, st, "k1"))

	wrapped := &g17Store{MVCCStore: st}
	wrapped.beforeSecondRaftApply = func() {
		keys, err := index.Scan(t.Context(), nil, nil, 10)
		require.NoError(t, err)
		require.Empty(t, keys)
		require.False(t, g17Exists(t, st, "k1"))
	}
	fsm := g17FSM(t, wrapped)
	require.Nil(t, fsm.Apply(g17TwoPutEntry(t)))
	keys, err := index.Scan(t.Context(), nil, nil, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("k1"), []byte("k2")}, keys)

	// A prepared secondary's data is absent, but the candidate is already
	// available for scans to discover and use the ordinary lock resolver.
	prepared := &pb.Request{
		IsTxn: true, Phase: pb.Phase_PREPARE, Ts: g17FirstRequestTS + 2,
	}
	prepared.Mutations = []*pb.Mutation{
		txnMetaMutation([]byte("pending"), g17FirstRequestTS+3),
		{Op: pb.Op_PUT, Key: []byte("pending"), Value: []byte("future")},
	}
	fresh := NewKvFSMWithHLC(st, nil)
	require.Nil(t, fresh.Apply(g17Entry(t, prepared)))
	keys, err = index.Scan(t.Context(), []byte("pending"), nil, 10)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("pending")}, keys)
	require.False(t, g17Exists(t, st, "pending"))
}
