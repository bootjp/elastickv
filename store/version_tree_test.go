package store

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersionTreeBoundsAcrossNodes(t *testing.T) {
	tree := newVersionTree()
	key := func(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
	for n := uint64(1); n <= 500; n++ {
		tree.ReplaceOrInsert(key(n), []VersionedValue{{TS: n}})
	}
	tree.ReplaceOrInsert([]byte{}, nil)
	var count uint64
	for k, versions := range tree.forward(key(255)) {
		require.Equal(t, key(255+count), k)
		require.Equal(t, 255+count, versions[0].TS)
		count++
	}
	require.Equal(t, uint64(246), count)
	count = 0
	for k := range tree.reverse(key(255)) {
		if count == 254 {
			require.Empty(t, k)
		} else {
			require.Equal(t, key(254-count), k)
		}
		count++
	}
	require.Equal(t, uint64(255), count)
	for range tree.reverse([]byte{}) {
		t.Fatal("empty upper bound must exclude all keys")
	}
	var first []byte
	for k := range tree.reverse(nil) {
		first = k
		break
	}
	require.Equal(t, key(500), first)
}

func TestVersionTreeScanReadBudget(t *testing.T) {
	t.Parallel()
	st := newMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	ctx := t.Context()
	value := []byte("abc")
	a, b, c := []byte("a"), []byte("b"), []byte("c")
	require.NoError(t, st.PutAt(ctx, a, value, 1, 0))
	require.NoError(t, st.PutAt(ctx, c, value, 1, 0))
	require.NoError(t, st.PutAt(ctx, b, value, 2, 0))

	// At timestamp 1, b consumes a physical visit but no materialized bytes.
	for _, reverse := range []bool{false, true} {
		scan, first := st.ScanAtPhysicalLimit, a
		var wantPartial []*KVPair
		if reverse {
			scan, first = st.ReverseScanAtPhysicalLimit, c
			wantPartial = []*KVPair{{Key: c, Value: value}}
		}
		page := WithReadByteBudget(ctx, len(first)+len(value))
		rows, limited, err := scan(page, nil, nil, 3, 2, 1)
		require.NoError(t, err)
		require.True(t, limited)
		require.Len(t, rows, 1)
		require.Equal(t, first, rows[0].Key)
		require.Equal(t, value, rows[0].Value)
		require.Zero(t, ReadBudgetFromContext(page).Remaining())

		// The next visible row cannot fit, independently of the visit limit.
		short := WithReadByteBudget(ctx, len(a)+len(c)+2*len(value)-1)
		rows, limited, err = scan(short, nil, nil, 3, 3, 1)
		require.ErrorIs(t, err, ErrReadBudgetExceeded)
		require.False(t, limited)
		require.Equal(t, wantPartial, rows, "reverse=%t", reverse)
		require.Equal(t, len(first)+len(value)-1, ReadBudgetFromContext(short).Remaining())
	}

	keys := WithReadByteBudget(ctx, len(a)+len(c))
	forward, err := st.ScanKeysAt(keys, nil, nil, 3, 1)
	require.NoError(t, err)
	require.Equal(t, [][]byte{a, c}, forward)
	require.Zero(t, ReadBudgetFromContext(keys).Remaining())
	keys = WithReadByteBudget(ctx, len(a)+len(c))
	backward, err := st.ReverseScanKeyRowsAt(keys, nil, nil, 3, 1)
	require.NoError(t, err)
	require.Equal(t, []*KVPair{{Key: c}, {Key: a}}, backward)
	require.Zero(t, ReadBudgetFromContext(keys).Remaining())
}
