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
