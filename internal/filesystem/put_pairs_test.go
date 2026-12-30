package filesystem

import (
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

func TestPutElemsPreservesOrderAndOwnsKeys(t *testing.T) {
	key := []byte("inode")
	elems, err := putElems(jsonPut(key, "value"), jsonPut([]byte("version"), uint64(42)))
	require.NoError(t, err)
	key[0] = 'X'
	require.Equal(t, []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: []byte("inode"), Value: []byte(`"value"`)},
		{Op: kv.Put, Key: []byte("version"), Value: []byte("42")},
	}, elems)
}

func TestPutElemsEmptyAndFailedBatches(t *testing.T) {
	empty, err := putElems()
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)

	elems, err := putElems(jsonPut([]byte("ok"), true), jsonPut([]byte("bad"), make(chan int)))
	require.ErrorContains(t, err, "filesystem encode value")
	require.Nil(t, elems)
}
