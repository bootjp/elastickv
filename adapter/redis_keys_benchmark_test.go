package adapter

import (
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func BenchmarkRedisKeysLegacyFences(b *testing.B) {
	st, err := store.NewPebbleStore(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, st.Close()) })
	for i := range 100_000 {
		key := redisTxnWideZSetFenceKey(fmt.Appendf(nil, "old-%08d", i))
		require.NoError(b, st.PutAt(b.Context(), key, nil, uint64(i+1), 0))
	}
	require.NoError(b, st.PutAt(b.Context(), []byte("visible"), []byte("value"), 100001, 0))
	s := &RedisServer{store: st, coordinator: &stubAdapterCoordinator{}}
	b.ResetTimer()
	for range b.N {
		keys, err := s.localKeysPattern([]byte("*"), b.Context())
		require.NoError(b, err)
		require.Equal(b, [][]byte{[]byte("visible")}, keys)
	}
}
