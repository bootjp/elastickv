package kv

import (
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestShardProxyReadWithoutEngine(t *testing.T) {
	s := new(ShardStore)
	for _, group := range []uint64{0, 7} {
		ts, exists, err := s.proxyLatestCommitTS(t.Context(), nil, []byte("key"), group, 9)
		require.NoError(t, err)
		require.Zero(t, ts)
		require.False(t, exists)
		_, err = s.proxyRawScanAt(t.Context(), nil, nil, nil, 1, 42, true, group, 9, nil, nil)
		require.ErrorIs(t, err, store.ErrNotSupported)
		_, err = s.proxyRawScanKeysAt(t.Context(), nil, nil, nil, 1, 42, group, 9, nil, nil, true)
		require.ErrorIs(t, err, store.ErrNotSupported)
	}
}
