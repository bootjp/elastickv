package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLegacyRedisFenceCaptureAndExactVersions(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	opened, err := NewPebbleStore(path)
	require.NoError(t, err)
	old := []byte("!redis|txn-wide-set|old")
	unknown := []byte("!redis|txn-wide-list|foreign-value")
	marked := []byte("!redis|txn-wide-zset|marked")
	alias := append(append([]byte(nil), old...), 0, 0, 0, 0, 0, 0, 0, 0)
	require.NoError(t, opened.ApplyMutationsRaftAt(ctx, []*KVPairMutation{
		{Op: OpTypePut, Key: old}, {Op: OpTypePut, Key: alias, Value: []byte("different key")},
		{Op: OpTypePut, Key: unknown, Value: []byte("foreign value")},
		{Op: OpTypePut, Key: marked, Value: []byte(RedisFenceValue)},
	}, nil, 1, 2, 12))
	require.NoError(t, opened.Close())

	capture, err := OpenRedisFenceCapture(path)
	require.NoError(t, err)
	require.EqualValues(t, 12, capture.AppliedIndex)
	require.EqualValues(t, 2, capture.Through)
	version, err := capture.Version(ctx, old)
	require.NoError(t, err)
	require.EqualValues(t, 2, version)
	for _, key := range [][]byte{unknown, marked, alias, []byte("some-user-key"), []byte("!redis|txn-wide-hash|missing")} {
		version, err := capture.Version(ctx, key)
		require.NoError(t, err)
		require.Zero(t, version)
	}
	require.NoError(t, capture.Close())
}
