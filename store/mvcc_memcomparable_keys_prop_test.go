package store

import (
	"bytes"
	"cmp"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCV2PhysicalKeyProperty(t *testing.T) {
	t.Parallel()
	const format = pebbleMemComparableKeys
	binaryKey := rapid.SliceOfN(rapid.OneOf(rapid.Byte(), rapid.SampledFrom([]byte{0, 1, 0xff})), 0, 64)
	timestamp := rapid.OneOf(rapid.Uint64(), rapid.SampledFrom([]uint64{0, math.MaxUint64}))
	rapid.Check(t, func(t *rapid.T) {
		key := binaryKey.Draw(t, "key")
		ts := timestamp.Draw(t, "timestamp")
		raw := format.point(key, ts)
		seek, end := format.pointBounds(key, ts)
		require.Equal(t, raw, seek)
		require.Equal(t, format.versionEnd(key), end)
		require.True(t, format.matchesPointKey(raw, key, seek))
		extension := format.point(append(bytes.Clone(key), 0), ts)
		require.False(t, format.matchesPointKey(extension, key, seek))
		decoded, decodedTS := format.decode(raw)
		require.NotNil(t, decoded, "an empty user key is still a valid version key")
		require.True(t, bytes.Equal(key, decoded), "decoded %x from key %x", decoded, key)
		require.Equal(t, ts, decodedTS)

		otherTS := timestamp.Draw(t, "other timestamp")
		other := format.point(key, otherTS)
		require.Equal(t, cmp.Compare(otherTS, ts), format.comparer().Compare(raw, other))

		removed := rapid.IntRange(1, timestampSize).Draw(t, "removed timestamp bytes")
		extra := rapid.SliceOfN(rapid.Byte(), 1, timestampSize).Draw(t, "extra timestamp bytes")
		for _, malformed := range [][]byte{raw[:len(raw)-removed], append(bytes.Clone(raw), extra...)} {
			require.False(t, format.matchesPointKey(malformed, key, seek))
			decoded, decodedTS := format.decode(malformed)
			require.Nil(t, decoded, "accepted malformed physical key %x", malformed)
			require.Zero(t, decodedTS)
			_, err := legacyKeyFromMVCCV2(nil, malformed)
			require.Error(t, err)
		}
	})
}
