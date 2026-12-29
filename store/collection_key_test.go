package store

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestCollectionKeyEncoding(t *testing.T) {
	t.Parallel()
	for _, key := range [][]byte{nil, {}, {0, 0xff, '|'}, bytes.Repeat([]byte{0x5a}, 257)} {
		checkCollectionKeys(t, key)
	}
}

func checkCollectionKeys(t *testing.T, key []byte) {
	t.Helper()
	const (
		commitTS = 0x0102030405060708
		sequence = 0x090a0b0c
		delta    = "\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c"
		claim    = "\x7f\xff\xff\xff\xff\xff\xff\xff" // -1
		member   = "m\x00\xff"
		score    = "\xbf\xf0\x00\x00\x00\x00\x00\x00" // 1.0
		streamID = "\x01\x02\x03\x04\x05\x06\x07\x08\x00\x00\x00\x00\x09\x0a\x0b\x0c"
	)
	for _, tc := range []struct {
		prefix string
		key    []byte
		suffix string
	}{
		{"!hs|meta|", HashMetaKey(key), ""},
		{"!hs|fld|", HashFieldKey(key, []byte(member)), member},
		{"!hs|fld|", HashFieldScanPrefix(key), ""},
		{"!hs|meta|d|", HashMetaDeltaKey(key, commitTS, sequence), delta},
		{"!hs|meta|d|", HashMetaDeltaScanPrefix(key), ""},
		{"!lst|delta|", ListMetaDeltaKey(key, commitTS, sequence), delta},
		{"!lst|delta|", ListMetaDeltaScanPrefix(key), ""},
		{"!lst|meta|d|", LegacyListMetaDeltaKey(key, commitTS, sequence), delta},
		{"!lst|meta|d|", LegacyListMetaDeltaScanPrefix(key), ""},
		{"!lst|claim|", ListClaimKey(key, -1), claim},
		{"!lst|claim|", ListClaimScanPrefix(key), ""},
		{"!st|meta|", SetMetaKey(key), ""},
		{"!st|mem|", SetMemberKey(key, []byte(member)), member},
		{"!st|mem|", SetMemberScanPrefix(key), ""},
		{"!st|meta|d|", SetMetaDeltaKey(key, commitTS, sequence), delta},
		{"!st|meta|d|", SetMetaDeltaScanPrefix(key), ""},
		{"!stream|meta|", StreamMetaKey(key), ""},
		{"!stream|entry|", StreamEntryScanPrefix(key), ""},
		{"!stream|entry|", StreamEntryKey(key, commitTS, sequence), streamID},
		{"!zs|meta|", ZSetMetaKey(key), ""},
		{"!zs|mem|", ZSetMemberKey(key, []byte(member)), member},
		{"!zs|mem|", ZSetMemberScanPrefix(key), ""},
		{"!zs|scr|", ZSetScoreKey(key, 1, []byte(member)), score + member},
		{"!zs|scr|", ZSetScoreScanPrefix(key), ""},
		{"!zs|scr|", ZSetScoreRangeScanPrefix(key, 1), score},
		{"!zs|meta|d|", ZSetMetaDeltaKey(key, commitTS, sequence), delta},
		{"!zs|meta|d|", ZSetMetaDeltaScanPrefix(key), ""},
	} {
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(len(key)))
		want := []byte(tc.prefix + string(length[:]) + string(key) + tc.suffix)
		require.Equal(t, want, tc.key, "prefix %q, key length %d", tc.prefix, len(key))
	}
}

func TestCollectionKeyRoundTrip(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		key := rapid.SliceOf(rapid.Byte()).Draw(t, "key")
		prefix := rapid.SliceOf(rapid.Byte()).Draw(t, "prefix")
		encoded := appendCollectionKey(bytes.Clone(prefix), key)
		require.Equal(t, len(prefix)+4+len(key), len(encoded))
		require.True(t, bytes.Equal(prefix, encoded[:len(prefix)]))
		field := encoded[len(prefix):]
		require.Equal(t, uint32(len(key)), binary.BigEndian.Uint32(field))
		require.True(t, bytes.Equal(key, field[4:]))
	})
}

func BenchmarkCollectionKey(b *testing.B) {
	key, member := []byte("scores"), []byte("member")
	b.ReportAllocs()
	for b.Loop() {
		ZSetScoreKey(key, 1, member)
	}
}

func TestCollectionKeyLengthBoundaries(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint32(0), collectionKeyLength(0))
	require.Equal(t, uint32(math.MaxUint32), collectionKeyLength(math.MaxUint32))
	require.Equal(t, uint32(0), collectionKeyLength(math.MaxUint32+1))
	require.Equal(t, uint32(1), collectionKeyLength(math.MaxUint32+2))
}
