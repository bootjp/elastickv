package fskeys

import (
	"bytes"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDirEntryKeyRoundTripAndOrder(t *testing.T) {
	t.Parallel()
	names := [][]byte{
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a/b"),
		[]byte("b"),
	}
	keys := make([][]byte, 0, len(names))
	for _, name := range names {
		key := DirEntryKey(7, name)
		got, ok := DirEntryNameFromKey(7, key)
		require.True(t, ok)
		require.Equal(t, name, got)
		keys = append(keys, key)
	}

	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})
	gotNames := make([][]byte, 0, len(keys))
	for _, key := range keys {
		name, ok := DirEntryNameFromKey(7, key)
		require.True(t, ok)
		gotNames = append(gotNames, name)
	}
	require.Equal(t, names, gotNames)
}

func TestExtractRouteKeyNormalizesChunkIndex(t *testing.T) {
	t.Parallel()
	k1 := ChunkKey(11, 22, 1)
	k2 := ChunkKey(11, 22, 99)
	require.Equal(t, ExtractRouteKey(k1), ExtractRouteKey(k2))
	require.Equal(t, ChunkRouteKey(11, 22), ExtractRouteKey(k1))
	require.NotEqual(t, ExtractRouteKey(k1), ExtractRouteKey(ChunkKey(12, 22, 1)))
	require.Nil(t, ExtractRouteKey(InodeKey(22)))
}

func TestChunkIndexFromKey(t *testing.T) {
	t.Parallel()
	key := ChunkKey(11, 22, 33)
	index, ok := ChunkIndexFromKey(11, 22, key)
	require.True(t, ok)
	require.EqualValues(t, 33, index)

	_, ok = ChunkIndexFromKey(11, 23, key)
	require.False(t, ok)
	_, ok = ChunkIndexFromKey(11, 22, append(key, 0))
	require.False(t, ok)
}

func TestChunkPartsFromKey(t *testing.T) {
	t.Parallel()
	home, inode, index, ok := ChunkPartsFromKey(ChunkKey(11, 22, 33))
	require.True(t, ok)
	require.EqualValues(t, 11, home)
	require.EqualValues(t, 22, inode)
	require.EqualValues(t, 33, index)

	_, _, _, ok = ChunkPartsFromKey(ChunkPrefix(11, 22))
	require.False(t, ok)
}

func TestHomeInodeFromKey(t *testing.T) {
	t.Parallel()
	inode, ok := HomeInodeFromKey(HomeKey(42))
	require.True(t, ok)
	require.EqualValues(t, 42, inode)

	_, ok = HomeInodeFromKey(append(HomeKey(42), 0))
	require.False(t, ok)
}

func TestChunkRoutePartsFromKey(t *testing.T) {
	t.Parallel()
	home, inode, ok := ChunkRoutePartsFromKey(ChunkRouteKey(11, 22))
	require.True(t, ok)
	require.EqualValues(t, 11, home)
	require.EqualValues(t, 22, inode)

	_, _, ok = ChunkRoutePartsFromKey(append(ChunkRouteKey(11, 22), 0))
	require.False(t, ok)

	_, _, ok = ChunkRoutePartsFromKey(ChunkAllPrefix())
	require.False(t, ok)
}

func TestUsageRouteKeyCarriesEmbeddedRoute(t *testing.T) {
	t.Parallel()
	routeKey := ChunkRouteKey(11, 22)
	usageKey := UsageRouteKey(routeKey)

	require.True(t, IsUsageRouteKey(usageKey))
	require.Equal(t, routeKey, ExtractRouteKey(usageKey))
	require.False(t, IsUsageRouteKey(UsageKey()))
	require.Nil(t, ExtractRouteKey(UsageKey()))
}

func TestChunkScanRouteBounds(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 22, 7)
	end := prefixEnd(ChunkPrefix(11, 22))
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 22), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 22)), routeEnd)
}

func TestChunkScanRouteBoundsSameFileSubrange(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 22, 7)
	end := scanCursorAfterForTest(ChunkKey(11, 22, 7))
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 22), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 22)), routeEnd)
}

func TestChunkScanRouteBoundsCrossFileSubrangeIncludesEndRoute(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 22, 7)
	end := ChunkKey(11, 23, 5)
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 22), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 23)), routeEnd)
}

func TestChunkScanRouteBoundsCrossFileCursorAfterFirstChunkIncludesEndRoute(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 22, 7)
	end := scanCursorAfterForTest(ChunkKey(11, 23, 0))
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 22), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 23)), routeEnd)
}

func TestChunkScanRouteBoundsCrossFilePrefixEndExcludesEndRoute(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 22, 7)
	end := ChunkPrefix(11, 23)
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 22), routeStart)
	require.Equal(t, ChunkRouteKey(11, 23), routeEnd)
}

func TestChunkScanRouteBoundsCarriedFilePrefixEnd(t *testing.T) {
	t.Parallel()

	start := ChunkPrefix(11, 0xff)
	end := prefixEnd(start)
	require.Less(t, len(end), len(start))

	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 0xff), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 0xff)), routeEnd)
}

func TestChunkScanRouteBoundsCrossFileCarriedPrefixEnd(t *testing.T) {
	t.Parallel()

	start := ChunkKey(11, 0xfe, 7)
	end := prefixEnd(ChunkPrefix(11, 0xff))
	require.Less(t, len(end), len(ChunkPrefix(11, 0xff)))

	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, ChunkRouteKey(11, 0xfe), routeStart)
	require.Equal(t, prefixEnd(ChunkRouteKey(11, 0xff)), routeEnd)
}

func TestChunkScanRouteBounds_AllChunks(t *testing.T) {
	t.Parallel()

	start := ChunkAllPrefix()
	end := prefixEnd(start)
	routeStart, routeEnd, ok := ChunkScanRouteBounds(start, end)
	require.True(t, ok)
	require.Equal(t, []byte(chunkRoutePrefix), routeStart)
	require.Equal(t, prefixEnd([]byte(chunkRoutePrefix)), routeEnd)
}

func TestChunkScanRouteBoundsUnboundedScanFallsBackToRawRoutes(t *testing.T) {
	t.Parallel()

	start := scanCursorAfterForTest(ChunkKey(11, 22, 7))
	_, _, ok := ChunkScanRouteBounds(start, nil)
	require.False(t, ok)
}

func TestRefFenceKeyIsPerInode(t *testing.T) {
	t.Parallel()
	const inode = 0x0102030405060708
	fence := RefFenceKey(inode)
	require.Equal(t, []byte("!fs|reffence|\x01\x02\x03\x04\x05\x06\x07\x08"), fence)
	require.NotEqual(t, fence, RefFenceKey(inode+1))
	require.False(t, bytes.HasPrefix(fence, RefAllPrefix()))
	require.False(t, bytes.HasPrefix(RefKey(inode, []byte("client"), 9), fence))
}

func TestMoveRecoveryKeys(t *testing.T) {
	t.Parallel()
	// Recovery scans must find rows written before a restart or an upgrade.
	// The eight-byte job ID contains both zero bytes and a literal 0xff.
	const jobID = "\x00\x01\x02\x03\xff\x04\x05\x00"
	const encodedID = "\x00\xff\x01\x02\x03\xff\x04\x05\x00\xff\x00\x00"
	require.Equal(t, []byte("!fs|job|move|"), MoveJobAllPrefix())
	require.Equal(t, []byte("!fs|job|move|"+encodedID), MoveJobKey([]byte(jobID)))
	require.Equal(t, []byte("!fs|intent|"), IntentAllPrefix())
	require.Equal(t, []byte("!fs|intent|move/"+encodedID), IntentKey([]byte("move/"+jobID)))
}

func TestNormalizeSplitBoundarySnapsFilesystemChunkKeys(t *testing.T) {
	t.Parallel()
	rawChunk := ChunkKey(11, 22, 99)
	routeKey := ChunkRouteKey(11, 22)
	insideRouteKey := append(append([]byte(nil), routeKey...), 0xff)

	require.Equal(t, routeKey, NormalizeSplitBoundary(rawChunk))
	require.Equal(t, routeKey, NormalizeSplitBoundary(insideRouteKey))
	require.Equal(t, routeKey, NormalizeSplitBoundary(routeKey))
	require.Equal(t, InodeKey(22), NormalizeSplitBoundary(InodeKey(22)))
}

func scanCursorAfterForTest(key []byte) []byte {
	out := append([]byte(nil), key...)
	return append(out, 0)
}
