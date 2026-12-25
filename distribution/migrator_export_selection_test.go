package distribution

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/stretchr/testify/require"
)

func TestMigrationExportSelectionUsesSuppliedOwnerForOpaqueKeys(t *testing.T) {
	t.Parallel()
	bracket := MigrationBracket{
		Family: MigrationFamilyUser,
		Start:  []byte("!custom|"), End: []byte("!custom}"),
		ExcludePrefixes: [][]byte{[]byte("!custom|private|")},
	}
	var probed [][]byte
	selection := bracket.ExportSelection([]byte("a"), []byte("b"), func(key []byte) bool {
		probed = append(probed, key)
		return bytes.HasSuffix(key, []byte{0xff})
	})
	// The request buffers can be reused while the export walks MVCC pages.
	clear(bracket.Start)
	clear(bracket.End)
	clear(bracket.ExcludePrefixes[0])
	require.Equal(t, []byte("!custom|"), selection.Start)
	require.Equal(t, []byte("!custom}"), selection.End)
	require.Nil(t, selection.AcceptVersion)
	require.False(t, selection.AcceptKey([]byte("!custom|private|\xff")))
	require.False(t, selection.AcceptKey([]byte("outside")))
	require.False(t, selection.AcceptKey([]byte("!custom|\x00")))
	require.True(t, selection.AcceptKey([]byte("!custom|\xff")))
	require.Equal(t, [][]byte{[]byte("!custom|\x00"), []byte("!custom|\xff")}, probed)
}

func TestMigrationExportSelectionFailsClosedWithoutOwner(t *testing.T) {
	t.Parallel()
	selection := (MigrationBracket{Family: MigrationFamilyUser}).ExportSelection(nil, nil, nil)
	require.False(t, selection.AcceptKey([]byte("key")))
}

func TestMigrationExportSelectionRestoresBucketOwnershipFromFamily(t *testing.T) {
	t.Parallel()
	const bucket = "bucket-b"
	for _, tc := range []struct {
		name   string
		family uint32
		key    []byte
	}{
		{"metadata", MigrationFamilyS3BucketMeta, s3keys.BucketMetaKey(bucket)},
		{"generation", MigrationFamilyS3BucketGeneration, s3keys.BucketGenerationKey(bucket)},
		{"cleanup", MigrationFamilyS3BucketCleanup, s3keys.BucketCleanupKey(bucket, 7)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Export receives no routing flags. An ordinary owner check would
			// accept any overlap and cannot decide ownership of these rows.
			bracket := MigrationBracket{Family: tc.family, Start: tc.key, End: prefixScanEnd(tc.key)}
			always := func([]byte) bool { return true }
			never := func([]byte) bool { return false }
			partial := bracket.ExportSelection(s3keys.RouteKey(bucket, 7, "m"), s3keys.RouteKey(bucket, 7, "z"), always)
			require.False(t, partial.AcceptKey(tc.key))
			start := s3keys.RoutePrefixForBucketAnyGeneration(bucket)
			owner := bracket.ExportSelection(start, prefixScanEnd(start), never)
			require.True(t, owner.AcceptKey(tc.key))
			raw := bracket.ExportSelection(tc.key, prefixScanEnd(tc.key), never)
			require.True(t, raw.AcceptKey(tc.key))
		})
	}
}
