package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func runMigrationStoreSuite(t *testing.T, test func(t *testing.T, st MVCCStore)) {
	t.Helper()
	forEachMVCCStore(t, func(t *testing.T, newStore func(*testing.T) MVCCStore) {
		test(t, newStore(t))
	})
}

func TestExportVersionsPreservesRawVersionMetadata(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("k1"), []byte("v10"), 10, 0))
		require.NoError(t, st.PutWithTTLAt(ctx, []byte("k1"), []byte("v20"), 20, 55))
		require.NoError(t, st.DeleteAt(ctx, []byte("k1"), 30))
		require.NoError(t, st.PutAt(ctx, []byte("k2"), []byte("v15"), 15, 0))

		result, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:             []byte("k1"),
			EndKey:               []byte("k3"),
			MinCommitTSExclusive: 9,
			MaxCommitTSInclusive: 30,
			MaxVersions:          10,
			KeyFamily:            7,
		})
		require.NoError(t, err)
		require.True(t, result.Done)
		require.Empty(t, result.NextCursor)
		require.Equal(t, []MVCCVersion{
			{Key: []byte("k1"), CommitTS: 30, Tombstone: true, KeyFamily: 7},
			{Key: []byte("k1"), CommitTS: 20, Value: []byte("v20"), KeyFamily: 7, ExpireAt: 55},
			{Key: []byte("k1"), CommitTS: 10, Value: []byte("v10"), KeyFamily: 7},
			{Key: []byte("k2"), CommitTS: 15, Value: []byte("v15"), KeyFamily: 7},
		}, result.Versions)
	})
}

func TestExportVersionsExcludesTxnLocks(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		lockKey := append(bytes.Clone(txnLockKeyPrefix), []byte("user")...)
		require.NoError(t, st.PutAt(ctx, lockKey, []byte("lock"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("user"), []byte("value"), 20, 0))

		result, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
		require.NoError(t, err)
		require.True(t, result.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("user"), CommitTS: 20, Value: []byte("value")}}, result.Versions)
	})
}

func TestExportVersionsAcceptVersionFiltersByValue(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("drop"), []byte("legacy-meta"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("keep"), []byte("legacy-delta"), 20, 0))

		result, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxVersions: 10,
			AcceptVersion: func(_ []byte, value []byte) bool {
				return bytes.Equal(value, []byte("legacy-delta"))
			},
		})
		require.NoError(t, err)
		require.True(t, result.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("keep"), CommitTS: 20, Value: []byte("legacy-delta")}}, result.Versions)
	})
}

func TestExportVersionsCursorResumesWithinHotKey(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("hot"), []byte("v10"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("hot"), []byte("v20"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("hot"), []byte("v30"), 30, 0))
		require.NoError(t, st.PutAt(ctx, []byte("tail"), []byte("v15"), 15, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 2})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Len(t, first.Versions, 2)
		require.Equal(t, uint64(30), first.Versions[0].CommitTS)
		require.Equal(t, uint64(20), first.Versions[1].CommitTS)
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:      first.NextCursor,
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Equal(t, []MVCCVersion{
			{Key: []byte("hot"), CommitTS: 10, Value: []byte("v10")},
			{Key: []byte("tail"), CommitTS: 15, Value: []byte("v15")},
		}, second.Versions)
	})
}

func TestExportVersionsSparseScanBudgetAdvancesRejectedRows(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("drop-a"), []byte("a"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("keep"), []byte("b"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxVersions:     10,
			MaxScannedBytes: 1,
			AcceptKey: func(key []byte) bool {
				return string(key) == "keep"
			},
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Empty(t, first.Versions)
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:      first.NextCursor,
			MaxVersions: 10,
			AcceptKey: func(key []byte) bool {
				return string(key) == "keep"
			},
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("keep"), CommitTS: 20, Value: []byte("b")}}, second.Versions)
	})
}

func TestExportVersionsPreservesEmptyKeyCursor(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, nil, []byte("v10"), 10, 0))
		require.NoError(t, st.PutAt(ctx, nil, []byte("v20"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 1})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Len(t, first.Versions, 1)
		require.Empty(t, first.Versions[0].Key)
		require.Equal(t, uint64(20), first.Versions[0].CommitTS)
		require.Equal(t, []byte("v20"), first.Versions[0].Value)
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:      first.NextCursor,
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Len(t, second.Versions, 1)
		require.Empty(t, second.Versions[0].Key)
		require.Equal(t, uint64(10), second.Versions[0].CommitTS)
		require.Equal(t, []byte("v10"), second.Versions[0].Value)
	})
}

func TestExportVersionsAppliesDefaultSparseScanBudget(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		value := bytes.Repeat([]byte("x"), defaultSparseExportMaxScannedBytes)
		require.NoError(t, st.PutAt(ctx, []byte("drop"), value, 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("keep"), []byte("v"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxVersions: 10,
			AcceptKey: func(key []byte) bool {
				return bytes.Equal(key, []byte("keep"))
			},
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Empty(t, first.Versions)
		require.GreaterOrEqual(t, first.ScannedBytes, uint64(defaultSparseExportMaxScannedBytes))
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:      first.NextCursor,
			MaxVersions: 10,
			AcceptKey: func(key []byte) bool {
				return bytes.Equal(key, []byte("keep"))
			},
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("keep"), CommitTS: 20, Value: []byte("v")}}, second.Versions)
	})
}

func TestExportVersionsAppliesDefaultScanBudgetForTimestampFilter(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		value := bytes.Repeat([]byte("x"), defaultSparseExportMaxScannedBytes)
		require.NoError(t, st.PutAt(ctx, []byte("drop-new"), value, 30, 0))
		require.NoError(t, st.PutAt(ctx, []byte("keep-old"), []byte("v"), 10, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxCommitTSInclusive: 20,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Empty(t, first.Versions)
		require.GreaterOrEqual(t, first.ScannedBytes, uint64(defaultSparseExportMaxScannedBytes))
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:               first.NextCursor,
			MaxCommitTSInclusive: 20,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("keep-old"), CommitTS: 10, Value: []byte("v")}}, second.Versions)
	})
}

func TestExportVersionsMinTSPruneDoesNotSkipPrefixedKeys(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		prefixed := []byte{'a', 0xff, 0x00}
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("old"), 5, 0))
		require.NoError(t, st.PutAt(ctx, prefixed, []byte("new"), 20, 0))

		res, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:             []byte("a"),
			EndKey:               []byte("b"),
			MinCommitTSExclusive: 10,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.True(t, res.Done)
		require.Equal(t, []MVCCVersion{{Key: prefixed, CommitTS: 20, Value: []byte("new")}}, res.Versions)
	})
}

func TestExportVersionsMinTSSkipHonorsScanBudget(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		value := bytes.Repeat([]byte("x"), defaultSparseExportMaxScannedBytes)
		require.NoError(t, st.PutAt(ctx, []byte("old"), value, 5, 0))
		require.NoError(t, st.PutAt(ctx, []byte("tail"), []byte("v"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MinCommitTSExclusive: 10,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Empty(t, first.Versions)
		require.GreaterOrEqual(t, first.ScannedBytes, uint64(defaultSparseExportMaxScannedBytes))
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			Cursor:               first.NextCursor,
			MinCommitTSExclusive: 10,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("tail"), CommitTS: 20, Value: []byte("v")}}, second.Versions)
	})
}

func TestExportVersionsMinTSPruneCursorSkipsWholeKey(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		value := bytes.Repeat([]byte("x"), defaultSparseExportMaxScannedBytes)
		require.NoError(t, st.PutAt(ctx, []byte("old"), value, 1, 0))
		require.NoError(t, st.PutAt(ctx, []byte("old"), value, 2, 0))
		require.NoError(t, st.PutAt(ctx, []byte("old"), value, 3, 0))
		require.NoError(t, st.PutAt(ctx, []byte("tail"), []byte("v20"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MinCommitTSExclusive: 10,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Empty(t, first.Versions)
		require.NotEmpty(t, first.NextCursor)

		cursor := first.NextCursor
		for attempts := 0; attempts < 4; attempts++ {
			next, err := st.ExportVersions(ctx, ExportVersionsOptions{
				Cursor:               cursor,
				MinCommitTSExclusive: 10,
				MaxVersions:          10,
			})
			require.NoError(t, err)
			if next.Done {
				require.Equal(t, []MVCCVersion{{Key: []byte("tail"), CommitTS: 20, Value: []byte("v20")}}, next.Versions)
				return
			}
			require.Empty(t, next.Versions)
			require.NotEmpty(t, next.NextCursor)
			cursor = next.NextCursor
		}
		t.Fatal("export did not finish after bounded pruned-key cursor resumes")
	})
}

func TestExportVersionsUsesUserKeyRangeBounds(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("a-value"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("aa"), []byte("aa-value"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("b-value"), 30, 0))

		mid, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("aa"),
			EndKey:      []byte("b"),
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, mid.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("aa"), CommitTS: 20, Value: []byte("aa-value")}}, mid.Versions)

		before, err := st.ExportVersions(ctx, ExportVersionsOptions{
			EndKey:      []byte("aa"),
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, before.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("a"), CommitTS: 10, Value: []byte("a-value")}}, before.Versions)
	})
}

func TestExportVersionsEmptyEndKeyIsUnbounded(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("m"), []byte("m-value"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("z"), []byte("z-value"), 20, 0))

		first, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("m"),
			EndKey:      []byte{},
			MaxVersions: 1,
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("m"), CommitTS: 10, Value: []byte("m-value")}}, first.Versions)
		require.NotEmpty(t, first.NextCursor)

		second, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("m"),
			EndKey:      []byte{},
			Cursor:      first.NextCursor,
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Empty(t, second.NextCursor)
		require.Equal(t, []MVCCVersion{{Key: []byte("z"), CommitTS: 20, Value: []byte("z-value")}}, second.Versions)
	})
}

func TestPebbleExportDoesNotStopBeforeTrailingEmptyKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-trailing-empty-key-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("a-value"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("b-value"), 20, 0))
	require.NoError(t, st.PutAt(ctx, nil, []byte("empty-value"), 30, 0))

	res, err := st.ExportVersions(ctx, ExportVersionsOptions{
		EndKey:      []byte("aa"),
		MaxVersions: 10,
	})
	require.NoError(t, err)
	require.True(t, res.Done)
	require.Len(t, res.Versions, 2)
	require.Equal(t, []byte("a"), res.Versions[1].Key)
	require.Equal(t, uint64(10), res.Versions[1].CommitTS)
	require.Equal(t, []byte("a-value"), res.Versions[1].Value)
	require.Empty(t, res.Versions[0].Key)
	require.Equal(t, uint64(30), res.Versions[0].CommitTS)
	require.Equal(t, []byte("empty-value"), res.Versions[0].Value)
}

func TestExportVersionsRejectsCursorOutsideRequestedRange(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("a10"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("a20"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("b30"), 30, 0))

		res, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("b"),
			EndKey:      []byte("c"),
			Cursor:      encodeExportCursor([]byte("a"), 20, exportCursorTagEmitted),
			MaxVersions: 10,
		})
		require.ErrorIs(t, err, ErrInvalidExportCursor)
		require.Empty(t, res.Versions)
	})
}

func TestExportVersionsDoesNotTreatMigrationPrefixUserKeyAsMetadata(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		key := append([]byte(migrationAckPrefix), bytes.Repeat([]byte{0x7}, migrationUint64Bytes)...)
		require.NoError(t, st.PutAt(ctx, key, []byte("value"), 10, 0))

		res, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
		require.NoError(t, err)
		require.True(t, res.Done)
		require.Equal(t, []MVCCVersion{{Key: key, CommitTS: 10, Value: []byte("value")}}, res.Versions)
	})
}

func newMigrationRegistryStore(t *testing.T, dir string) (*pebbleStore, []byte, []byte) {
	t.Helper()
	st := openSSTSnapshotTestStore(t, dir)
	registry, err := WriterRegistryFor(st)
	require.NoError(t, err)
	row := encryption.RegistryValue{
		FullNodeID:          2,
		FirstSeenLocalEpoch: 1,
		LastSeenLocalEpoch:  1,
	}
	key := encryption.RegistryKey(1, encryption.NodeID16(row.FullNodeID))
	value := encryption.EncodeRegistryValue(row)
	require.NoError(t, registry.SetRegistryRow(key, value))
	return st, key, value
}

func TestPebbleExportSkipsWriterRegistryRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, _, _ := newMigrationRegistryStore(t, t.TempDir())
	require.NoError(t, st.PutAt(ctx, []byte("user"), []byte("value"), 10, 0))

	res, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
	require.NoError(t, err)
	require.True(t, res.Done)
	require.Equal(t, []MVCCVersion{{Key: []byte("user"), CommitTS: 10, Value: []byte("value")}}, res.Versions)
}

func TestPebbleExportSkipsWriterRegistryRowsWithoutUserVersions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, _, _ := newMigrationRegistryStore(t, t.TempDir())
	res, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
	require.NoError(t, err)
	require.True(t, res.Done)
	require.Empty(t, res.NextCursor)
	require.Empty(t, res.Versions)
	require.Zero(t, res.ScannedBytes)
	require.Zero(t, res.AcceptedRows)
}

func TestPebbleExportDoesNotDropWriterRegistryPrefixUserKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, registryKey, _ := newMigrationRegistryStore(t, t.TempDir())
	require.NoError(t, st.PutAt(ctx, registryKey, []byte("user-value"), 10, 0))

	res, err := st.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
	require.NoError(t, err)
	require.True(t, res.Done)
	require.Equal(t, []MVCCVersion{{Key: registryKey, CommitTS: 10, Value: []byte("user-value")}}, res.Versions)
}

func TestPebbleRejectsMVCCKeyThatEncodesAsWriterRegistryRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-writer-registry-collision-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	rawRegistryKey := encryption.RegistryKey(1, 2)
	userKey := bytes.Clone(rawRegistryKey[:len(rawRegistryKey)-timestampSize])
	commitTS := ^binary.BigEndian.Uint64(rawRegistryKey[len(rawRegistryKey)-timestampSize:])
	require.Equal(t, rawRegistryKey, encodeKey(userKey, commitTS))

	require.ErrorIs(t, st.PutAt(ctx, userKey, []byte("value"), commitTS, 0), errMVCCMetadataKeyCollision)
	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     1,
		BracketID: 1,
		BatchSeq:  1,
		Versions: []MVCCVersion{{
			Key:      userKey,
			CommitTS: commitTS,
			Value:    []byte("value"),
		}},
	})
	require.ErrorIs(t, err, errMVCCMetadataKeyCollision)
}

func TestPebbleWriterRegistryCollisionPreservesLeadingZero(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	raw := encryption.RegistryKey(1, 2)
	// The leading zero belongs to the user. Removing it as a metadata
	// tag would turn this version into the exact reserved key.
	key := append([]byte{0}, raw[:len(raw)-timestampSize]...)
	ts := ^binary.BigEndian.Uint64(raw[len(raw)-timestampSize:])
	require.Equal(t, append([]byte{0}, raw...), encodeKey(key, ts))
	for _, method := range []string{"put", "import"} {
		t.Run(method, func(t *testing.T) {
			st, err := NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			value := []byte("user value")
			if method == "put" {
				err = st.PutAt(ctx, key, value, ts, 0)
			} else {
				_, err = st.ImportVersions(ctx, ImportVersionsOptions{
					JobID: 1, BracketID: 1, BatchSeq: 1,
					Versions: []MVCCVersion{{Key: key, CommitTS: ts, Value: value}},
				})
			}
			require.NoError(t, err)
			got, err := st.GetAt(ctx, key, ts)
			require.NoError(t, err)
			require.Equal(t, value, got)

			// Native restore classifies the normalized version again.
			snap, err := st.Snapshot()
			require.NoError(t, err)
			rawSnapshot := snapshotBytes(t, snap)
			require.NoError(t, snap.Close())
			dst := openSSTSnapshotTestStore(t, t.TempDir())
			require.NoError(t, dst.Restore(bytes.NewReader(rawSnapshot)))
			restored, err := dst.GetAt(ctx, key, ts)
			require.NoError(t, err)
			require.Equal(t, value, restored)
			exported, err := dst.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
			require.NoError(t, err)
			require.True(t, exported.Done)
			require.Equal(t, []MVCCVersion{{Key: key, CommitTS: ts, Value: value}}, exported.Versions)
		})
	}
}

func TestPebbleWriterRegistryRowIsNotVisibleAsMVCCCollision(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, registryKey, _ := newMigrationRegistryStore(t, t.TempDir())
	userKey := bytes.Clone(registryKey[:len(registryKey)-timestampSize])
	commitTS := ^binary.BigEndian.Uint64(registryKey[len(registryKey)-timestampSize:])
	_, err := st.GetAt(ctx, userKey, commitTS)
	require.ErrorIs(t, err, ErrKeyNotFound)
	ok, err := st.CommittedVersionAt(ctx, userKey, commitTS)
	require.NoError(t, err)
	require.False(t, ok)
	latest, ok, err := st.LatestCommitTS(ctx, userKey)
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, latest)
}

func TestPebbleExportAuthenticatesEncryptedTombstoneHeader(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newEncryptedStoreFixture(t, 81)
	require.NoError(t, f.mvcc.PutAt(ctx, []byte("tampered-export"), []byte("payload"), 100, 0))
	f.tamperPebbleValue(t, []byte("tampered-export"), 100, func(raw []byte) []byte {
		raw[0] |= tombstoneMask
		return raw
	})

	res, err := f.mvcc.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 10})
	require.ErrorIs(t, err, ErrEncryptedReadIntegrity)
	require.Empty(t, res.Versions)
}

func TestPebbleExportStopsAtEndKeyWhenNoLaterInRangeKeyCanTrail(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-end-key-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	ps, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, ps.PutAt(ctx, []byte("b"), []byte("later"), 10, 0))

	result, err := ps.ExportVersions(ctx, ExportVersionsOptions{StartKey: []byte("a"), EndKey: []byte("b"), MaxVersions: 10})
	require.NoError(t, err)
	require.True(t, result.Done)
	require.Empty(t, result.Versions)
	require.Zero(t, result.ScannedBytes)
}

func TestPebbleExportDoesNotStopLeadingRangeWithExplicitEmptyStartAtEndKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-leading-end-key-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("later"), 10, 0))
	require.NoError(t, st.PutAt(ctx, nil, []byte("empty"), 20, 0))

	res, err := st.ExportVersions(ctx, ExportVersionsOptions{
		StartKey:    []byte{},
		EndKey:      []byte("b"),
		MaxVersions: 10,
	})
	require.NoError(t, err)
	require.True(t, res.Done)
	require.Equal(t, []MVCCVersion{{
		Key:      []byte{},
		CommitTS: 20,
		Value:    []byte("empty"),
	}}, res.Versions)
}

func TestPebbleExportExcludesOutOfRangeVersionsFromScanBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	for ts := uint64(1); ts <= 3; ts++ {
		require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("outside"), ts, 0))
	}
	require.NoError(t, st.PutAt(ctx, []byte("c"), bytes.Repeat([]byte("x"), defaultSparseExportMaxScannedBytes), 10, 0))
	require.NoError(t, st.PutAt(ctx, nil, []byte("empty"), 20, 0))
	for _, budget := range []uint64{0, 1, defaultSparseExportMaxScannedBytes} {
		result, err := st.ExportVersions(ctx, ExportVersionsOptions{EndKey: []byte("a"), MaxVersions: 10, MaxScannedBytes: budget})
		require.NoError(t, err)
		require.Equal(t, []MVCCVersion{{Key: []byte{}, CommitTS: 20, Value: []byte("empty")}}, result.Versions)
		require.Equal(t, versionExportSize(nil, encodedValueLen(len("empty"))), result.ScannedBytes)
	}
}

func TestProbeWriterRegistryRow(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st, key, value := newMigrationRegistryStore(t, dir)
	require.NoError(t, st.Close())

	got, found, err := ProbeWriterRegistryRow(dir, key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, value, got)

	got, found, err = ProbeWriterRegistryRow(dir, encryption.RegistryKey(1, 3))
	require.NoError(t, err)
	require.False(t, found)
	require.Nil(t, got)

	badSeparator := bytes.Clone(key)
	badSeparator[len(encryption.WriterRegistryPrefix)+4] = '#'
	badPrefix := bytes.Clone(key)
	badPrefix[0] ^= 1
	for name, invalid := range map[string][]byte{
		"ordinary MVCC row":     pebbleMemComparableKeys.point([]byte("ordinary"), 10),
		"other metadata":        metaLastCommitTSBytes,
		"physical registry key": OfflineMVCCMetadataKey(key),
		"empty key":             nil,
		"wrong separator":       badSeparator,
		"wrong prefix":          badPrefix,
		"short key":             key[:len(key)-1],
		"long key":              append(bytes.Clone(key), 0),
	} {
		t.Run(name, func(t *testing.T) {
			// The existing DB could hide an open before validation. A
			// missing DB must not acquire even the sibling restore lock.
			parent := t.TempDir()
			empty := t.TempDir()
			for _, target := range []string{dir, empty, filepath.Join(parent, "missing")} {
				got, found, err := ProbeWriterRegistryRow(target, invalid)
				require.ErrorContains(t, err, "invalid writer registry key")
				require.False(t, found)
				require.Nil(t, got)
			}
			for _, root := range []string{parent, empty} {
				entries, err := os.ReadDir(root)
				require.NoError(t, err)
				require.Empty(t, entries)
			}
			_, err := os.Lstat(empty + ".restore.lock")
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func TestPebbleRestoreValidatesWriterRegistryRow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		truncate  bool
		existing  bool
		wantErr   error
		wantValue string
		wantTS    uint64
	}{
		{name: "valid", wantValue: "incoming", wantTS: 11},
		{name: "truncated", truncate: true, wantErr: encryption.ErrRegistryValueMalformed, wantValue: "original", wantTS: 5},
		{name: "truncated over existing row", truncate: true, existing: true, wantErr: encryption.ErrRegistryValueMalformed, wantValue: "original", wantTS: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			src, key, value := newMigrationRegistryStore(t, t.TempDir())
			// The versioned user row and metadata row share logical bytes.
			// The normalized key of the user row also has an MVCC suffix.
			userKey := bytes.Clone(key)
			require.NoError(t, src.PutAt(ctx, userKey, []byte("incoming"), 11, 0))
			wantRow := value
			if tc.truncate {
				registry, err := WriterRegistryFor(src)
				require.NoError(t, err)
				require.NoError(t, registry.SetRegistryRow(key, value[:len(value)-1]))
				wantRow = nil
			}
			raw, snap := snapshotBytesForTest(t, src)
			require.NoError(t, snap.Close())

			dst := openSSTSnapshotTestStore(t, t.TempDir())
			require.NoError(t, dst.PutAt(ctx, userKey, []byte("original"), 5, 0))
			if tc.existing {
				// Use the same key but a later epoch to distinguish the
				// destination row from both deletion and replacement.
				registry, err := WriterRegistryFor(dst)
				require.NoError(t, err)
				wantRow = encryption.EncodeRegistryValue(encryption.RegistryValue{
					FullNodeID: 2, FirstSeenLocalEpoch: 1, LastSeenLocalEpoch: 5,
				})
				require.NoError(t, registry.SetRegistryRow(key, wantRow))
				before, found, err := registry.GetRegistryRow(key)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, wantRow, before)
			}
			require.ErrorIs(t, dst.Restore(bytes.NewReader(raw)), tc.wantErr)

			require.Equal(t, tc.wantTS, dst.LastCommitTS())
			got, err := dst.GetAt(ctx, userKey, 11)
			require.NoError(t, err)
			require.Equal(t, []byte(tc.wantValue), got)
			registry, err := WriterRegistryFor(dst)
			require.NoError(t, err)
			row, found, err := registry.GetRegistryRow(key)
			require.NoError(t, err)
			require.Equal(t, wantRow != nil, found)
			require.Equal(t, wantRow, row)
		})
	}
}

func TestImportVersionsIdempotencyAndMetadata(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		first := ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("c1"),
			Versions: []MVCCVersion{
				{Key: []byte("ttl"), CommitTS: 20, Value: []byte("v20"), ExpireAt: 50},
				{Key: []byte("gone"), CommitTS: 30, Tombstone: true},
			},
		}
		res, err := st.ImportVersions(ctx, first)
		require.NoError(t, err)
		require.Equal(t, []byte("c1"), res.AckedCursor)
		require.Equal(t, uint64(30), res.MaxImportedTS)
		require.False(t, res.Duplicate)
		require.Equal(t, uint64(30), st.LastCommitTS())
		floor, err := st.MigrationHLCFloor(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(30), floor)

		val, err := st.GetAt(ctx, []byte("ttl"), 25)
		require.NoError(t, err)
		require.Equal(t, []byte("v20"), val)
		_, err = st.GetAt(ctx, []byte("ttl"), 55)
		require.ErrorIs(t, err, ErrKeyNotFound)
		_, err = st.GetAt(ctx, []byte("gone"), 35)
		require.ErrorIs(t, err, ErrKeyNotFound)

		dup := first
		dup.Cursor = []byte("changed")
		dup.Versions = []MVCCVersion{{Key: []byte("ttl"), CommitTS: 40, Value: []byte("bad")}}
		res, err = st.ImportVersions(ctx, dup)
		require.NoError(t, err)
		require.True(t, res.Duplicate)
		require.Equal(t, []byte("c1"), res.AckedCursor)
		val, err = st.GetAt(ctx, []byte("ttl"), 45)
		require.NoError(t, err)
		require.Equal(t, []byte("v20"), val)

		_, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  3,
			Cursor:    []byte("gap"),
			Versions:  []MVCCVersion{{Key: []byte("gap"), CommitTS: 60, Value: []byte("bad")}},
		})
		require.ErrorIs(t, err, ErrImportBatchGap)
		_, err = st.GetAt(ctx, []byte("gap"), 60)
		require.ErrorIs(t, err, ErrKeyNotFound)

		res, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  2,
			Cursor:    []byte("c2"),
		})
		require.NoError(t, err)
		require.Equal(t, []byte("c2"), res.AckedCursor)
		require.Zero(t, res.MaxImportedTS)
		require.Equal(t, uint64(30), st.LastCommitTS())
		floor, err = st.MigrationHLCFloor(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(30), floor)
	})
}

func TestRetireMigrationRemovesOnlySelectedJobMetadata(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		seedPromotionState(t, ctx, st, 1, []byte("stage|job1|"), []byte("job1-promoted"))
		seedPromotionState(t, ctx, st, 2, []byte("stage|job2|"), []byte("job2-promoted"))

		_, err := st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("job1-bracket2"),
			Versions:  []MVCCVersion{{Key: []byte("job1-a"), CommitTS: 10, Value: []byte("v10")}},
		})
		require.NoError(t, err)
		_, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 3,
			BatchSeq:  1,
			Cursor:    []byte("job1-bracket3"),
			Versions:  []MVCCVersion{{Key: []byte("job1-b"), CommitTS: 20, Value: []byte("v20")}},
		})
		require.NoError(t, err)
		_, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     2,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("job2-bracket2"),
			Versions:  []MVCCVersion{{Key: []byte("job2-a"), CommitTS: 30, Value: []byte("v30")}},
		})
		require.NoError(t, err)

		floor, err := st.MigrationHLCFloor(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(20), floor)
		floor, err = st.MigrationHLCFloor(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, uint64(30), floor)

		require.NoError(t, st.RetireMigration(ctx, 1))

		floor, err = st.MigrationHLCFloor(ctx, 1)
		require.NoError(t, err)
		require.Zero(t, floor)
		floor, err = st.MigrationHLCFloor(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, uint64(30), floor)
		stateReader, ok := st.(MigrationPromotionStateReader)
		require.True(t, ok)
		_, ok = migrationPromotionState(t, ctx, stateReader, 1)
		require.False(t, ok)
		state, ok := migrationPromotionState(t, ctx, stateReader, 2)
		require.True(t, ok)
		require.True(t, state.Done)
		require.Equal(t, uint64(1), state.PromotedRows)

		res, err := st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("job1-new"),
			Versions:  []MVCCVersion{{Key: []byte("job1-new"), CommitTS: 40, Value: []byte("v40")}},
		})
		require.NoError(t, err)
		require.False(t, res.Duplicate)
		require.Equal(t, []byte("job1-new"), res.AckedCursor)

		res, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     2,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("job2-changed"),
		})
		require.NoError(t, err)
		require.True(t, res.Duplicate)
		require.Equal(t, []byte("job2-bracket2"), res.AckedCursor)

		val, err := st.GetAt(ctx, []byte("job1-a"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("v10"), val)
		val, err = st.GetAt(ctx, []byte("job1-b"), 20)
		require.NoError(t, err)
		require.Equal(t, []byte("v20"), val)
	})
}

func seedPromotionState(t *testing.T, ctx context.Context, st MVCCStore, jobID uint64, prefix []byte, target []byte) {
	t.Helper()
	promoter, ok := st.(MigrationPromoter)
	require.True(t, ok)
	require.NoError(t, st.PutAt(ctx, append(bytes.Clone(prefix), 'k'), []byte("v"), 10+jobID, 0))
	result, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       jobID,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey: func(staged []byte) ([]byte, bool) {
			return target, bytes.HasPrefix(staged, prefix)
		},
	})
	require.NoError(t, err)
	require.True(t, result.Done)
}

func migrationPromotionState(t *testing.T, ctx context.Context, reader MigrationPromotionStateReader, jobID uint64) (PromotionState, bool) {
	t.Helper()
	state, ok, err := reader.MigrationPromotionState(ctx, jobID)
	require.NoError(t, err)
	return state, ok
}

func TestPebbleImportMetadataPersistsAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-import-persist-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("persisted"),
		Versions:  []MVCCVersion{{Key: []byte("k"), CommitTS: 99, Value: []byte("v")}},
	})
	require.NoError(t, err)
	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	floor, err := reopened.MigrationHLCFloor(ctx, 9)
	require.NoError(t, err)
	require.Equal(t, uint64(99), floor)
	res, err := reopened.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("different"),
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("persisted"), res.AckedCursor)
}

func TestPebbleRetireMigrationPersistsAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-retire-persist-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("retired"),
		Versions:  []MVCCVersion{{Key: []byte("retired-k"), CommitTS: 99, Value: []byte("v99")}},
	})
	require.NoError(t, err)
	_, err = st.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     10,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("kept"),
		Versions:  []MVCCVersion{{Key: []byte("kept-k"), CommitTS: 109, Value: []byte("v109")}},
	})
	require.NoError(t, err)
	seedPromotionState(t, ctx, st, 9, []byte("stage|job9|"), []byte("job9-promoted"))
	seedPromotionState(t, ctx, st, 10, []byte("stage|job10|"), []byte("job10-promoted"))
	require.NoError(t, st.RetireMigration(ctx, 9))
	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	floor, err := reopened.MigrationHLCFloor(ctx, 9)
	require.NoError(t, err)
	require.Zero(t, floor)
	floor, err = reopened.MigrationHLCFloor(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(109), floor)
	stateReader, ok := reopened.(MigrationPromotionStateReader)
	require.True(t, ok)
	_, ok = migrationPromotionState(t, ctx, stateReader, 9)
	require.False(t, ok)
	state, ok := migrationPromotionState(t, ctx, stateReader, 10)
	require.True(t, ok)
	require.True(t, state.Done)
	require.Equal(t, uint64(1), state.PromotedRows)

	res, err := reopened.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     9,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("retired-fresh"),
	})
	require.NoError(t, err)
	require.False(t, res.Duplicate)
	require.Equal(t, []byte("retired-fresh"), res.AckedCursor)

	res, err = reopened.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     10,
		BracketID: 4,
		BatchSeq:  1,
		Cursor:    []byte("kept-changed"),
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("kept"), res.AckedCursor)
}

func TestPebbleSnapshotPreservesMigrationMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srcDir, err := os.MkdirTemp("", "migration-snapshot-src-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(srcDir)) })
	src, err := NewPebbleStore(srcDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, src.Close()) })

	_, err = src.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("stale"),
		Versions:  []MVCCVersion{{Key: []byte("snapshotted"), CommitTS: 50, Value: []byte("v50")}},
	})
	require.NoError(t, err)
	snap, err := src.Snapshot()
	require.NoError(t, err)
	raw := snapshotBytes(t, snap)
	require.NoError(t, snap.Close())

	dstDir, err := os.MkdirTemp("", "migration-snapshot-dst-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dstDir)) })
	dst, err := NewPebbleStore(dstDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	require.NoError(t, dst.Restore(bytes.NewReader(raw)))

	val, err := dst.GetAt(ctx, []byte("snapshotted"), 50)
	require.NoError(t, err)
	require.Equal(t, []byte("v50"), val)
	floor, err := dst.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(50), floor)

	res, err := dst.ImportVersions(ctx, ImportVersionsOptions{
		JobID:     7,
		BracketID: 3,
		BatchSeq:  1,
		Cursor:    []byte("fresh"),
		Versions:  []MVCCVersion{{Key: []byte("fresh"), CommitTS: 60, Value: []byte("v60")}},
	})
	require.NoError(t, err)
	require.True(t, res.Duplicate)
	require.Equal(t, []byte("stale"), res.AckedCursor)
	_, err = dst.GetAt(ctx, []byte("fresh"), 60)
	require.ErrorIs(t, err, ErrKeyNotFound)
}

// A migration driver that leaves MaxVersions unset must not be told the
// bracket is complete. Answering Done for a zero budget lets it record a
// non-empty range as fully copied and proceed to cutover without moving a
// single version.
func TestExportVersionsRejectsZeroVersionBudget(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("v"), 10, 0))

		for _, budget := range []int{0, -1} {
			got, err := st.ExportVersions(ctx, ExportVersionsOptions{
				MaxVersions:          budget,
				MaxCommitTSInclusive: 100,
				EndKey:               []byte("z"),
			})
			require.ErrorIs(t, err, ErrInvalidExportBudget, "budget %d", budget)
			require.False(t, got.Done, "a refused export must not report completion")
			require.Empty(t, got.Versions)
		}
	})
}

func TestExportVersionsAppliesTimestampBoundBeforeAcceptVersion(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("eligible"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("too-new"), 30, 0))
		accepted := false

		result, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxCommitTSInclusive: 25,
			MaxVersions:          1,
			AcceptVersion: func(_ []byte, _ []byte) bool {
				if accepted {
					return false
				}
				accepted = true
				return true
			},
		})
		require.NoError(t, err)
		require.Equal(t, []MVCCVersion{{Key: []byte("k"), CommitTS: 20, Value: []byte("eligible")}}, result.Versions)
	})
}

func TestExportVersionsSkippedCursorBeforeStartResumesAtStartKey(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("a10"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("m"), []byte("m20"), 20, 0))

		res, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("m"),
			EndKey:      []byte("z"),
			Cursor:      encodeExportCursor([]byte("a"), 10, exportCursorTagSkippedKey),
			MaxVersions: 10,
		})
		if _, disk := st.(*pebbleStore); disk {
			require.ErrorIs(t, err, ErrInvalidExportCursor)
			return
		}
		require.NoError(t, err)
		require.True(t, res.Done)
		require.Equal(t, []MVCCVersion{{Key: []byte("m"), CommitTS: 20, Value: []byte("m20")}}, res.Versions)
	})
}

func TestValidateExportCursorForRangeRejectsSkippedCursorInsideRange(t *testing.T) {
	t.Parallel()

	err := ValidateExportCursorForRange(
		encodeExportCursor([]byte("stage|k"), 10, exportCursorTagSkippedKey),
		[]byte("stage|"),
		PrefixScanEnd([]byte("stage|")),
	)
	require.ErrorIs(t, err, ErrInvalidExportCursor)

	err = ValidateExportCursorForRange(
		encodeExportCursor([]byte("outside|k"), 10, exportCursorTagSkippedKey),
		[]byte("stage|"),
		PrefixScanEnd([]byte("stage|")),
	)
	require.NoError(t, err)
}

func TestValidatePromotionCursorForRangeAcceptsOnlyEmittedPositions(t *testing.T) {
	t.Parallel()

	prefix := []byte("stage|")
	key := []byte("stage|k")
	for _, tc := range []struct {
		name    string
		cursor  []byte
		wantErr bool
	}{
		{name: "empty cursor"},
		{name: "emitted cursor", cursor: encodeExportCursor(key, 10, exportCursorTagEmitted)},
		{name: "scanned cursor", cursor: encodeExportCursor(key, 10, exportCursorTagScanned), wantErr: true},
		{name: "pruned-key cursor", cursor: encodeExportCursor(key, 10, exportCursorTagPrunedKey), wantErr: true},
		{name: "skipped-key cursor", cursor: encodeExportCursor(key, 10, exportCursorTagSkippedKey), wantErr: true},
		{name: "emitted cursor outside range", cursor: encodeExportCursor([]byte("other|k"), 10, exportCursorTagEmitted), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := ValidatePromotionCursorForRange(tc.cursor, prefix, PrefixScanEnd(prefix))
			if tc.wantErr {
				require.ErrorIs(t, err, ErrInvalidExportCursor)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestPromoteVersionsMovesStagedVersionsAndDeletesStagedRows(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		stateReader, ok := st.(MigrationPromotionStateReader)
		require.True(t, ok)

		stage := func(raw string) []byte {
			return append([]byte("stage|"), []byte(raw)...)
		}
		targetKey := func(staged []byte) ([]byte, bool) {
			return bytes.TrimPrefix(staged, []byte("stage|")), bytes.HasPrefix(staged, []byte("stage|"))
		}
		prefix := []byte("stage|")

		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("old"), 5, 0))
		require.NoError(t, st.PutAt(ctx, stage("k"), []byte("v10"), 10, 0))
		require.NoError(t, st.PutWithTTLAt(ctx, stage("k"), []byte("v20"), 20, 55))
		require.NoError(t, st.DeleteAt(ctx, stage("k"), 30))
		require.NoError(t, st.PutAt(ctx, stage("z"), []byte("z15"), 15, 0))

		first, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
			JobID:       99,
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 2,
			TargetKey:   targetKey,
		})
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Equal(t, uint64(2), first.PromotedRows)
		require.Equal(t, uint64(2), first.TotalPromotedRows)
		require.Equal(t, uint64(30), first.MaxPromotedTS)
		require.NotEmpty(t, first.NextCursor)
		state, ok, err := stateReader.MigrationPromotionState(ctx, 99)
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, state.Done)
		require.Equal(t, first.NextCursor, state.Cursor)
		require.Equal(t, uint64(2), state.PromotedRows)
		require.Equal(t, uint64(30), state.MaxPromotedTS)

		got, err := st.GetAt(ctx, []byte("k"), 25)
		require.NoError(t, err)
		require.Equal(t, []byte("v20"), got)
		_, err = st.GetAt(ctx, []byte("k"), 35)
		require.ErrorIs(t, err, ErrKeyNotFound)

		stagedLeft, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.Equal(t, []MVCCVersion{
			{Key: stage("k"), CommitTS: 10, Value: []byte("v10")},
			{Key: stage("z"), CommitTS: 15, Value: []byte("z15")},
		}, stagedLeft.Versions)

		second, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
			JobID:       99,
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 10,
			TargetKey:   targetKey,
		})
		require.NoError(t, err)
		require.True(t, second.Done)
		require.Empty(t, second.NextCursor)
		require.Equal(t, uint64(2), second.PromotedRows)
		require.Equal(t, uint64(4), second.TotalPromotedRows)
		require.Equal(t, uint64(30), second.MaxPromotedTS)
		state, ok, err = stateReader.MigrationPromotionState(ctx, 99)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, state.Done)
		require.Empty(t, state.Cursor)
		require.Equal(t, uint64(4), state.PromotedRows)
		require.Equal(t, uint64(30), state.MaxPromotedTS)

		retry, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
			JobID:       99,
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 10,
			TargetKey:   targetKey,
		})
		require.NoError(t, err)
		require.True(t, retry.Done)
		require.Zero(t, retry.PromotedRows)
		require.Equal(t, uint64(4), retry.TotalPromotedRows)
		require.Equal(t, uint64(30), retry.MaxPromotedTS)

		got, err = st.GetAt(ctx, []byte("k"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("v10"), got)
		got, err = st.GetAt(ctx, []byte("z"), 15)
		require.NoError(t, err)
		require.Equal(t, []byte("z15"), got)

		stagedLeft, err = st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, stagedLeft.Done)
		require.Empty(t, stagedLeft.Versions)
	})
}

func TestPromoteVersionsIgnoresClientCursorWhenStateMissing(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		stateReader, ok := st.(MigrationPromotionStateReader)
		require.True(t, ok)

		stage := func(raw string) []byte {
			return append([]byte("stage|"), []byte(raw)...)
		}
		targetKey := func(staged []byte) ([]byte, bool) {
			return bytes.TrimPrefix(staged, []byte("stage|")), bytes.HasPrefix(staged, []byte("stage|"))
		}
		prefix := []byte("stage|")

		require.NoError(t, st.PutAt(ctx, stage("a"), []byte("a10"), 10, 0))
		require.NoError(t, st.PutAt(ctx, stage("z"), []byte("z20"), 20, 0))
		staleCursor := encodeExportCursor(stage("m"), 1, exportCursorTagEmitted)

		result, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
			JobID:       202,
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			Cursor:      staleCursor,
			MaxVersions: 10,
			TargetKey:   targetKey,
		})
		require.NoError(t, err)
		require.True(t, result.Done)
		require.Equal(t, uint64(2), result.PromotedRows)
		require.Equal(t, uint64(2), result.TotalPromotedRows)

		state, ok, err := stateReader.MigrationPromotionState(ctx, 202)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, state.Done)
		require.Equal(t, uint64(2), state.PromotedRows)
		require.Equal(t, uint64(20), state.MaxPromotedTS)

		got, err := st.GetAt(ctx, []byte("a"), 10)
		require.NoError(t, err)
		require.Equal(t, []byte("a10"), got)
		got, err = st.GetAt(ctx, []byte("z"), 20)
		require.NoError(t, err)
		require.Equal(t, []byte("z20"), got)
		stagedLeft, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    prefix,
			EndKey:      PrefixScanEnd(prefix),
			MaxVersions: 10,
		})
		require.NoError(t, err)
		require.True(t, stagedLeft.Done)
		require.Empty(t, stagedLeft.Versions)
	})
}

func TestPebblePromoteVersionsAdvancesLastCommitTS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	closed := false
	t.Cleanup(func() {
		if !closed {
			require.NoError(t, st.Close())
		}
	})
	ps, ok := st.(*pebbleStore)
	require.True(t, ok)

	stage := func(raw string) []byte {
		return append([]byte("stage|"), []byte(raw)...)
	}
	targetKey := func(staged []byte) ([]byte, bool) {
		return bytes.TrimPrefix(staged, []byte("stage|")), bytes.HasPrefix(staged, []byte("stage|"))
	}
	prefix := []byte("stage|")

	const promotedTS uint64 = 100
	require.NoError(t, ps.db.Set(pebbleMemComparableKeys.point(stage("k"), promotedTS), encodeValue([]byte("v100"), false, 0, encStateCleartext), pebble.NoSync))
	require.Zero(t, ps.LastCommitTS())

	result, err := ps.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       101,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, result.Done)
	require.Equal(t, uint64(1), result.PromotedRows)
	require.Equal(t, promotedTS, result.MaxPromotedTS)
	require.Equal(t, promotedTS, ps.LastCommitTS())
	state, ok, err := ps.MigrationPromotionState(ctx, 101)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, promotedTS, state.MaxPromotedTS)

	metaTS, err := readPebbleUint64(ps.db, ps.keys.meta(metaLastCommitTSBytes))
	require.NoError(t, err)
	require.Equal(t, promotedTS, metaTS)
	val, err := ps.GetAt(ctx, []byte("k"), ps.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, []byte("v100"), val)

	require.NoError(t, st.Close())
	closed = true
	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	require.Equal(t, promotedTS, reopened.LastCommitTS())
	val, err = reopened.GetAt(ctx, []byte("k"), reopened.LastCommitTS())
	require.NoError(t, err)
	require.Equal(t, []byte("v100"), val)
	reopenedPromoter, ok := reopened.(MigrationPromoter)
	require.True(t, ok)
	retry, err := reopenedPromoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       101,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.True(t, retry.Done)
	require.Zero(t, retry.PromotedRows)
	require.Equal(t, uint64(1), retry.TotalPromotedRows)
	require.Equal(t, promotedTS, retry.MaxPromotedTS)
}

func TestPromotionStateCodecPreservesMaxPromotedTS(t *testing.T) {
	t.Parallel()

	state := PromotionState{
		Cursor:        []byte("cursor"),
		Done:          true,
		PromotedRows:  7,
		MaxPromotedTS: 42,
		LastError:     "boom",
	}
	decoded, ok := decodePromotionState(encodePromotionState(state))
	require.True(t, ok)
	require.Equal(t, state, decoded)

	old := []byte{migrationPromotionDoneFlag}
	old = binary.BigEndian.AppendUint64(old, 3)
	old = binary.AppendUvarint(old, lenAsUint64(len("old-cursor")))
	old = append(old, "old-cursor"...)
	old = binary.AppendUvarint(old, lenAsUint64(len("old-error")))
	old = append(old, "old-error"...)
	decoded, ok = decodePromotionState(old)
	require.True(t, ok)
	require.True(t, decoded.Done)
	require.Equal(t, uint64(3), decoded.PromotedRows)
	require.Zero(t, decoded.MaxPromotedTS)
	require.Equal(t, []byte("old-cursor"), decoded.Cursor)
	require.Equal(t, "old-error", decoded.LastError)
}

func TestPebbleRestoreStreamingSnapshotPreservesMigrationPromotionState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := NewMVCCStore()
	promoter, ok := src.(MigrationPromoter)
	require.True(t, ok)

	prefix := []byte("stage|")
	targetKey := func(staged []byte) ([]byte, bool) {
		return bytes.TrimPrefix(staged, prefix), bytes.HasPrefix(staged, prefix)
	}
	require.NoError(t, src.PutAt(ctx, []byte("stage|a"), []byte("va"), 100, 0))
	require.NoError(t, src.PutAt(ctx, []byte("stage|b"), []byte("vb"), 110, 0))

	first, err := promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       12,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 1,
		TargetKey:   targetKey,
	})
	require.NoError(t, err)
	require.False(t, first.Done)
	require.Equal(t, uint64(1), first.TotalPromotedRows)

	snap, err := src.Snapshot()
	require.NoError(t, err)
	raw := snapshotBytes(t, snap)
	require.NoError(t, snap.Close())

	dstDir, err := os.MkdirTemp("", "migration-streaming-snapshot-dst-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dstDir)) })
	dst, err := NewPebbleStore(dstDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	require.NoError(t, dst.Restore(bytes.NewReader(raw)))

	dstPromoter, ok := any(dst).(MigrationPromoter)
	require.True(t, ok)
	stateReader, ok := any(dst).(MigrationPromotionStateReader)
	require.True(t, ok)
	state, ok, err := stateReader.MigrationPromotionState(ctx, 12)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, state.Done)
	require.Equal(t, first.NextCursor, state.Cursor)
	require.Equal(t, uint64(1), state.PromotedRows)
	require.Equal(t, uint64(100), state.MaxPromotedTS)

	_, err = dstPromoter.PromoteVersions(ctx, PromoteVersionsOptions{
		JobID:       12,
		StartKey:    prefix,
		EndKey:      PrefixScanEnd(prefix),
		MaxVersions: 10,
		TargetKey:   targetKey,
	})
	require.ErrorIs(t, err, ErrExportOrderChanged)
}

func TestExportVersionsSplitsBeforeOverflowingTheByteBudget(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()

		small := bytes.Repeat([]byte("s"), 1<<10)
		large := bytes.Repeat([]byte("l"), 8<<10)
		require.NoError(t, st.PutAt(ctx, []byte("a"), small, 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("b"), large, 11, 0))

		opts := ExportVersionsOptions{
			MaxVersions:          16,
			MaxBytes:             4 << 10,
			MaxCommitTSInclusive: 100,
			EndKey:               []byte("z"),
		}
		first, err := st.ExportVersions(ctx, opts)
		require.NoError(t, err)
		require.False(t, first.Done)
		require.Len(t, first.Versions, 1, "the oversized row must not join this page")
		require.Equal(t, []byte("a"), first.Versions[0].Key)
		require.LessOrEqual(t, first.ExportedBytes, opts.MaxBytes, "the page stays inside its budget")

		opts.Cursor = first.NextCursor
		second, err := st.ExportVersions(ctx, opts)
		require.NoError(t, err)
		require.Len(t, second.Versions, 1, "the oversized row goes out alone")
		require.Equal(t, []byte("b"), second.Versions[0].Key)
		require.Equal(t, large, second.Versions[0].Value)
	})
}

func TestExportVersionsEmitsSingleOversizedRow(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()

		huge := bytes.Repeat([]byte("h"), 8<<10)
		require.NoError(t, st.PutAt(ctx, []byte("a"), huge, 10, 0))

		got, err := st.ExportVersions(ctx, ExportVersionsOptions{
			MaxVersions:          16,
			MaxBytes:             1 << 10,
			MaxCommitTSInclusive: 100,
			EndKey:               []byte("z"),
		})
		require.NoError(t, err)
		require.Len(t, got.Versions, 1)
		require.Equal(t, huge, got.Versions[0].Value)
	})
}

func TestExportVersionsReadTSPreservesCompactionErrors(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("k"), []byte("v10"), 10, 0))
		retention, ok := st.(RetentionController)
		require.True(t, ok)
		retention.SetMinRetainedTS(20)

		_, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:             []byte("k"),
			EndKey:               []byte("l"),
			MaxCommitTSInclusive: 15,
			ReadTS:               15,
			MaxVersions:          10,
		})
		require.ErrorIs(t, err, ErrReadTSCompacted)

		_, err = st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:             []byte("k"),
			EndKey:               []byte("l"),
			MaxCommitTSInclusive: 15,
			MaxVersions:          10,
		})
		require.ErrorIs(t, err, ErrReadTSCompacted)

		result, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:             []byte("k"),
			EndKey:               []byte("l"),
			MaxCommitTSInclusive: 25,
			MaxVersions:          10,
		})
		require.NoError(t, err)
		require.Len(t, result.Versions, 1)
	})
}

func TestMigrationImportMetadataPresentClearsWithMigrationState(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		reader, ok := st.(MigrationImportMetadataReader)
		require.True(t, ok)
		cleaner, ok := st.(MigrationCleaner)
		require.True(t, ok)

		present, err := reader.MigrationImportMetadataPresent(ctx, 1)
		require.NoError(t, err)
		require.False(t, present)
		_, err = st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     1,
			BracketID: 2,
			BatchSeq:  1,
			Cursor:    []byte("ack-only"),
		})
		require.NoError(t, err)
		present, err = reader.MigrationImportMetadataPresent(ctx, 1)
		require.NoError(t, err)
		require.True(t, present)
		present, err = reader.MigrationImportMetadataPresent(ctx, 2)
		require.NoError(t, err)
		require.False(t, present)

		require.NoError(t, cleaner.ClearMigrationState(ctx, 1, 0))
		present, err = reader.MigrationImportMetadataPresent(ctx, 1)
		require.NoError(t, err)
		require.False(t, present)
	})
}

func TestTargetStagedReadinessStatePersistsAndIsCloned(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		writer, ok := st.(MigrationTargetReadinessWriter)
		require.True(t, ok)
		reader, ok := st.(MigrationTargetReadinessReader)
		require.True(t, ok)

		state := TargetStagedReadinessState{
			JobID:                  9,
			RouteStart:             []byte("a"),
			RouteEnd:               []byte("z"),
			ExpectedCutoverVersion: 12,
			MigrationJobID:         9,
			MinWriteTSExclusive:    100,
			Armed:                  true,
		}
		require.NoError(t, writer.ApplyTargetStagedReadiness(ctx, state))

		states, err := reader.MigrationTargetReadinessStates(ctx)
		require.NoError(t, err)
		require.Equal(t, []TargetStagedReadinessState{state}, states)

		states[0].RouteStart[0] = 'x'
		states, err = reader.MigrationTargetReadinessStates(ctx)
		require.NoError(t, err)
		require.Equal(t, []byte("a"), states[0].RouteStart)

		updated := state
		updated.MinWriteTSExclusive = 101
		updated.RouteStart = []byte("b")
		require.NoError(t, writer.ApplyTargetStagedReadiness(ctx, updated))

		states, err = reader.MigrationTargetReadinessStates(ctx)
		require.NoError(t, err)
		require.Equal(t, []TargetStagedReadinessState{updated}, states)

		exported, err := st.ExportVersions(ctx, ExportVersionsOptions{
			StartKey:    []byte("!"),
			EndKey:      []byte("~"),
			MaxVersions: 100,
		})
		require.NoError(t, err)
		require.Empty(t, exported.Versions)
	})
}

func TestTargetStagedReadinessRejectsArmedStateWithoutWriteFloor(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		writer, ok := st.(MigrationTargetReadinessWriter)
		require.True(t, ok)

		err := writer.ApplyTargetStagedReadiness(context.Background(), TargetStagedReadinessState{
			JobID:                  9,
			RouteStart:             []byte("a"),
			RouteEnd:               []byte("z"),
			ExpectedCutoverVersion: 12,
			MigrationJobID:         9,
			Armed:                  true,
		})
		require.ErrorContains(t, err, "min_write_ts_exclusive")
	})
}

func TestPebbleTargetStagedReadinessPersistsAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-ready-persist-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	state := TargetStagedReadinessState{
		JobID:                  11,
		RouteStart:             []byte("m"),
		RouteEnd:               nil,
		ExpectedCutoverVersion: 22,
		MigrationJobID:         11,
		MinWriteTSExclusive:    333,
		Armed:                  true,
	}
	writer, ok := st.(MigrationTargetReadinessWriter)
	require.True(t, ok)
	require.NoError(t, writer.ApplyTargetStagedReadiness(ctx, state))
	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	reader, ok := reopened.(MigrationTargetReadinessReader)
	require.True(t, ok)
	states, err := reader.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []TargetStagedReadinessState{state}, states)
}

func TestPebbleTargetStagedReadinessIgnoresNonRecordPrefixKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "migration-ready-prefix-*")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	state := TargetStagedReadinessState{
		JobID:                  11,
		RouteStart:             []byte("m"),
		RouteEnd:               nil,
		ExpectedCutoverVersion: 22,
		MigrationJobID:         11,
		MinWriteTSExclusive:    333,
		Armed:                  true,
	}
	writer, ok := st.(MigrationTargetReadinessWriter)
	require.True(t, ok)
	require.NoError(t, writer.ApplyTargetStagedReadiness(ctx, state))
	pebbleStore, ok := st.(*pebbleStore)
	require.True(t, ok)
	junkKey := append([]byte(migrationReadyPrefix), []byte("side-record")...)
	require.NoError(t, pebbleStore.db.Set(junkKey, []byte("not-readiness-state"), pebbleStore.directApplyWriteOpts()))
	require.NoError(t, st.Close())

	reopened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	reader, ok := reopened.(MigrationTargetReadinessReader)
	require.True(t, ok)
	states, err := reader.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []TargetStagedReadinessState{state}, states)
}

func TestCleanupVersionsRemovesOnlySelectedCommittedVersions(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("v1"), 10, 0))
		require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("v2"), 20, 0))
		require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("keep"), 10, 0))

		cleaner, ok := st.(MigrationCleaner)
		require.True(t, ok)
		first, err := cleaner.CleanupVersions(ctx, CleanupVersionsOptions{
			JobID:       1,
			StartKey:    []byte("a"),
			EndKey:      []byte("b"),
			MaxCommitTS: 10,
			MaxVersions: 1,
			MaxBytes:    1 << 20,
		})
		require.NoError(t, err)
		require.Equal(t, uint64(1), first.DeletedRows)

		value, err := st.GetAt(ctx, []byte("a"), 20)
		require.NoError(t, err)
		require.Equal(t, []byte("v2"), value)
		_, err = st.GetAt(ctx, []byte("a"), 10)
		require.ErrorIs(t, err, ErrKeyNotFound)
		value, err = st.GetAt(ctx, []byte("b"), 20)
		require.NoError(t, err)
		require.Equal(t, []byte("keep"), value)
	})
}

func TestClearMigrationStateRemovesPerJobProofs(t *testing.T) {
	t.Parallel()
	runMigrationStoreSuite(t, func(t *testing.T, st MVCCStore) {
		ctx := context.Background()
		_, err := st.ImportVersions(ctx, ImportVersionsOptions{
			JobID:     7,
			BracketID: 1,
			BatchSeq:  1,
			Versions: []MVCCVersion{{
				Key:      []byte("!dist|migstage|row"),
				CommitTS: 50,
				Value:    []byte("v"),
			}},
		})
		require.NoError(t, err)
		writer, ok := st.(MigrationTargetReadinessWriter)
		require.True(t, ok)
		require.NoError(t, writer.ApplyTargetStagedReadiness(ctx, TargetStagedReadinessState{
			JobID:                  7,
			RouteStart:             []byte("a"),
			RouteEnd:               []byte("z"),
			ExpectedCutoverVersion: 2,
			MigrationJobID:         7,
			MinWriteTSExclusive:    50,
			Armed:                  true,
		}))

		cleaner, ok := st.(MigrationCleaner)
		require.True(t, ok)
		require.NoError(t, cleaner.ClearMigrationState(ctx, 7, 0))
		floor, err := st.MigrationHLCFloor(ctx, 7)
		require.NoError(t, err)
		require.Zero(t, floor)
		reader, ok := st.(MigrationTargetReadinessReader)
		require.True(t, ok)
		states, err := reader.MigrationTargetReadinessStates(ctx)
		require.NoError(t, err)
		for _, state := range states {
			require.NotEqual(t, uint64(7), state.JobID)
		}
	})
}

func TestPebbleMigrationApplyPathsAcquireApplyMuBeforeDBMu(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	pebble, ok := st.(*pebbleStore)
	require.True(t, ok)

	tests := []struct {
		name string
		run  func() error
	}{
		{
			name: "cleanup versions",
			run: func() error {
				_, cleanupErr := pebble.CleanupVersions(context.Background(), CleanupVersionsOptions{
					MaxVersions: 1,
				})
				return cleanupErr
			},
		},
		{
			name: "clear migration state",
			run: func() error {
				return pebble.ClearMigrationState(context.Background(), 1, 0)
			},
		},
		{
			name: "apply target readiness",
			run: func() error {
				return pebble.ApplyTargetStagedReadinessAt(context.Background(), TargetStagedReadinessState{
					JobID:                  2,
					RouteStart:             []byte("a"),
					RouteEnd:               []byte("z"),
					ExpectedCutoverVersion: 2,
					MigrationJobID:         2,
					MinWriteTSExclusive:    10,
					Armed:                  true,
				}, 1)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pebble.applyMu.Lock()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				done <- tt.run()
			}()
			<-started

			deadline := time.Now().Add(100 * time.Millisecond)
			dbRemainedAvailable := true
			for time.Now().Before(deadline) {
				runtime.Gosched()
				if !pebble.dbMu.TryLock() {
					dbRemainedAvailable = false
					break
				}
				pebble.dbMu.Unlock()
			}
			pebble.applyMu.Unlock()

			require.True(t, dbRemainedAvailable, "operation held dbMu while waiting for applyMu")
			require.NoError(t, <-done)
		})
	}
}
