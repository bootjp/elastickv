package store

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func openTestMemComparableStore(t testing.TB, keys pebbleKeyFormat, opts ...PebbleStoreOption) *pebbleStore {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "fsm.db")
	if keys == pebbleMemComparableKeys {
		require.NoError(t, writeSnapshotCandidate(dir, keys, false, func(db *pebble.DB) error {
			return keys.initializeEmptySnapshotDB(db)
		}))
	}
	s, err := newPebbleStoreInFormat(dir, keys, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s
}

func TestFreshMemComparableStorePublishesOverExistingEmptyDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "existing")
	require.NoError(t, os.Mkdir(dir, 0o750))
	before, err := os.Stat(dir)
	require.NoError(t, err)
	beforeOwner := testutil.RequireType[*syscall.Stat_t](t, before.Sys())
	groups, err := os.Getgroups()
	require.NoError(t, err)
	for _, group := range groups {
		if group == int(beforeOwner.Gid) || os.Chown(dir, -1, group) != nil {
			continue
		}
		before, err = os.Stat(dir)
		require.NoError(t, err)
		beforeOwner = testutil.RequireType[*syscall.Stat_t](t, before.Sys())
		t.Log("testing publication across different directory groups")
		break
	}
	st, err := NewPebbleStore(dir + string(os.PathSeparator))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	after, err := os.Stat(dir)
	require.NoError(t, err)
	require.False(t, os.SameFile(before, after), "the fully formatted database must be published from a sibling")
	require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
	afterOwner := testutil.RequireType[*syscall.Stat_t](t, after.Sys())
	require.Equal(t, beforeOwner.Uid, afterOwner.Uid)
	require.Equal(t, beforeOwner.Gid, afterOwner.Gid)
	format, err := readMigrationFormat(dir)
	require.NoError(t, err)
	require.Equal(t, mvccV2ComparerName, format.Format)
}

func TestMemComparableStoreSeekAcrossVersionsAndPrefixes(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	for ts := uint64(1); ts <= 128; ts++ {
		require.NoError(t, s.PutAt(ctx, []byte("a"), []byte(fmt.Sprint(ts)), ts, 0))
	}
	require.NoError(t, s.PutAt(ctx, []byte("a\x00"), []byte("extended"), 129, 0))
	require.NoError(t, s.PutAt(ctx, []byte("a\xff"), []byte("ttl"), 130, 135))
	require.NoError(t, s.PutAt(ctx, []byte("b"), []byte("deleted"), 131, 0))
	require.NoError(t, s.DeleteAt(ctx, []byte("b"), 132))
	require.NoError(t, s.PutAt(ctx, []byte("b\x00"), []byte("extension"), 133, 0))

	value, err := s.GetAt(ctx, []byte("a"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("10"), value)
	keys, err := s.ScanKeysAt(ctx, []byte("a"), []byte("c"), 10, 135)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("a"), []byte("a\x00"), []byte("b\x00")}, keys)

	rows, more, err := s.ScanAtPhysicalLimit(ctx, nil, nil, 10, 2, 133)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, rows, 2)
	require.Equal(t, []byte("a"), rows[0].Key)
	require.Equal(t, []byte("a\x00"), rows[1].Key)
	reverse, err := s.ReverseScanAt(ctx, []byte("a"), []byte("b"), 10, 133)
	require.NoError(t, err)
	require.Len(t, reverse, 3)
	require.Equal(t, []byte("a\xff"), reverse[0].Key)
	require.Equal(t, []byte("a\x00"), reverse[1].Key)
	require.Equal(t, []byte("a"), reverse[2].Key)
}

func TestMemComparablePointReadsExactKey(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	for _, row := range []struct {
		key, value string
		ts         uint64
	}{
		{"a", "early", 1},
		{"a\x00", "zero", 2},
		{"a\x00b", "nested", 3},
		{"a\xff", "high", 4},
		{"a", "late", 5},
	} {
		require.NoError(t, s.PutAt(ctx, []byte(row.key), []byte(row.value), row.ts, 0))
	}
	for _, row := range []struct {
		key, value string
		ts         uint64
	}{
		{"a", "early", 4},
		{"a", "late", 5},
		{"a\x00", "zero", 5},
		{"a\x00b", "nested", 5},
		{"a\xff", "high", 5},
	} {
		value, err := s.GetAt(ctx, []byte(row.key), row.ts)
		require.NoError(t, err)
		require.Equal(t, row.value, string(value))
	}
	batch, err := s.GetAtBatch(ctx, [][]byte{[]byte("a\xff"), []byte("a\x00b"), []byte("a"), []byte("a\x00"), []byte("a\x00\x00")}, 4)
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{"a": []byte("early"), "a\x00": []byte("zero"), "a\x00b": []byte("nested"), "a\xff": []byte("high")}, batch)
	exists, err := s.VersionExistsAtOrBefore(ctx, []byte("a\x00\x00"), 5)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestMemComparableStoreRaftBatchAndVersionGC(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	for ts := uint64(1); ts <= 110; ts++ {
		require.NoError(t, s.PutAt(ctx, []byte("a"), []byte(fmt.Sprint(ts)), ts, 0))
	}
	require.NoError(t, s.PutAt(ctx, []byte("a\xff\xff"), []byte("target"), 112, 0))
	controlKey := []byte(RaftControlMetadataPrefix + "format-test")

	err := s.ApplyRaftEntry(ctx, 3, func(scoped context.Context) error {
		_, err := s.GetAt(scoped, []byte("a"), 105)
		require.NoError(t, err)
		err = s.ApplyMutationsRaftAt(scoped, []*KVPairMutation{{Key: []byte("a"), Value: []byte("stale"), Op: OpTypePut}}, nil, 105, 113, 3)
		require.ErrorIs(t, err, ErrWriteConflict)
		require.NoError(t, s.DeletePrefixAtRaftAt(scoped, []byte("a\xff"), nil, 114, 3))
		require.NoError(t, s.StageRaftControlMetadata(scoped, controlKey, []byte("control")))
		_, err = s.GetAt(scoped, []byte("a\xff\xff"), 114)
		require.ErrorIs(t, err, ErrKeyNotFound)
		return nil
	})
	require.NoError(t, err)
	applied, present, err := s.LastAppliedIndex()
	require.True(t, present)
	require.NoError(t, err)
	require.Equal(t, uint64(3), applied)
	value, err := s.ReadRaftControlMetadata(ctx, controlKey)
	require.NoError(t, err)
	require.Equal(t, []byte("control"), value)

	require.ErrorIs(t, s.compact(ctx, 100, 6), errCompactionScanLimit)
	require.NoError(t, s.Compact(ctx, 100))
	_, err = s.GetAt(ctx, []byte("a"), 99)
	require.ErrorIs(t, err, ErrReadTSCompacted)
	value, err = s.GetAt(ctx, []byte("a"), 100)
	require.NoError(t, err)
	require.Equal(t, []byte("100"), value)
	exists, err := s.CommittedVersionAt(ctx, []byte("a"), 99)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestMemComparableStoreRestoresSnapshotV2(t *testing.T) {
	ctx := t.Context()
	sources := []struct {
		name string
		keys pebbleKeyFormat
		sst  bool
	}{

		{name: "native-v2", keys: pebbleMemComparableKeys},
	}
	for _, input := range sources {
		t.Run(input.name, func(t *testing.T) {
			source := openTestMemComparableStore(t, input.keys)
			for n, key := range []string{"a", "a\x00", "a\xff"} {
				require.NoError(t, source.PutAt(ctx, []byte(key), []byte(key), uint64(n+1), 0))
			}
			require.NoError(t, source.DeleteAt(ctx, []byte("a\x00"), 4))
			require.NoError(t, source.SetDurableAppliedIndex(7))
			snap, err := source.Snapshot()
			require.NoError(t, err)
			var stream bytes.Buffer
			_, err = snap.WriteTo(&stream)
			require.NoError(t, err)
			require.NoError(t, snap.Close())

			for _, targetKeys := range []pebbleKeyFormat{pebbleMemComparableKeys} {
				t.Run(fmt.Sprint(targetKeys), func(t *testing.T) {
					target := openTestMemComparableStore(t, targetKeys)
					require.NoError(t, target.Restore(bytes.NewReader(stream.Bytes())))
					applied, present, err := target.LastAppliedIndex()
					require.True(t, present)
					require.NoError(t, err)
					require.Equal(t, uint64(7), applied)
					value, err := target.GetAt(ctx, []byte("a\x00"), 3)
					require.NoError(t, err)
					require.Equal(t, []byte("a\x00"), value)
					_, err = target.GetAt(ctx, []byte("a\x00"), 4)
					require.ErrorIs(t, err, ErrKeyNotFound)
					if targetKeys == pebbleMemComparableKeys {
						marker, err := readMigrationFormat(target.dir)
						require.NoError(t, err)
						require.Equal(t, mvccV2ComparerName, marker.Format)
					}
				})
			}
		})
	}
}

func TestMemComparableStoreExportsInLogicalOrder(t *testing.T) {
	ctx := t.Context()
	source := openTestMemComparableStore(t, pebbleMemComparableKeys)
	s := source
	{
		require.NoError(t, s.PutAt(ctx, []byte("a"), []byte("older"), 1, 0))
		require.NoError(t, s.PutAt(ctx, []byte("a\x00"), []byte("extension"), 7, 0))
		require.NoError(t, s.DeleteAt(ctx, []byte("a"), 1<<56))
	}
	_, err := source.ExportVersions(ctx, ExportVersionsOptions{MaxVersions: 1, Cursor: encodeExportCursor([]byte("a"), 1, exportCursorTagEmitted)})
	require.ErrorIs(t, err, ErrInvalidExportCursor)
	require.ErrorContains(t, err, "restart the export")

	var rows []MVCCVersion
	opts := ExportVersionsOptions{MaxVersions: 1}
	for range 4 {
		page, err := source.ExportVersions(ctx, opts)
		require.NoError(t, err)
		rows = append(rows, page.Versions...)
		opts.Cursor = page.NextCursor
		if page.Done {
			break
		}
		require.NotEmpty(t, opts.Cursor)
		require.NoError(t, ValidateExportCursorForRange(opts.Cursor, nil, nil))
	}
	require.Empty(t, opts.Cursor)
	require.Equal(t, []MVCCVersion{
		{Key: []byte("a"), CommitTS: 1 << 56, Tombstone: true},
		{Key: []byte("a"), CommitTS: 1, Value: []byte("older")},
		{Key: []byte("a\x00"), CommitTS: 7, Value: []byte("extension")},
	}, rows)
}

func TestMemComparableLogicalApplyIgnoresInterleavedVersions(t *testing.T) {
	ctx := t.Context()
	for _, keys := range []pebbleKeyFormat{pebbleMemComparableKeys} {
		t.Run(fmt.Sprint(keys), func(t *testing.T) {
			s := openTestMemComparableStore(t, keys)
			for _, fixture := range []struct {
				key string
				ts  uint64
			}{{"a", 1}, {"a\x00", 100}, {"a", 110}, {"a\xff\xff", 111}, {"a\xff\xff\xff", 112}} {
				require.NoError(t, s.PutAt(ctx, []byte(fixture.key), []byte(fixture.key), fixture.ts, 0))
			}
			iter, err := s.db.NewIter(nil)
			require.NoError(t, err)
			ts, found, err := s.logicalLatestCommitTS(iter, []byte("a"))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, uint64(110), ts)
			batch := s.db.NewBatch()
			require.NoError(t, s.stageLogicalDeletePrefixes(iter, batch, []PrefixDelete{
				{Prefix: []byte("a\xff"), ExcludePrefix: []byte("a\xff\xff\xff")},
			}, 113))
			require.NoError(t, batch.Commit(pebble.Sync))
			require.NoError(t, batch.Close())
			require.NoError(t, iter.Close())
			tombstone, err := s.CommittedVersionAt(ctx, []byte("a\xff\xff"), 113)
			require.NoError(t, err)
			require.True(t, tombstone)
			excluded, err := s.CommittedVersionAt(ctx, []byte("a\xff\xff\xff"), 113)
			require.NoError(t, err)
			require.False(t, excluded)
		})
	}
}

func TestMemComparableSnapshotRejectsIncompleteBodyBeforeRaftCommit(t *testing.T) {
	ctx := t.Context()
	source := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, source.PutAt(ctx, []byte("new"), []byte("new-value"), 11, 0))
	require.NoError(t, source.SetDurableAppliedIndex(12))
	snap, err := source.Snapshot()
	require.NoError(t, err)
	var stream bytes.Buffer
	written, err := snap.WriteTo(&stream)
	require.NoError(t, err)
	require.EqualValues(t, stream.Len(), written)
	require.NoError(t, snap.Close())

	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, target.PutAt(ctx, []byte("old"), []byte("old-value"), 5, 0))
	require.NoError(t, target.SetDurableAppliedIndex(6))
	commits := 0
	commit := func() error { commits++; return nil }
	corrupt := bytes.Clone(stream.Bytes())
	corrupt[len(corrupt)-1] ^= 1
	require.ErrorIs(t, target.RestoreWithRaftSnapshotCommit(bytes.NewReader(corrupt), commit), ErrInvalidChecksum)
	beforeFooter := stream.Bytes()[:stream.Len()-8-32]
	require.ErrorContains(t, target.RestoreWithRaftSnapshotCommit(bytes.NewReader(beforeFooter), commit), "missing MemComparable snapshot checksum")
	require.ErrorContains(t, target.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(stream.Bytes()), 11, commit),
		"snapshot FSM applied index 12 exceeds Raft snapshot index 11")
	require.Zero(t, commits)
	old, err := target.GetAt(ctx, []byte("old"), 11)
	require.NoError(t, err)
	require.Equal(t, []byte("old-value"), old)
	require.NoError(t, target.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(stream.Bytes()), 13, commit))
	require.Equal(t, 1, commits)
	index, present, err := target.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, uint64(13), index)

	// The same-format external path keeps the data and reinitializes the
	// Raft watermark before writing its replacement in the target format.
	require.NoError(t, target.RestoreExternal(ctx, bytes.NewReader(stream.Bytes())))
	_, present, err = target.LastAppliedIndex()
	require.NoError(t, err)
	require.False(t, present)
	value, err := target.GetAt(ctx, []byte("new"), 11)
	require.NoError(t, err)
	require.Equal(t, []byte("new-value"), value)
}

func TestMemComparableAppliedIndexSurvivesControlWritesAndDuplicateImports(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleMemComparableKeys} {
		t.Run(format.comparer().Name, func(t *testing.T) {
			source := openTestMemComparableStore(t, format)
			ctx := t.Context()
			controlKey := []byte(ReplicatedControlPrefix + "backup-pin")
			applied, err := source.ApplyReplicatedControlState(ctx, controlKey, []byte("pin"), 10)
			require.NoError(t, err)
			require.True(t, applied)
			requireStoreAppliedIndex(t, source, 10)
			applied, err = source.ApplyReplicatedControlState(ctx, controlKey, []byte("stale"), 10)
			require.NoError(t, err)
			require.False(t, applied)

			opts := ImportVersionsOptions{JobID: 1, BracketID: 2, BatchSeq: 1, AppliedIndex: 11, Cursor: []byte("first"),
				Versions: []MVCCVersion{{Key: []byte("staged"), CommitTS: 20, Value: []byte("imported")}}}
			imported, err := source.ImportVersionsRaft(ctx, opts)
			require.NoError(t, err)
			require.False(t, imported.Duplicate)
			opts.AppliedIndex++
			imported, err = source.ImportVersionsRaft(ctx, opts)
			require.NoError(t, err)
			require.True(t, imported.Duplicate)
			requireStoreAppliedIndex(t, source, 12)

			snapshot, err := source.Snapshot()
			require.NoError(t, err)
			var data bytes.Buffer
			_, err = snapshot.WriteTo(&data)
			require.NoError(t, err)
			require.NoError(t, snapshot.Close())
			target := openTestMemComparableStore(t, format)
			require.NoError(t, target.RestoreRaftSnapshotGeneration(&data, 12, []byte("generation"), func() error { return nil }))
			requireStoreAppliedIndex(t, target, 12)
			pin, err := target.GetAt(ctx, controlKey, 20)
			require.NoError(t, err)
			require.Equal(t, []byte("pin"), pin)
		})
	}
}

func requireStoreAppliedIndex(t *testing.T, st *pebbleStore, want uint64) {
	t.Helper()
	index, present, err := st.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, want, index)
}
