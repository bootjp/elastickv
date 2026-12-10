package store

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestMemComparableMigrationCopiesAllVersionsInNewOrder(t *testing.T) {
	dir := t.TempDir()
	cut := writeMigrationFixture(t, dir)
	result, err := PrepareMemComparableMigration(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, uint64(7), result.Rows)
	require.Equal(t, mvccV2ComparerName, result.Format)
	require.Equal(t, cut, result.Cut)

	db, err := openMigrationDB(result.Path, mvccV2Comparer, true)
	require.NoError(t, err)
	var rows [][]byte
	err = scanMigrationDB(t.Context(), db, func(key, value []byte) error {
		rows = append(rows, bytes.Clone(key))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, [][]byte{
		append([]byte{mvccV2Metadata}, metaAppliedIndexBytes...),
		append([]byte{mvccV2Metadata}, metaLastCommitTSBytes...),
		append([]byte{mvccV2Metadata}, metaPendingMinRetainedTSBytes...),
		encodeMVCCV2Key(nil, []byte("a"), 1<<56),
		encodeMVCCV2Key(nil, []byte("a"), 1),
		encodeMVCCV2Key(nil, []byte("a\x00"), 7),
		encodeMVCCV2Key(nil, []byte("a\xff"), 3<<62),
	}, rows)
	checkMigrationValue(t, db, rows[3], encodeValue(nil, true, 0, encStateCleartext))
	checkMigrationValue(t, db, rows[5], encodeValue([]byte("TTL"), false, 1000, encStateCleartext))
	checkMigrationValue(t, db, rows[2], binary.LittleEndian.AppendUint64(nil, 3))
	require.NoError(t, db.Close())

	_, err = openMigrationDB(result.Path, nil, true)
	require.ErrorContains(t, err, "comparer")
	check, err := PrepareMemComparableMigration(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, result, check)
	legacy, err := openMigrationDB(filepath.Join(dir, "fsm.db"), nil, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, legacy.Close()) }()
	checkMigrationValue(t, legacy, encodeKey([]byte("a\x00"), 7), encodeValue([]byte("TTL"), false, 1000, encStateCleartext))
}

func TestMemComparableMigrationResumesBeforeAndAfterPublication(t *testing.T) {
	dir := t.TempDir()
	cut := writeMigrationFixture(t, dir)
	final := filepath.Join(dir, mvccV2CandidateDir)
	stage := final + ".building"
	require.NoError(t, startMigrationCandidate(stage))
	partial, err := openMigrationDB(stage, mvccV2Comparer, false)
	require.NoError(t, err)
	require.NoError(t, partial.Set([]byte("garbage"), []byte("incomplete batch"), pebble.Sync))
	require.NoError(t, partial.Close())
	require.NoError(t, os.WriteFile(filepath.Join(stage, mvccV2FormatFile+".tmp"), []byte("partial format"), 0o600))
	prepared, err := PrepareMemComparableMigration(t.Context(), dir, cut)
	require.NoError(t, err)
	require.NoDirExists(t, stage)

	// Interrupt immediately before the candidate rename, leaving the fully
	// verified format record and DB on disk.
	require.NoError(t, os.Rename(final, stage))
	resumed, err := PrepareMemComparableMigration(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, prepared, resumed)
	finalized, err := PrepareMemComparableMigration(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, resumed, finalized)
}

func TestMemComparableMigrationRejectsWrongCutEncryptedRowsAndStaleCandidate(t *testing.T) {
	t.Run("applied index", func(t *testing.T) {
		dir := t.TempDir()
		cut := writeMigrationFixture(t, dir)
		cut.AppliedIndex++
		_, err := PrepareMemComparableMigration(t.Context(), dir, cut)
		require.ErrorContains(t, err, "differs from the offline Raft commit")
		require.NoDirExists(t, filepath.Join(dir, mvccV2CandidateDir))
	})
	t.Run("encrypted data", func(t *testing.T) {
		dir := t.TempDir()
		cut := writeMigrationFixture(t, dir)
		writeLegacyMigrationRow(t, dir, encodeKey([]byte("encrypted"), 5), encodeValue([]byte("ciphertext"), false, 0, encStateEncrypted))
		_, err := PrepareMemComparableMigration(t.Context(), dir, cut)
		require.ErrorContains(t, err, "encrypted value without resealing")
		require.NoDirExists(t, filepath.Join(dir, mvccV2CandidateDir))
	})
	t.Run("different source at the same cut", func(t *testing.T) {
		dir := t.TempDir()
		cut := writeMigrationFixture(t, dir)
		result, err := PrepareMemComparableMigration(t.Context(), dir, cut)
		require.NoError(t, err)
		writeLegacyMigrationRow(t, dir, encodeKey([]byte("a"), 1), encodeValue([]byte("different"), false, 0, encStateCleartext))
		_, err = PrepareMemComparableMigration(t.Context(), dir, cut)
		require.ErrorContains(t, err, "differs from v1 source")
		require.FileExists(t, filepath.Join(result.Path, mvccV2FormatFile))
	})
}

func writeMigrationFixture(t *testing.T, dir string) MemComparableMigrationCut {
	t.Helper()
	db, err := pebble.Open(filepath.Join(dir, "fsm.db"), nil)
	require.NoError(t, err)
	values := []struct{ key, value []byte }{
		{metaAppliedIndexBytes, binary.LittleEndian.AppendUint64(nil, 20)},
		{metaLastCommitTSBytes, binary.LittleEndian.AppendUint64(nil, 3<<62)},
		{metaPendingMinRetainedTSBytes, append(binary.LittleEndian.AppendUint64(nil, 3), []byte("old physical cursor")...)},
		{encodeKey([]byte("a"), 1<<56), encodeValue(nil, true, 0, encStateCleartext)},
		{encodeKey([]byte("a"), 1), encodeValue([]byte("old"), false, 0, encStateCleartext)},
		{encodeKey([]byte("a\x00"), 7), encodeValue([]byte("TTL"), false, 1000, encStateCleartext)},
		{encodeKey([]byte("a\xff"), 3<<62), encodeValue([]byte("interleaved"), false, 0, encStateCleartext)},
	}
	for _, item := range values {
		require.NoError(t, db.Set(item.key, item.value, pebble.Sync))
	}
	require.NoError(t, db.Close())
	return MemComparableMigrationCut{AppliedIndex: 20, RaftDigest: strings.Repeat("1", 64)}
}

func writeLegacyMigrationRow(t *testing.T, dir string, key, value []byte) {
	t.Helper()
	db, err := pebble.Open(filepath.Join(dir, "fsm.db"), nil)
	require.NoError(t, err)
	require.NoError(t, db.Set(key, value, pebble.Sync))
	require.NoError(t, db.Close())
}

func checkMigrationValue(t *testing.T, db *pebble.DB, key, want []byte) {
	t.Helper()
	got, closer, err := db.Get(key)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoError(t, closer.Close())
}
