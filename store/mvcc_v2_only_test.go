package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV2OnlyRejectsUnmarkedDatabaseAfterRestoreRecovery(t *testing.T) {
	for _, backup := range []bool{false, true} {
		dir := filepath.Join(t.TempDir(), "fsm.db")
		path := dir
		if backup {
			path += "-restore-backup-123"
		}
		db, err := pebble.Open(path, &pebble.Options{})
		require.NoError(t, err)
		require.NoError(t, db.Set([]byte("sentinel"), []byte("original"), pebble.Sync))
		require.NoError(t, db.Close())
		_, err = NewPebbleStore(dir)
		require.ErrorContains(t, err, dir)
		require.ErrorContains(t, err, "mvcc-offline.sh")
		_, err = OpenRecoveredRaftPebbleStore(dir)
		require.ErrorContains(t, err, "MVCC v2 required")
		_, err = OpenWaitingRaftPebbleStore(dir, [32]byte{1})
		require.ErrorContains(t, err, "MVCC v2 required")
		require.NoFileExists(t, filepath.Join(dir, mvccV2FormatFile))
		db, err = pebble.Open(dir, &pebble.Options{ReadOnly: true})
		require.NoError(t, err)
		value, closer, err := db.Get([]byte("sentinel"))
		require.NoError(t, err)
		require.Equal(t, "original", string(value))
		require.NoError(t, closer.Close())
		require.NoError(t, db.Close())
	}
}

func TestV2OnlyFreshRestartAndSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	key := []byte("a\x00b")
	require.NoError(t, st.PutAt(t.Context(), key, []byte("v"), 7, 0))
	snap, err := st.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = snap.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.True(t, bytes.HasPrefix(payload.Bytes(), pebbleSnapshotV2Magic[:]))
	require.NoError(t, st.Close())
	_, err = pebble.Open(dir, &pebble.Options{ReadOnly: true, Comparer: pebble.DefaultComparer})
	require.Error(t, err, "a v1 comparer must not open a v2 database")
	st, err = NewPebbleStore(dir)
	require.NoError(t, err)
	defer st.Close()
	requireLatest := func(want string, commitTS uint64) {
		t.Helper()
		value, err := st.GetAt(t.Context(), key, 8)
		require.NoError(t, err)
		require.Equal(t, want, string(value))
		require.Equal(t, commitTS, st.LastCommitTS())
	}
	requireLatest("v", 7)
	require.NoError(t, st.PutAt(t.Context(), key, []byte("newer"), 8, 0))
	requireLatest("newer", 8)
	for _, magic := range [][8]byte{pebbleSnapshotMagic, pebbleSSTIngestSnapshotMagic} {
		raw := bytes.Clone(payload.Bytes())
		copy(raw, magic[:])
		require.ErrorContains(t, st.Restore(bytes.NewReader(raw)), "v1 Pebble snapshot")
		requireLatest("newer", 8)
	}
	require.NoError(t, st.Restore(&payload))
	requireLatest("v", 7)
}

func TestV2OnlyDoesNotReinitializeDamagedMarker(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, mvccV2FormatFile), []byte("{"), 0600))
	_, err := NewPebbleStore(dir)
	require.Error(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestV2OnlyRejectsOrphanedMigrationEvidence(t *testing.T) {
	dir := t.TempDir()
	st, err := NewPebbleStore(dir)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	require.NoError(t, writeMigrationFormat(dir, MemComparableMigrationResult{Format: mvccV2ComparerName, ReplayActivation: 7}))
	_, err = NewPebbleStore(dir)
	require.ErrorContains(t, err, "no durable activation")
}

func TestV2OnlyInvalidatedControlReadFailsClosed(t *testing.T) {
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer st.Close()
	s, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, s.InvalidateSnapshotRuntime())
	_, err = s.ReadRaftControlMetadata(t.Context(), []byte("P"))
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
}
