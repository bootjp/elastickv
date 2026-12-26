package encryptionwiring

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// A matching local header is sufficient only if the engine can reuse
// Pebble. A restore must fail here, before BuildWriteWiring spends an epoch.
func TestRestartPreflightBeforeNonceBump(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir := noderuntime.GroupDataDir(root, "n1", 7, false)
	db := filepath.Join(dir, "fsm.db")
	st, err := store.NewPebbleStore(db)
	require.NoError(t, err)
	payload := make([]byte, 64<<10)
	_, err = rand.Read(payload)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), payload, 10, 0))
	writer, ok := st.(raftengine.AppliedIndexWriter)
	require.True(t, ok)
	require.NoError(t, writer.SetDurableAppliedIndex(1))
	engine, err := etcd.Open(t.Context(), etcd.OpenConfig{
		GroupID: 7, NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7011",
		DataDir: dir, Bootstrap: true, StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC()),
	})
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())

	sidecar := writeActiveStorageSidecarForStartup(t, 4)
	guard := func() error {
		return checkEnvelopeCutoverDivergenceBeforeNonceBump("n1", root, []noderuntime.GroupSpec{{ID: 7}}, 7, false, sidecar, true)
	}
	require.NoError(t, guard())
	files, err := filepath.Glob(filepath.Join(dir, "fsm-snap", "*.fsm"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	require.Greater(t, len(data), 8192)
	data[8192] ^= 1
	require.NoError(t, os.WriteFile(files[0], data, 0o600))
	require.NoError(t, guard(), "current Pebble does not consume the body")

	t.Run("read-only selection", func(t *testing.T) {
		for _, name := range []string{"zzzz.snap", "db.tmp-preflight"} {
			path := filepath.Join(dir, "snap", name)
			require.NoError(t, os.WriteFile(path, []byte("unavailable"), 0o600))
			require.NoError(t, guard())
			require.FileExists(t, path)
			require.NoFileExists(t, path+".broken")
		}
	})
	t.Run("missing Pebble", func(t *testing.T) {
		require.NoError(t, os.Rename(db, db+".old"))
		t.Cleanup(func() { require.NoError(t, os.Rename(db+".old", db)) })
		require.ErrorIs(t, guard(), etcd.ErrFSMSnapshotFileCRC)
		require.NoDirExists(t, db)
	})
	t.Run("ahead of WAL", func(t *testing.T) {
		fresh, err := store.NewPebbleStore(db)
		require.NoError(t, err)
		idx, ok := fresh.(raftengine.AppliedIndexWriter)
		require.True(t, ok)
		require.NoError(t, idx.SetDurableAppliedIndex(1000))
		require.NoError(t, fresh.Close())
		require.ErrorIs(t, guard(), etcd.ErrFSMSnapshotFileCRC)
	})
}
