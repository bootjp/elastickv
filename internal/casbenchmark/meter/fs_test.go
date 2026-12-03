package meter

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

type failingSync struct{ vfs.File }

func (failingSync) Sync() error { return errors.New("injected sync failure") }

func TestWALMeterPreservesWritesAndOnlyCountsCompletedSyncs(t *testing.T) {
	t.Setenv("ELASTICKV_CAS_BENCH_PREPARE", "")
	require.True(t, Begin(t.Name()))
	t.Cleanup(func() { End(t.Name()) })
	fs := WrapFS(vfs.NewMem())
	file, err := fs.Create("000001.log", vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	n, err := file.Write([]byte("record"))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.NoError(t, file.Sync())
	require.NoError(t, file.SyncData())
	failed := measuredWAL{File: failingSync{File: file}}
	require.ErrorContains(t, failed.Sync(), "injected")
	other, err := fs.Create("MANIFEST-000001", vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	require.NoError(t, other.Sync())
	result, ok := End(t.Name())
	require.True(t, ok)
	require.Equal(t, uint64(6), result.Counters["pebble_wal_written_bytes"])
	require.Equal(t, uint64(2), result.Counters["pebble_wal_sync_successes"])
}
