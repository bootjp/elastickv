package store

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"
)

func openFenceDB(t *testing.T, dir string, opts *pebble.Options, writes *pebble.WriteOptions) *pebbleStore {
	t.Helper()
	db, err := pebble.Open(dir, opts)
	require.NoError(t, err)
	s := &pebbleStore{db: db, dir: dir, fsmApplyWriteOpts: writes}
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s
}

func TestSnapshotSourceFenceWaitsForWAL(t *testing.T) {
	for _, mode := range []string{"sync", "nosync"} {
		for name, request := range map[string]uint64{"equal": 11, "ahead": 10} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				disk := vfs.NewCrashableMem()
				gate := &controlSyncFS{FS: disk, entered: make(chan struct{}), release: make(chan struct{})}
				writes, _ := resolveFSMApplyWriteOpts(mode)
				src := openFenceDB(t, "db", &pebble.Options{FS: gate}, writes)
				require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "one"), nil, 1, 2, 11))
				gate.armed.Store(true)
				done := make(chan error, 1)
				go func() { done <- src.SetDurableAppliedIndex(request) }()
				select {
				case err := <-done:
					close(gate.release)
					t.Fatalf("fence returned before WAL sync: %v", err)
				case <-gate.entered:
				}
				select {
				case err := <-done:
					close(gate.release)
					t.Fatalf("fence returned during blocked WAL sync: %v", err)
				default:
				}
				close(gate.release)
				require.NoError(t, <-done)

				// Reopen only the synced filesystem image, before closing the source.
				recovered := openFenceDB(t, "db", &pebble.Options{FS: disk.CrashClone(vfs.CrashCloneCfg{}), ErrorIfNotExists: true}, writes)
				idx, present := raftEntryAppliedIndex(t, recovered)
				require.True(t, present)
				require.EqualValues(t, 11, idx)
				value, err := recovered.GetAt(t.Context(), []byte("row"), 2)
				require.NoError(t, err)
				require.Equal(t, "one", string(value))
			})
		}
	}
}

func TestSnapshotSourceFenceRejectsDisabledWAL(t *testing.T) {
	src := openFenceDB(t, t.TempDir(), &pebble.Options{DisableWAL: true}, pebble.NoSync)
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "one"), nil, 1, 2, 11))
	for _, request := range []uint64{10, 11, 12} {
		require.ErrorContains(t, src.SetDurableAppliedIndex(request), "WAL disabled")
		idx, present := raftEntryAppliedIndex(t, src)
		require.True(t, present)
		require.EqualValues(t, 11, idx)
	}
}

func TestSnapshotSourceFenceWALFailure(t *testing.T) {
	const phaseEnv = "ELASTICKV_TEST_SNAPSHOT_FENCE_FAILURE"
	const failure = "injected snapshot source WAL sync error"
	if phase := os.Getenv(phaseEnv); phase != "" {
		var armed atomic.Bool
		fs := errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
			if armed.Load() && strings.HasSuffix(op.Path, ".log") && (op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData) {
				return errors.New(failure)
			}
			return nil
		}))
		src := openFenceDB(t, ".", &pebble.Options{FS: fs}, pebble.NoSync)
		require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "one"), nil, 1, 2, 11))
		armed.Store(true)
		idx := uint64(11)
		if phase == "ahead" {
			idx--
		}
		err := src.SetDurableAppliedIndex(idx)
		armed.Store(false)
		t.Fatalf("fence returned from fatal WAL failure: %v", err)
	}
	for _, phase := range []string{"equal", "ahead"} {
		t.Run(phase, func(t *testing.T) {
			executable, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestSnapshotSourceFenceWALFailure$")
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), phaseEnv+"="+phase)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, 1, exit.ExitCode())
			require.Contains(t, string(out), failure)
			require.NotContains(t, string(out), "fence returned")
		})
	}
}

func BenchmarkSnapshotSourceFenceEqual(b *testing.B) {
	st, err := NewPebbleStore(b.TempDir())
	require.NoError(b, err)
	defer func() { require.NoError(b, st.Close()) }()
	s, ok := st.(*pebbleStore)
	require.True(b, ok)
	require.NoError(b, s.SetDurableAppliedIndex(11))
	for b.Loop() {
		if err := s.SetDurableAppliedIndex(11); err != nil {
			b.Fatal(err)
		}
	}
}
