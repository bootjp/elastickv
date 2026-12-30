//go:build darwin || linux

package clusterbootstrap

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"golang.org/x/sys/unix"
)

func TestMVCCInventoryKeepsLock(t *testing.T) {
	for _, contended := range []bool{false, true} {
		dir := t.TempDir()
		dbDir := filepath.Join(dir, BootstrapOfflineDataPath)
		db, err := store.NewPebbleStore(dbDir)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		path := filepath.Join(dbDir, "LOCK")
		if contended {
			holdInventoryLock(t, path)
		}
		before := []byte("preserve existing lock bytes")
		require.NoError(t, os.WriteFile(path, before, 0o600))
		first, err := os.Stat(path)
		require.NoError(t, err)
		called := false
		err = withInventoryData(t.Context(), dir, func(_ *pebble.DB) error {
			called = true
			assertInventoryLockAvailable(t, path, false)
			return nil
		})
		if contended {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, !contended, called)
		if !contended {
			assertInventoryLockAvailable(t, path, true)
		}
		last, err := os.Stat(path)
		require.NoError(t, err)
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, before, got)
		require.True(t, os.SameFile(first, last))
		require.Equal(t, first.ModTime(), last.ModTime())
	}
}

func TestMVCCInventoryHoldsNativeLocksDuringFSMRead(t *testing.T) {
	dir := inventoryFixture(t, 2, "EKVPBBL2")
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	require.NoError(t, err)
	require.Len(t, segments, 1)

	var report MVCCInventory
	var checks int
	ctx := inventoryLockProbeContext{Context: t.Context(), probe: func() {
		if report.WAL == nil || checks == 2 {
			return
		}
		checks++
		if checks != 2 { // The first check precedes opening Pebble.
			return
		}
		assertInventoryLockAvailable(t, filepath.Join(dir, BootstrapOfflineDataPath, "LOCK"), false)
		native, err := etcd.AcquireRaftDirectoryOwnership(dir)
		if err == nil {
			_ = native.Close()
		}
		require.Error(t, err)
		segment, err := fileutil.TryLockFile(segments[0], os.O_RDWR, 0o600)
		if err == nil {
			_ = segment.Close()
		}
		require.Error(t, err)
	}}
	report.inspectWithOwnership(ctx, dir)
	require.Empty(t, report.Blockers)
	require.Equal(t, 2, checks)
	owner, err := etcd.AcquireOfflineMVCCInventoryOwnership(dir)
	require.NoError(t, err)
	require.NoError(t, owner.Close())
}

type inventoryLockProbeContext struct {
	context.Context
	probe func()
}

func TestMVCCInventoryRechecksWALAfterReadingFSM(t *testing.T) {
	dir := inventoryFixture(t, 2, "EKVPBBL2")
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	body, err := os.ReadFile(segments[0])
	require.NoError(t, err)
	replacement := filepath.Join(dir, "replacement")
	require.NoError(t, os.WriteFile(replacement, body, 0o600))

	var report MVCCInventory
	var checks int
	ctx := inventoryLockProbeContext{Context: t.Context(), probe: func() {
		if report.WAL == nil || checks == 2 {
			return
		}
		checks++
		if checks == 2 {
			require.NoError(t, os.Rename(replacement, segments[0]))
		}
	}}
	report.inspectWithOwnership(ctx, dir)
	require.Equal(t, 2, checks)
	require.Contains(t, report.Blockers, "invalid_raft_generation")
	require.Nil(t, report.WAL)
	require.Nil(t, report.FSM)
}

func (c inventoryLockProbeContext) Err() error {
	c.probe()
	return c.Context.Err()
}

const lockPathEnv = "ELASTICKV_TEST_INVENTORY_LOCK"

func holdInventoryLock(t *testing.T, path string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
	t.Cleanup(cancel)
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestMVCCInventoryLockHolder$")
	cmd.Dir = filepath.Dir(path)
	cmd.Env = []string{lockPathEnv + "=LOCK"}
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		require.NoError(t, in.Close())
		require.NoError(t, cmd.Wait())
	})
	var signal [1]byte
	_, err = out.Read(signal[:])
	require.NoError(t, err)
	require.Equal(t, byte('R'), signal[0])
}

func TestMVCCInventoryLockHolder(t *testing.T) {
	path := os.Getenv(lockPathEnv)
	if path != "LOCK" {
		t.Skip("inventory subprocess")
	}
	file, err := vfs.Default.Lock(path)
	require.NoError(t, err)
	_, err = os.Stdout.Write([]byte("R"))
	require.NoError(t, err)
	var data [1]byte
	_, _ = os.Stdin.Read(data[:])
	require.NoError(t, file.Close())
}

func assertInventoryLockAvailable(t *testing.T, path string, available bool) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCInventoryLockProbe$", "-test.v")
	cmd.Env = append(os.Environ(), "ELASTICKV_TEST_INVENTORY_PROBE="+path)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	if available {
		require.Contains(t, string(output), "INVENTORY_LOCK_AVAILABLE")
	} else {
		require.Contains(t, string(output), "INVENTORY_LOCK_CONTENDED")
	}
}

func TestMVCCInventoryLockProbe(t *testing.T) {
	path := os.Getenv("ELASTICKV_TEST_INVENTORY_PROBE")
	if path == "" {
		t.Skip("inventory lock probe subprocess")
	}
	file, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: io.SeekStart}
	err = unix.FcntlFlock(file.Fd(), unix.F_SETLK, &lock)
	if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EACCES) {
		t.Log("INVENTORY_LOCK_CONTENDED")
		return
	}
	require.NoError(t, err)
	t.Log("INVENTORY_LOCK_AVAILABLE")
}
