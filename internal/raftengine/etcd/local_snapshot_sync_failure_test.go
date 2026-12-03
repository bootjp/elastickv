//go:build darwin || linux

package etcd

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	"golang.org/x/sys/unix"
)

func TestOwnedSnapshotFileSyncFailure(t *testing.T) {
	for _, tc := range []struct {
		name         string
		forNewMember bool
	}{
		{"regular", false},
		{"catch-up", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testOwnedSnapshotFileSyncFailure(t, tc.forNewMember)
		})
	}
}

func testOwnedSnapshotFileSyncFailure(t *testing.T, forNewMember bool) {
	t.Helper()
	f := newOwnershipFixture(t, true)
	e := f.e
	req, err := e.captureLocalSnapshotRequest(e.applied)
	require.NoError(t, err)
	req.forNewMember = forNewMember
	walDir := snapshotDiskPurgeFixture(t, e)

	// The production file writer uses a concrete *os.File. A pipe accepts
	// the entire KV image and footer but rejects fsync. Redirect only the
	// private temp file while its owning WriteTo call is on this stack.
	f.fsm.probe.beforeWrite = func() { redirectSnapshotTempToPipe(t, e.fsmSnapDir) }
	err = e.persistLocalSnapshot(req)
	var pe *os.PathError
	require.ErrorAs(t, err, &pe)
	require.Equal(t, "sync", pe.Op)
	require.NotErrorIs(t, err, errCatchUpSnapshotWrite)
	require.Equal(t, e.fsmSnapDir, filepath.Dir(pe.Path))
	require.NoFileExists(t, pe.Path)
	require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, req.index))
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	recorder, ok := e.persist.(*mockstorage.StorageRecorder)
	require.True(t, ok)
	require.Empty(t, recorder.Action(), "fsync failure reached SaveSnap or Release")
	snapshotPhaseRequireMemoryState(t, e.storage, configPhaseBaseIndex, 1, configPhaseIndex)
	require.Len(t, listWALFiles(t, walDir), 2)
}

func redirectSnapshotTempToPipe(t *testing.T, dir string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*"+fsmTmpFileSuffix))
	require.NoError(t, err)
	require.Len(t, files, 1)
	var tmp unix.Stat_t
	require.NoError(t, unix.Stat(files[0], &tmp))
	fds, err := os.ReadDir("/dev/fd")
	require.NoError(t, err)
	var matches []int
	for _, entry := range fds {
		fd, err := strconv.Atoi(entry.Name())
		var st unix.Stat_t
		if err == nil && unix.Fstat(fd, &st) == nil && tmp.Dev == st.Dev && tmp.Ino == st.Ino {
			matches = append(matches, fd)
		}
	}
	require.Len(t, matches, 1, "only the open descriptor for this test's unique temp inode may be redirected")
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	done := make(chan struct{})
	t.Cleanup(func() {
		require.NoError(t, r.Close())
		<-done
	})
	go func() {
		defer close(done)
		_, _ = io.Copy(io.Discard, r)
	}()
	require.NoError(t, unix.Dup2(int(w.Fd()), matches[0]))
}
