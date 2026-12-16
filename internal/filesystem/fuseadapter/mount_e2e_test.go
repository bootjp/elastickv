//go:build linux

// The kernel-mount tests drive a real /dev/fuse mount and read Linux statfs
// fields, so they only build on Linux; elsewhere the package's portable
// tests still run.

package fuseadapter_test

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/filesystem"
	"github.com/bootjp/elastickv/internal/filesystem/fstest"
	"github.com/bootjp/elastickv/internal/filesystem/fuseadapter"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const (
	e2eChunkSize   uint64 = 8
	e2eRootMode    uint32 = 0o755
	e2eRequireFuse        = "ELASTICKV_REQUIRE_FUSE"
)

// mountMemoryFilesystem attaches an in-memory filesystem.Service to a kernel
// FUSE mount. Environments without a usable /dev/fuse skip unless
// ELASTICKV_REQUIRE_FUSE is set, in which case a mount failure is fatal.
func mountMemoryFilesystem(t *testing.T) string {
	t.Helper()
	mountPoint := t.TempDir()
	mountMemoryFilesystemAt(t, mountPoint)
	return mountPoint
}

// mountMemoryFilesystemAt mounts a fresh in-memory filesystem at an existing
// directory and unmounts it when the test ends.
func mountMemoryFilesystemAt(t *testing.T, mountPoint string) {
	t.Helper()
	mountMemoryFilesystemServer(t, mountPoint)
}

// e2eMount is a kernel mount owned by a test. unmount is idempotent so a
// test may unmount early and let the cleanup run harmlessly afterwards.
type e2eMount struct {
	server    *fuseadapter.Server
	serveDone <-chan struct{}
	unmount   func() error
}

func mountMemoryFilesystemServer(t *testing.T, mountPoint string) *e2eMount {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	return mountMemoryServiceAt(t, newMemoryServiceForMount(t), "e2e-mount", mountPoint)
}

func newMemoryServiceForMount(t *testing.T) *filesystem.Service {
	return newMemoryServiceForMountWithChunkSize(t, e2eChunkSize)
}

func newMemoryServiceForMountWithChunkSize(t *testing.T, chunkSize uint64) *filesystem.Service {
	return newMemoryServiceForMountWithOptions(t, filesystem.WithChunkSize(chunkSize))
}

func newMemoryServiceForMountWithOptions(t *testing.T, opts ...filesystem.Option) *filesystem.Service {
	t.Helper()
	svc, err := fstest.NewMemoryService(opts...)
	require.NoError(t, err)
	info, err := os.Stat(t.TempDir())
	require.NoError(t, err)
	owner, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	require.NoError(t, svc.InitializeRoot(t.Context(), e2eRootMode, owner.Uid, owner.Gid))
	return svc
}

func mountMemoryService(t *testing.T, svc fuseadapter.Core, clientID string) string {
	t.Helper()
	mountPoint := t.TempDir()
	mountMemoryServiceAt(t, svc, clientID, mountPoint)
	return mountPoint
}

func mountMemoryServiceAt(t *testing.T, svc fuseadapter.Core, clientID, mountPoint string) *e2eMount {
	return mountMemoryServiceAtWithOptions(t, svc, clientID, mountPoint)
}

func mountMemoryServiceAtWithOptions(t *testing.T, svc fuseadapter.Core, clientID, mountPoint string, adapterOptions ...fuseadapter.Option) *e2eMount {
	t.Helper()
	adapter := fuseadapter.New(svc, []byte(clientID), adapterOptions...)
	server, err := fuseadapter.Mount(mountPoint, adapter, &fuse.MountOptions{DirectMount: os.Geteuid() == 0})
	if err != nil {
		adapter.Close()
		skipOrFail(t, "FUSE mount unavailable: %v", err)
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		server.Serve()
	}()
	if err := server.WaitMount(); err != nil {
		_ = server.Unmount()
		<-serveDone
		skipOrFail(t, "FUSE mount did not come up: %v", err)
	}
	mount := &e2eMount{server: server, serveDone: serveDone, unmount: sync.OnceValue(server.Unmount)}
	t.Cleanup(func() {
		require.NoError(t, mount.unmount())
		select {
		case <-serveDone:
		case <-time.After(10 * time.Second):
			t.Error("FUSE server did not stop after unmount")
		}
	})
	return mount
}

func TestKernelMountConcurrentCreateAcrossMounts(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	testConcurrentCreateAcrossMounts(t, false)
}

func TestKernelMountConcurrentCreateInterruptedClose(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	testConcurrentCreateAcrossMounts(t, true)
}

func testConcurrentCreateAcrossMounts(t *testing.T, interruptFlush bool) {
	t.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := &collidingMountCore{Core: newMemoryServiceForMount(t), ready: make(chan struct{})}
	svc.interruptFlush.Store(interruptFlush)

	mountA := mountMemoryService(t, svc, "e2e-mount-a")
	mountB := mountMemoryService(t, svc, "e2e-mount-b")
	interruptedCloses := 0
	for i := range 32 {
		name := "shared-" + strconv.Itoa(i)
		pathA := filepath.Join(mountA, name)
		pathB := filepath.Join(mountB, name)
		_, err := os.Stat(pathA)
		require.ErrorIs(t, err, os.ErrNotExist)
		_, err = os.Stat(pathB)
		require.ErrorIs(t, err, os.ErrNotExist)

		start := make(chan struct{})
		type openResult struct {
			file *os.File
			err  error
		}
		results := make(chan openResult, 2)
		for _, path := range []string{pathA, pathB} {
			go func() {
				<-start
				file, openErr := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
				results <- openResult{file: file, err: openErr}
			}()
		}
		close(start)
		first, second := <-results, <-results
		// Register both before assertions: a failure must not strand the other
		// descriptor and turn the original error into an unmount-busy failure.
		closeFirst := closeCreatedDescriptor(t, first.file)
		closeSecond := closeCreatedDescriptor(t, second.file)
		assertOneCreatedDescriptor(t, first.file, second.file)
		require.NoError(t, first.err)
		require.NoError(t, second.err)
		payload := []byte(name)
		n, err := first.file.Write(payload)
		require.NoError(t, err)
		require.Equal(t, len(payload), n)
		// Close is not a durability barrier. Establish the barrier while each
		// descriptor is still usable, including the non-creator's handle.
		require.NoError(t, first.file.Sync())
		require.NoError(t, second.file.Sync())
		got := make([]byte, len(payload))
		n, err = second.file.ReadAt(got, 0)
		require.NoError(t, err)
		require.Equal(t, len(payload), n)
		require.Equal(t, payload, got)
		firstCloseErr, secondCloseErr := closeFirst(), closeSecond()
		for _, closeErr := range []error{firstCloseErr, secondCloseErr} {
			if errors.Is(closeErr, syscall.EINTR) {
				interruptedCloses++
			} else {
				require.NoError(t, closeErr)
			}
		}
		// Linux removes the fd before returning a FLUSH error; never retry
		// close(fd). RELEASE is asynchronous and must succeed independently.
		require.Eventually(t, func() bool { return svc.released.Load() == int32(2*(i+1)) },
			5*time.Second, time.Millisecond, "both backend handles must be released")
		require.Zero(t, svc.releaseFailures.Load())
		a, err := os.Stat(pathA)
		require.NoError(t, err)
		require.EqualValues(t, len(payload), a.Size())
		b, err := os.Stat(pathB)
		require.NoError(t, err)
		require.EqualValues(t, len(payload), b.Size())
		statA, ok := a.Sys().(*syscall.Stat_t)
		require.True(t, ok)
		statB, ok := b.Sys().(*syscall.Stat_t)
		require.True(t, ok)
		require.Equal(t, statA.Ino, statB.Ino)
		inode, err := svc.Resolve(t.Context(), filesystem.RootInode, []byte(name))
		require.NoError(t, err)
		require.Equal(t, inode, statA.Ino)
		_, err = svc.GetAttr(t.Context(), inode)
		require.NoError(t, err)
	}
	require.Positive(t, svc.collisions.Load(), "must exercise an actual FUSE_CREATE collision, not just existing-file Open")
	if interruptFlush {
		require.EqualValues(t, 1, svc.interrupted.Load(), "must exercise a real kernel close returning EINTR")
		require.Positive(t, interruptedCloses)
	}
}

func closeCreatedDescriptor(t *testing.T, file *os.File) func() error {
	t.Helper()
	closeOnce := sync.OnceValue(func() error {
		if file == nil {
			return nil
		}
		return file.Close()
	})
	t.Cleanup(func() {
		if err := closeOnce(); !errors.Is(err, syscall.EINTR) {
			assert.NoError(t, err)
		}
	})
	return closeOnce
}

func assertOneCreatedDescriptor(t *testing.T, first, second *os.File) {
	t.Helper()
	if first == nil || second == nil {
		return // The caller reports the underlying open errors.
	}
	a, err := unix.FcntlInt(first.Fd(), unix.F_CREATED_QUERY, 0)
	if errors.Is(err, syscall.EINVAL) {
		return // Older kernels do not implement F_CREATED_QUERY.
	}
	require.NoError(t, err)
	b, err := unix.FcntlInt(second.Fd(), unix.F_CREATED_QUERY, 0)
	require.NoError(t, err)
	require.Equal(t, 1, a+b, "only the actual creator may report a newly created descriptor")
}

func skipOrFail(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv(e2eRequireFuse) != "" {
		t.Fatalf(format, args...)
	}
	t.Skipf(format, args...)
}

func TestKernelMountFileLifecycle(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	path := filepath.Join(mountPoint, "hello.txt")
	payload := []byte("hello elastickv filesystem via fuse")
	require.NoError(t, os.WriteFile(path, payload, 0o600))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, len(payload), info.Size())
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	require.False(t, info.IsDir())

	// Overwriting with shorter content must truncate through SETATTR.
	short := []byte("short")
	require.NoError(t, os.WriteFile(path, short, 0o600))
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, short, got)

	// Partial overwrite across the chunk boundary with pwrite.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("ABCDEFGHIJ"), 3)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("shoABCDEFGHIJ"), got)

	// Sparse extension via truncate reads back as zeros.
	require.NoError(t, os.Truncate(path, 20))
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, append([]byte("shoABCDEFGHIJ"), make([]byte, 7)...), got)

	require.NoError(t, os.Chmod(path, 0o640))
	info, err = os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())

	renamed := filepath.Join(mountPoint, "renamed.txt")
	require.NoError(t, os.Rename(path, renamed))
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	got, err = os.ReadFile(renamed)
	require.NoError(t, err)
	require.Len(t, got, 20)

	require.NoError(t, os.Remove(renamed))
	_, err = os.Stat(renamed)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestKernelMountDirectoryOperations(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	dir := filepath.Join(mountPoint, "dir")
	require.NoError(t, os.Mkdir(dir, 0o750))
	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.True(t, info.IsDir())
	require.Equal(t, os.FileMode(0o750), info.Mode().Perm())

	require.ErrorIs(t, os.Mkdir(dir, 0o750), os.ErrExist)

	want := []string{"c", "a", "b"}
	for _, name := range want {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600))
	}
	sort.Strings(want)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
		require.False(t, entry.IsDir())
	}
	require.Equal(t, want, names)

	err = os.Remove(dir)
	require.Error(t, err)
	require.ErrorIs(t, err, syscall.ENOTEMPTY)

	require.NoError(t, os.RemoveAll(dir))
	_, err = os.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)

	root, err := os.ReadDir(mountPoint)
	require.NoError(t, err)
	require.Empty(t, root)
}

func TestKernelMountReaddirPagesLargeDirectory(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	const count = 300
	want := make([]string, 0, count)
	for i := range count {
		name := "entry-" + strconv.Itoa(i)
		createSyncedEmptyMountEntry(t, filepath.Join(mountPoint, name))
		want = append(want, name)
	}
	sort.Strings(want)

	entries, err := os.ReadDir(mountPoint)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	require.Equal(t, want, names)
}

func createSyncedEmptyMountEntry(t *testing.T, path string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	closeOnce := closeCreatedDescriptor(t, file)
	// The kernel can interrupt FLUSH even after successful creation. Establish
	// durability before close, and never retry a descriptor already released
	// by Linux. Other close errors still fail this test.
	require.NoError(t, file.Sync())
	if err := closeOnce(); !errors.Is(err, syscall.EINTR) {
		require.NoError(t, err)
	}
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Zero(t, info.Size())
}

func TestKernelMountUnlinkWhileOpenKeepsDataReadable(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	path := filepath.Join(mountPoint, "open.txt")
	payload := []byte("still here")
	require.NoError(t, os.WriteFile(path, payload, 0o600))
	f, err := os.Open(path)
	require.NoError(t, err)

	require.NoError(t, os.Remove(path))
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)

	got := make([]byte, len(payload))
	n, err := f.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, payload, got[:n])
	require.NoError(t, f.Close())
}

func TestKernelMountUnsupportedOperationsReturnErrno(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	path := filepath.Join(mountPoint, "target")
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))

	err := os.Symlink(path, filepath.Join(mountPoint, "sym"))
	require.ErrorIs(t, err, syscall.EOPNOTSUPP)

	err = os.Link(path, filepath.Join(mountPoint, "hard"))
	require.ErrorIs(t, err, syscall.EOPNOTSUPP)

	err = syscall.Mkfifo(filepath.Join(mountPoint, "fifo"), 0o644)
	require.ErrorIs(t, err, syscall.EOPNOTSUPP)
}

func TestKernelMountStatfsReportsNameLimit(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	mountPoint := mountMemoryFilesystem(t)

	var stat syscall.Statfs_t
	require.NoError(t, syscall.Statfs(mountPoint, &stat))
	require.NotZero(t, stat.Bsize)
	require.EqualValues(t, 255, stat.Namelen)
}

func requireOperationRetired(t *testing.T, journal *filesystem.OperationJournal, id filesystem.OperationID) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := journal.Resolve(t.Context(), id)
		return errors.Is(err, filesystem.ErrOperationRetired)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestKernelMountJournaledFixedOffsetWrite(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-journaled-write")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-journaled-write", mountPoint, fuseadapter.WithJournaledWrites(session))
	path := filepath.Join(mountPoint, "file")
	require.NoError(t, os.WriteFile(path, []byte("journaled"), 0o600))
	f, err := os.Open(path)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("journaled"), data)
	requireOperationRetired(t, journal, filesystem.OperationID{
		Filesystem: session.Filesystem, Session: session.Session, Sequence: 1,
	})
}

func TestKernelMountStrictModeMutationsAndReplyAcknowledgement(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-strict")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mount := mountMemoryServiceAtWithOptions(t, svc, "e2e-strict", mountPoint, fuseadapter.WithStrictMode(session))
	path := filepath.Join(mountPoint, "file")
	require.NoError(t, os.WriteFile(path, []byte("strict"), 0o600))
	require.NoError(t, os.Truncate(path, 3))
	f, err := os.Open(path)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("str"), data)
	require.NoError(t, os.Mkdir(filepath.Join(mountPoint, "directory"), 0o700))
	err = os.Rename(path, filepath.Join(mountPoint, "directory", "cross"))
	require.ErrorIs(t, err, syscall.EXDEV)
	require.NoError(t, os.Rename(path, filepath.Join(mountPoint, "renamed")))
	require.NoError(t, os.Remove(filepath.Join(mountPoint, "renamed")))
	directory, err := os.Open(mountPoint)
	require.NoError(t, err)
	require.NoError(t, directory.Sync())
	require.NoError(t, directory.Close())
	requireOperationRetired(t, journal, filesystem.OperationID{
		Filesystem: session.Filesystem, Session: session.Session, Sequence: 1,
	})
	require.NoError(t, mount.unmount())
	_, err = journal.RegisterSession(t.Context(), filesystemID, "e2e-strict")
	require.NoError(t, err)
}

func TestKernelMountStrictModeReclaimsJournalQuota(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-strict-quota")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-strict-quota", mountPoint, fuseadapter.WithStrictMode(session))
	file, err := os.Create(filepath.Join(mountPoint, "file"))
	require.NoError(t, err)
	for range 4200 {
		_, err = file.Write([]byte("x"))
		require.NoError(t, err)
	}
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	stat, err := os.Stat(filepath.Join(mountPoint, "file"))
	require.NoError(t, err)
	require.EqualValues(t, 4200, stat.Size())
	requireOperationRetired(t, journal, filesystem.OperationID{
		Filesystem: session.Filesystem, Session: session.Session, Sequence: 1,
	})
}

func TestKernelMountJournaledCreateAndMkdir(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-journaled-create")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-journaled-create", mountPoint,
		fuseadapter.WithJournaledCreate(session), fuseadapter.WithJournaledMkdir(session),
		fuseadapter.WithJournaledOpen(session), fuseadapter.WithJournaledRelease(session))
	// Linux may report EINTR after a FUSE release has completed. The journal
	// receipts below verify the operation rather than retrying an ambiguous close.
	closeJournaled := func(file *os.File) {
		t.Helper()
		if err := file.Close(); err != nil {
			require.ErrorIs(t, err, syscall.EINTR)
		}
	}
	filePath := filepath.Join(mountPoint, "file")
	file, err := os.Create(filePath)
	require.NoError(t, err)
	require.NoError(t, file.Sync())
	closeJournaled(file)
	file, err = os.Open(filePath)
	require.NoError(t, err)
	require.NoError(t, file.Sync())
	closeJournaled(file)
	directoryPath := filepath.Join(mountPoint, "dir")
	require.NoError(t, os.Mkdir(directoryPath, 0o700))
	directory, err := os.Open(mountPoint)
	require.NoError(t, err)
	require.NoError(t, directory.Sync())
	closeJournaled(directory)
	for sequence := uint64(1); sequence <= 5; sequence++ {
		requireOperationRetired(t, journal, filesystem.OperationID{
			Filesystem: session.Filesystem, Session: session.Session, Sequence: sequence,
		})
	}
}

func TestKernelMountJournaledLeaseRefreshAndFsync(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMountWithOptions(t, filesystem.WithChunkSize(e2eChunkSize),
		filesystem.WithOpenHandleLeaseTTL(2*time.Second))
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-journaled-lease")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-journaled-lease", mountPoint,
		fuseadapter.WithJournaledLeaseRefresh(session))
	file, err := os.Create(filepath.Join(mountPoint, "file"))
	require.NoError(t, err)
	time.Sleep(600 * time.Millisecond)
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	requireOperationRetired(t, journal, filesystem.OperationID{
		Filesystem: session.Filesystem, Session: session.Session, Sequence: 1,
	})
}

func TestKernelMountJournaledMetadataChange(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-journaled-metadata")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-journaled-metadata", mountPoint,
		fuseadapter.WithJournaledMetadata(session))
	path := filepath.Join(mountPoint, "file")
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	require.NoError(t, os.Chmod(path, 0o640))
	f, err := os.Open(path)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	stat, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), stat.Mode().Perm())
	require.NoError(t, os.Truncate(path, 2))
	f, err = os.Open(path)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	stat, err = os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, 2, stat.Size())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("da"), data)
}

func TestKernelMountJournaledUnlinkAndDirectoryFsync(t *testing.T) {
	// Not parallel: it reaches a real FUSE kernel mount. Concurrent mounts
	// hung the race shard on Linux CI past the 30m test timeout.
	if _, err := os.Stat("/dev/fuse"); err != nil {
		skipOrFail(t, "no /dev/fuse: %v", err)
	}
	svc := newMemoryServiceForMount(t)
	journal, err := filesystem.NewOperationJournal(svc)
	require.NoError(t, err)
	filesystemID, err := journal.EnsureFilesystem(t.Context())
	require.NoError(t, err)
	session, err := journal.RegisterSession(t.Context(), filesystemID, "e2e-journaled-unlink")
	require.NoError(t, err)
	mountPoint := t.TempDir()
	mountMemoryServiceAtWithOptions(t, svc, "e2e-journaled-unlink", mountPoint,
		fuseadapter.WithJournaledUnlink(session), fuseadapter.WithJournaledRmdir(session),
		fuseadapter.WithJournaledRename(session))
	path := filepath.Join(mountPoint, "file")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	require.NoError(t, os.Remove(path))
	dir, err := os.Open(mountPoint)
	require.NoError(t, err)
	require.NoError(t, dir.Sync())
	require.NoError(t, dir.Close())
	require.NoError(t, os.WriteFile(path, []byte("new"), 0o600))
	id := filesystem.OperationID{Filesystem: session.Filesystem, Session: session.Session, Sequence: 1}
	requireOperationRetired(t, journal, id)
	require.ErrorIs(t, svc.UnlinkWithOperation(t.Context(), id, filesystem.RootInode, []byte("file")), filesystem.ErrOperationRetired)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), data)
	dirPath := filepath.Join(mountPoint, "dir")
	require.NoError(t, os.Mkdir(dirPath, 0o700))
	require.NoError(t, os.Remove(dirPath))
	dir, err = os.Open(mountPoint)
	require.NoError(t, err)
	require.NoError(t, dir.Sync())
	require.NoError(t, dir.Close())
	require.NoError(t, os.Mkdir(dirPath, 0o700))
	directoryID := filesystem.OperationID{Filesystem: session.Filesystem, Session: session.Session, Sequence: 2}
	requireOperationRetired(t, journal, directoryID)
	require.ErrorIs(t, svc.RmdirWithOperation(t.Context(), directoryID, filesystem.RootInode, []byte("dir")), filesystem.ErrOperationRetired)
	stat, err := os.Stat(dirPath)
	require.NoError(t, err)
	require.True(t, stat.IsDir())
	source := filepath.Join(mountPoint, "source")
	target := filepath.Join(mountPoint, "target")
	require.NoError(t, os.WriteFile(source, []byte("old"), 0o600))
	require.NoError(t, os.Rename(source, target))
	dir, err = os.Open(mountPoint)
	require.NoError(t, err)
	require.NoError(t, dir.Sync())
	require.NoError(t, dir.Close())
	require.NoError(t, os.WriteFile(source, []byte("new"), 0o600))
	renameID := filesystem.OperationID{Filesystem: session.Filesystem, Session: session.Session, Sequence: 3}
	requireOperationRetired(t, journal, renameID)
	require.ErrorIs(t, svc.RenameWithOperation(t.Context(), renameID, filesystem.RootInode, []byte("source"), filesystem.RootInode, []byte("target")), filesystem.ErrOperationRetired)
	sourceData, err := os.ReadFile(source)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), sourceData)
	targetData, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), targetData)
}
