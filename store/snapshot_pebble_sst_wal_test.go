package store

import (
	"bytes"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

type pausedSSTCreateFS struct {
	vfs.FS
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (fs *pausedSSTCreateFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	if fs.armed.Load() && strings.HasSuffix(name, ".sst") {
		fs.once.Do(func() { close(fs.entered) })
		<-fs.release
	}
	file, err := fs.FS.Create(name, category)
	return file, errors.WithStack(err)
}

func TestSSTCheckpointDoesNotWaitForBlockedSSTFlush(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	dir := t.TempDir()
	fs := &pausedSSTCreateFS{FS: vfs.Default, entered: make(chan struct{}), release: make(chan struct{})}
	opts, cache := defaultPebbleOptionsWithCache(false)
	opts.FS = fs
	db, err := pebble.Open(dir, opts)
	require.NoError(t, err)
	src := &pebbleStore{db: db, cache: cache, dir: dir, fsmApplyWriteOpts: pebble.Sync, sstIngestSnapshots: true}
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	var once sync.Once
	release := func() { once.Do(func() { close(fs.release) }) }
	t.Cleanup(release)
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "captured"), nil, 10, 10, 7))
	fs.armed.Store(true)
	flushed := make(chan error, 1)
	go func() { flushed <- db.Flush() }()
	select {
	case <-fs.entered:
	case err := <-flushed:
		t.Fatalf("flush returned without reaching SST creation: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not reach SST creation")
	}
	type captureResult struct {
		snapshot Snapshot
		err      error
	}
	captured := make(chan captureResult, 1)
	go func() {
		snapshot, err := src.Snapshot()
		captured <- captureResult{snapshot: snapshot, err: err}
	}()
	var result captureResult
	blocked := false
	select {
	case result = <-captured:
	case <-time.After(time.Second):
		blocked = true
		t.Error("snapshot capture waited for unrelated SST I/O")
	}
	release()
	require.NoError(t, <-flushed)
	if blocked {
		result = <-captured
	}
	require.NoError(t, result.err)
	t.Cleanup(func() { require.NoError(t, result.snapshot.Close()) })
	var raw bytes.Buffer
	_, err = result.snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.Equal(t, pebbleSSTIngestSnapshotMagic[:], raw.Bytes()[:len(pebbleSSTIngestSnapshotMagic)])
	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	value, err := dst.GetVersionAt(t.Context(), []byte("key"), 100)
	require.NoError(t, err)
	require.Equal(t, uint64(10), value.TS)
	require.Equal(t, "captured", string(value.Value))
}

func TestSSTCheckpointSyncsWALWithoutFlushingMemtable(t *testing.T) {
	setPebbleCacheBytesForTest(t, 8<<20)
	src, fs, release := newRaftDataWALSyncStore(t)
	src.sstIngestSnapshots = true
	src.fsmApplyWriteOpts = pebble.NoSync
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "old"), nil, 5, 5, 6))
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "captured"), nil, 10, 10, 7))
	before := src.db.Metrics().Flush.Count
	require.Zero(t, before)
	fs.armed.Store(true)
	type captureResult struct {
		snapshot Snapshot
		err      error
	}
	captured := make(chan captureResult, 1)
	go func() {
		snapshot, err := src.Snapshot()
		captured <- captureResult{snapshot: snapshot, err: err}
	}()
	select {
	case <-fs.entered:
	case result := <-captured:
		if result.snapshot != nil {
			_ = result.snapshot.Close()
		}
		t.Fatalf("checkpoint returned before syncing the WAL: %v", result.err)
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not reach the WAL sync")
	}
	select {
	case result := <-captured:
		if result.snapshot != nil {
			_ = result.snapshot.Close()
		}
		t.Fatalf("checkpoint acknowledged an unfinished WAL sync: %v", result.err)
	default:
	}
	release()
	result := <-captured
	require.NoError(t, result.err)
	t.Cleanup(func() { require.NoError(t, result.snapshot.Close()) })
	require.Equal(t, before, src.db.Metrics().Flush.Count, "capture must not wait for a memtable-to-SST flush")
	snapshot, ok := result.snapshot.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	logs, err := filepath.Glob(filepath.Join(snapshot.checkpointDir, "*.log"))
	require.NoError(t, err)
	require.NotEmpty(t, logs)
	tables, err := filepath.Glob(filepath.Join(snapshot.checkpointDir, "*.sst"))
	require.NoError(t, err)
	require.Empty(t, tables, "this fixture must recover the captured cut from WAL only")

	// Recycle live WAL state and compact later versions before exporting the
	// independent checkpoint. Neither later data nor progress may leak back.
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "later"), nil, 20, 20, 8))
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("late", "excluded"), nil, 30, 30, 9))
	require.NoError(t, src.db.Flush())
	require.NoError(t, src.db.Compact(t.Context(), []byte{0}, []byte{255}, true))
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.Equal(t, pebbleSSTIngestSnapshotMagic[:], raw.Bytes()[:len(pebbleSSTIngestSnapshotMagic)], "WAL replay must not silently fall back")
	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	latest, err := dst.GetVersionAt(t.Context(), []byte("key"), 100)
	require.NoError(t, err)
	require.Equal(t, uint64(10), latest.TS)
	require.Equal(t, "captured", string(latest.Value))
	historical, err := dst.GetVersionAt(t.Context(), []byte("key"), 5)
	require.NoError(t, err)
	require.Equal(t, "old", string(historical.Value))
	_, err = dst.GetAt(t.Context(), []byte("late"), 100)
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.Equal(t, uint64(10), dst.LastCommitTS())
	index, found, err := dst.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(7), index)
}

func TestSSTCheckpointWithoutWALRetainsLegacySnapshot(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{DisableWAL: true})
	require.NoError(t, err)
	src := &pebbleStore{db: db, dir: dir, fsmApplyWriteOpts: pebble.NoSync, sstIngestSnapshots: true}
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "value"), nil, 10, 10, 7))
	snapshot, err := src.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	require.IsType(t, &pebbleSnapshot{}, snapshot, "WAL-free stores cannot use the WAL checkpoint guarantee")
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	dst := openSSTSnapshotTestStore(t, filepath.Join(t.TempDir(), "dst"))
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	value, err := dst.GetVersionAt(t.Context(), []byte("key"), 100)
	require.NoError(t, err)
	require.Equal(t, uint64(10), value.TS)
	require.Equal(t, "value", string(value.Value))
}
