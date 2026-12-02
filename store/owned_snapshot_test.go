package store

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"
)

func TestOwnerSnapshotCaptureAvoidsCheckpointIO(t *testing.T) {
	src, fs, release := newRaftDataWALSyncStore(t)
	src.sstIngestSnapshots = true
	src.fsmApplyWriteOpts = pebble.NoSync
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "captured"), nil, 10, 10, 7))
	fs.armed.Store(true)
	type result struct {
		snap Snapshot
		err  error
	}
	done := make(chan result, 1)
	go func() {
		snap, err := src.CaptureOwnerSnapshot()
		done <- result{snap, err}
	}()
	var r result
	select {
	case <-fs.entered:
		release()
		r = <-done
		t.Error("owner capture reached a blocked WAL sync")
	case r = <-done:
	}
	require.NoError(t, r.err)
	defer func() { require.NoError(t, r.snap.Close()) }()
	artifacts, err := filepath.Glob(src.dir + "-sst-*")
	require.NoError(t, err)
	require.Empty(t, artifacts, "owner capture created scratch before materialization")
}

func captureOwnedForTest(t *testing.T, src *pebbleStore) Snapshot {
	t.Helper()
	snap, err := src.CaptureOwnerSnapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	return snap
}

func TestOwnerSnapshotDoesNotAttemptFailedCheckpoint(t *testing.T) {
	dir := t.TempDir()
	var armed atomic.Bool
	var attempts atomic.Int32
	opts, cache := defaultPebbleOptionsWithCache(false)
	opts.FS = errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if armed.Load() && op.Kind == errorfs.OpMkdirAll && strings.HasPrefix(op.Path, dir+"-sst-checkpoint-") {
			attempts.Add(1)
			return errorfs.ErrInjected
		}
		return nil
	}))
	db, err := pebble.Open(dir, opts)
	require.NoError(t, err)
	src := &pebbleStore{db: db, cache: cache, dir: dir, sstIngestSnapshots: true, fsmApplyWriteOpts: pebble.Sync}
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "cut"), nil, 10, 10, 7))
	armed.Store(true)
	snap := captureOwnedForTest(t, src)
	require.Zero(t, attempts.Load())
	require.NoError(t, snap.Close())
	// Positive control: the same fault is reached by ordinary capture, which
	// still succeeds by returning the native fallback.
	ordinary, err := src.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, ordinary.Close()) }()
	require.Positive(t, attempts.Load())
	require.IsType(t, &pebbleSnapshot{}, ordinary)
}

func TestOwnerSnapshotEncryptedAdoptedCut(t *testing.T) {
	fixture := adoptedEncryptedFixture(t)
	src, ok := fixture.mvcc.(*pebbleStore)
	require.True(t, ok)
	src.sstIngestSnapshots = true
	src.sstIngestTargetFileBytes = 64
	ctx := t.Context()
	require.NoError(t, src.PutAt(ctx, []byte("history"), []byte("old"), 21, 0))
	require.NoError(t, src.PutAt(ctx, []byte("history"), []byte("cut"), 25, 0))
	require.NoError(t, src.PutAt(ctx, []byte("retired"), []byte("hidden"), 15, 0))
	record := retirementTestRecord()
	record.ID, record.JobID = "job/9/retired", 9
	record.StartKey, record.EndKey = []byte("r"), []byte("s")
	require.NoError(t, src.ApplyRaftEntry(ctx, 5, func(entry context.Context) error {
		if _, err := StageRaftEntryProgress(entry, 5); err != nil {
			return err
		}
		return src.StageVersionRetirement(entry, record)
	}))
	src.SetMinRetainedTS(2)
	started, err := src.beginCompaction(3)
	require.NoError(t, err)
	require.True(t, started)
	// Materialize an independent oracle before later activity. Release this
	// reference pin immediately so only the owned pin protects the old rows.
	rows := func(st *pebbleStore) []byte {
		ref := st.db.NewSnapshot()
		defer func() { require.NoError(t, ref.Close()) }()
		var b bytes.Buffer
		require.NoError(t, writePebbleSnapshotEntries(ref, &b))
		return b.Bytes()
	}
	wantRows := rows(src)
	snap := captureOwnedForTest(t, src)
	require.NoError(t, src.ApplyMutationsRaftAt(ctx, raftEntryPut("history", "future"), nil, 40, 40, 6))
	reclaimed, err := src.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, reclaimed.DeletedRows)
	require.NoError(t, src.Compact(ctx, 40))
	require.NoError(t, src.db.Flush())
	require.NoError(t, src.db.Compact(ctx, []byte{0}, []byte{255}, true))
	require.NotEqual(t, wantRows, rows(src))

	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	manifest, err := readPebbleSSTIngestManifest(bytes.NewReader(raw.Bytes()))
	require.NoError(t, err)
	require.Greater(t, len(manifest.Files), 1)
	require.Equal(t, uint64(25), manifest.LastCommitTS)
	require.Equal(t, uint64(2), manifest.MinRetainedTS)
	require.Equal(t, uint64(3), manifest.PendingMinRetainedTS)
	require.NotNil(t, manifest.AppliedIndex)
	require.Equal(t, uint64(5), *manifest.AppliedIndex)

	dir := filepath.Join(t.TempDir(), "restored")
	opt := WithEncryption(fixture.cipher, encryption.NewDeterministicNonceFactory(2, 1), func() (uint32, bool) { return fixture.keyID, true })
	dst := openSSTSnapshotTestStore(t, dir, opt)
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	require.NoError(t, dst.Close())
	dst.db = nil // fixture cleanup no longer owns the closed DB
	dst = openSSTSnapshotTestStore(t, dir, opt)
	require.Equal(t, wantRows, rows(dst))
	retirement := retirementStoreForTest(t, dst)
	require.NoError(t, retirement.ConfigureVersionRetirement(retirementTestCompiler))
	require.NoError(t, retirement.VersionAdoptionReady(ctx))
	assertAdoptedRowsForTest(t, dst, 3)
	_, err = dst.GetAt(ctx, []byte("retired"), 30)
	require.ErrorIs(t, err, ErrKeyNotFound)
	reclaimed, err = dst.ReclaimVersionRetirement(ctx, record.JobID, record.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, reclaimed.DeletedRows)
	v, err := dst.GetAt(ctx, []byte("history"), 21)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), v)
}

func TestOwnerSnapshotAppliedIndexPresence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		present bool
	}{{"absent", false}, {"zero", true}} {
		t.Run(tc.name, func(t *testing.T) {
			src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
			if tc.present {
				require.NoError(t, src.SetDurableAppliedIndex(0))
			}
			snap := captureOwnedForTest(t, src)
			require.NoError(t, src.SetDurableAppliedIndex(9))
			var raw bytes.Buffer
			_, err := snap.WriteTo(&raw)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			manifest, err := readPebbleSSTIngestManifest(bytes.NewReader(raw.Bytes()))
			require.NoError(t, err)
			require.Equal(t, tc.present, manifest.AppliedIndex != nil)
			require.NoError(t, src.Restore(bytes.NewReader(raw.Bytes())))
			idx, present, err := src.LastAppliedIndex()
			require.NoError(t, err)
			require.Equal(t, tc.present, present)
			require.Zero(t, idx)
		})
	}
}

func TestOwnerSnapshotNativeFallbackCut(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "captured"), nil, 10, 10, 7))
	snap := captureOwnedForTest(t, src)
	owned, ok := snap.(*ownedPebbleSnapshot)
	require.True(t, ok)
	// Give MkdirTemp a missing parent while keeping the real DB and its pin live.
	owned.storeDir = filepath.Join(t.TempDir(), "missing", "db")
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "later"), nil, 20, 20, 8))
	var raw bytes.Buffer
	_, err := snap.WriteTo(&raw)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(raw.Bytes(), pebbleSnapshotMagic[:]))
	require.NoError(t, snap.Close())
	require.NoError(t, src.Restore(bytes.NewReader(raw.Bytes())))
	v, err := src.GetAt(t.Context(), []byte("key"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("captured"), v)
	idx, present, err := src.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, uint64(7), idx)
}

// Stop on the first output byte, with the worker and its bundle still live.
type pausedSnapshotOutput struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	bytes.Buffer
}

func (w *pausedSnapshotOutput) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.entered)
		<-w.release
	})
	return w.Buffer.Write(p)
}

func TestOwnerSnapshotApplyDuringWriteAndRetire(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	snap := captureOwnedForTest(t, src)
	out := &pausedSnapshotOutput{entered: make(chan struct{}), release: make(chan struct{})}
	write := make(chan error, 1)
	go func() {
		_, err := snap.WriteTo(out)
		write <- err
	}()
	select {
	case <-out.entered:
	case err := <-write:
		t.Fatalf("export finished before streaming: %v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- snap.Close() }()
	err := src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "later"), nil, 20, 20, 8)
	select {
	case <-closed:
		close(out.release)
		<-write
		t.Fatal("close completed during export")
	default:
	}
	close(out.release)
	require.NoError(t, err)
	require.NoError(t, <-write)
	require.NoError(t, <-closed)
	require.Zero(t, src.db.Metrics().Snapshots.Count)
	require.NoError(t, snap.Close())
	n, err := snap.WriteTo(io.Discard)
	require.Error(t, err)
	require.Zero(t, n)
}

type failAfterSnapshotMagic struct {
	bytes.Buffer
	failed bool
}

func (w *failAfterSnapshotMagic) Write(p []byte) (int, error) {
	if !w.failed && w.Len() == len(pebbleSSTIngestSnapshotMagic) {
		w.failed = true
		n, _ := w.Buffer.Write(p[:1])
		return n, io.ErrClosedPipe
	}
	return w.Buffer.Write(p)
}

func TestOwnerSnapshotAbandonAndPartialWrite(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	abandoned := captureOwnedForTest(t, src)
	require.Equal(t, 1, src.db.Metrics().Snapshots.Count)
	require.NoError(t, abandoned.Close())
	require.NoError(t, abandoned.Close())
	require.Zero(t, src.db.Metrics().Snapshots.Count)
	n, err := abandoned.WriteTo(io.Discard)
	require.Error(t, err)
	require.Zero(t, n)

	snap := captureOwnedForTest(t, src)
	out := &failAfterSnapshotMagic{}
	n, err = snap.WriteTo(out)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.EqualValues(t, len(pebbleSSTIngestSnapshotMagic)+1, n)
	require.EqualValues(t, n, out.Len(), "a second stream must never follow partial output")
	require.True(t, bytes.HasPrefix(out.Bytes(), pebbleSSTIngestSnapshotMagic[:]))
	artifacts, err := filepath.Glob(src.dir + "-sst-*")
	require.NoError(t, err)
	require.Empty(t, artifacts)
}
