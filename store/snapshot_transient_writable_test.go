package store

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/cockroachdb/pebble/v2/objstorage"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Observe the file below the constructor selected by the real snapshot handle.
type snapshotScratchFile struct {
	vfs.File
	writes, syncs, closes int
	write                 func([]byte) (int, error)
	closeErr              error
}

func (f *snapshotScratchFile) Write(p []byte) (int, error) {
	f.writes++
	if f.write != nil {
		return f.write(p)
	}
	return f.File.Write(p)
}

func (f *snapshotScratchFile) Sync() error {
	f.syncs++
	return f.File.Sync()
}

func (f *snapshotScratchFile) Close() error {
	f.closes++
	if err := f.File.Close(); err != nil {
		return err
	}
	return f.closeErr
}

type snapshotScratchFiles []*snapshotScratchFile

func (files *snapshotScratchFiles) record(next snapshotWritableConstructor) snapshotWritableConstructor {
	return func(file vfs.File) objstorage.Writable {
		f := &snapshotScratchFile{File: file}
		*files = append(*files, f)
		return next(f)
	}
}

func (files snapshotScratchFiles) requireFinished(t *testing.T, manifest pebbleSSTIngestManifest, syncsPerFile int) {
	t.Helper()
	require.Greater(t, len(manifest.Files), 1)
	require.Len(t, files, len(manifest.Files))
	for i, f := range files {
		require.Positive(t, f.writes)
		require.Equal(t, 1, f.closes)
		assert.Equal(t, syncsPerFile, f.syncs, manifest.Files[i].Name)
	}
}

func createSnapshotScratchFile(t *testing.T, fs vfs.FS, name string) *snapshotScratchFile {
	t.Helper()
	f, err := fs.Create(name, vfs.WriteCategoryUnspecified)
	require.NoError(t, err)
	return &snapshotScratchFile{File: f}
}

func readSnapshotScratchFile(t *testing.T, fs vfs.FS, name string) []byte {
	t.Helper()
	f, err := fs.Open(name)
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	return b
}

func TestTransientSnapshotWritableFinish(t *testing.T) {
	for _, tc := range []struct {
		name         string
		size         int
		directWrites int
	}{
		{"buffered", 8, 0},
		{"direct", 64 << 10, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := vfs.NewMem()
			f := createSnapshotScratchFile(t, fs, "scratch")
			w := newTransientSnapshotWritable(f)
			want := bytes.Repeat([]byte{'x'}, tc.size)
			require.NoError(t, w.Write(bytes.Clone(want)))
			require.Equal(t, tc.directWrites, f.writes)
			require.NoError(t, w.Finish())
			require.Equal(t, 1, f.writes)
			require.Zero(t, f.syncs)
			require.Equal(t, 1, f.closes)
			require.Equal(t, want, readSnapshotScratchFile(t, fs, "scratch"))
		})
	}
}

func TestTransientSnapshotWritableErrors(t *testing.T) {
	writeErr := errors.New("scratch write")
	closeErr := errors.New("scratch close")
	for _, tc := range []struct {
		name     string
		direct   bool
		shortBy  int
		writeErr error
		closeErr error
		wantErr  error
	}{
		{name: "short direct", direct: true, shortBy: 1, wantErr: io.ErrShortWrite},
		{name: "zero direct", direct: true, shortBy: 64 << 10, wantErr: io.ErrShortWrite},
		{name: "short flush", shortBy: 1, wantErr: io.ErrShortWrite},
		{name: "write before close", direct: true, writeErr: writeErr, closeErr: closeErr, wantErr: writeErr},
		{name: "flush", writeErr: writeErr, wantErr: writeErr},
		{name: "flush before close", writeErr: writeErr, closeErr: closeErr, wantErr: writeErr},
		{name: "close", closeErr: closeErr, wantErr: closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := createSnapshotScratchFile(t, vfs.NewMem(), "scratch")
			f.closeErr = tc.closeErr
			f.write = func(p []byte) (int, error) {
				// Fail promptly even if a zero-progress write is incorrectly retried.
				if f.writes > 1 {
					return 0, errors.New("unexpected retry")
				}
				if tc.writeErr != nil {
					return 0, tc.writeErr
				}
				return len(p) - tc.shortBy, nil
			}
			w := newTransientSnapshotWritable(f)
			if tc.direct {
				require.ErrorIs(t, w.Write(make([]byte, 64<<10)), tc.wantErr)
				require.ErrorIs(t, w.Write([]byte("again")), tc.wantErr)
			} else {
				require.NoError(t, w.Write([]byte("buffered")))
				require.Zero(t, f.writes)
			}
			require.ErrorIs(t, w.Finish(), tc.wantErr)
			require.Equal(t, 1, f.writes)
			require.Zero(t, f.syncs)
			require.Equal(t, 1, f.closes)
		})
	}
}

func TestTransientSnapshotWritableAbort(t *testing.T) {
	fs := vfs.NewMem()
	f := createSnapshotScratchFile(t, fs, "scratch")
	f.closeErr = errors.New("discarded close error")
	w := newTransientSnapshotWritable(f)
	require.NoError(t, w.Write([]byte("buffered")))
	w.Abort()
	require.Zero(t, f.writes)
	require.Zero(t, f.syncs)
	require.Equal(t, 1, f.closes)
	require.Empty(t, readSnapshotScratchFile(t, fs, "scratch"))
}

func TestTransientSnapshotWritableCrashLoss(t *testing.T) {
	fs := vfs.NewCrashableMem()
	want := []byte("finished SST scratch bytes")
	for name, constructor := range map[string]snapshotWritableConstructor{
		"transient": newTransientSnapshotWritable,
		"ordinary":  objstorageprovider.NewFileWritable,
	} {
		w := constructor(createSnapshotScratchFile(t, fs, name))
		require.NoError(t, w.Write(bytes.Clone(want)))
		require.NoError(t, w.Finish())
		require.Equal(t, want, readSnapshotScratchFile(t, fs, name))
	}
	// Persist both names to isolate scratch content loss from name loss.
	// This VFS does not model the outer FSM file's OS directory durability.
	dir, err := fs.OpenDir(".")
	require.NoError(t, err)
	require.NoError(t, dir.Sync())
	require.NoError(t, dir.Close())
	crashed := fs.CrashClone(vfs.CrashCloneCfg{})
	require.Empty(t, readSnapshotScratchFile(t, crashed, "transient"))
	require.Equal(t, want, readSnapshotScratchFile(t, crashed, "ordinary"))
}

func TestSnapshotSSTBuilderFailedFinish(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	writeSSTSnapshotTestData(t, src)
	snap, ok := captureOwnedForTest(t, src).(*ownedPebbleSnapshot)
	require.True(t, ok)
	metadata, err := readPebbleSnapshotMetadata(snap.pin)
	require.NoError(t, err)
	parent := t.TempDir()
	closeErr := errors.New("failed scratch close")
	var files snapshotScratchFiles
	record := files.record(snap.newWritable)
	failClose := func(file vfs.File) objstorage.Writable {
		w := record(file)
		files[len(files)-1].closeErr = closeErr
		return w
	}
	// A large target leaves one real SST writer open for the final Finish.
	bundle, err := buildSnapshotSSTs(snap.pin, snap.format, parent, "export-", metadata, 1<<20, false, failClose)
	require.ErrorIs(t, err, closeErr)
	require.Nil(t, bundle)
	require.Len(t, files, 1)
	require.Positive(t, files[0].writes)
	require.Equal(t, 1, files[0].closes)
	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	require.Empty(t, entries)
}
