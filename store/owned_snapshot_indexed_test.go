package store

import (
	"bytes"
	"encoding/binary"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

func TestIndexedOwnerSnapshotRejectsInvalidMarker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marker []byte
		reason string
	}{
		{"empty", []byte{}, "0 bytes"},
		{"short", make([]byte, 7), "7 bytes"},
		{"oversized", make([]byte, 9), "9 bytes"},
		{"ahead", binary.LittleEndian.AppendUint64(nil, 11), "ahead"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := openSSTSnapshotTestStore(t, t.TempDir())
			require.NoError(t, src.db.Set(metaAppliedIndexBytes, tc.marker, pebble.Sync))
			snap, err := src.CaptureOwnerSnapshotAt(10)
			require.ErrorContains(t, err, tc.reason)
			require.Nil(t, snap)
			value, closer, err := src.db.Get(metaAppliedIndexBytes)
			require.NoError(t, err)
			require.True(t, bytes.Equal(value, tc.marker))
			require.NoError(t, closer.Close())
			require.NoError(t, src.Close())
		})
	}
}

func TestIndexedOwnerSnapshotFailureReleasesSource(t *testing.T) {
	src := openFenceDB(t, t.TempDir(), &pebble.Options{DisableWAL: true}, pebble.NoSync)
	snap, err := src.CaptureOwnerSnapshotAt(10)
	require.ErrorContains(t, err, "WAL disabled")
	require.Nil(t, snap)
	require.NoError(t, src.Close())
	snap, err = src.CaptureOwnerSnapshotAt(10)
	require.ErrorIs(t, err, pebble.ErrClosed)
	require.Nil(t, snap)
}

// A crash clone only includes synced bytes. Even an equal marker can have
// come from a NoSync data batch, so capture must reach the WAL in both cases.
func TestIndexedOwnerSnapshotSyncAndReopen(t *testing.T) {
	for name, start := range map[string]uint64{"lower": 9, "equal": 10} {
		t.Run(name, func(t *testing.T) {
			disk := vfs.NewCrashableMem()
			src := openFenceDB(t, "db", &pebble.Options{FS: disk}, pebble.NoSync)
			require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "cut"), nil, 1, 2, start))
			snap, err := src.CaptureOwnerSnapshotAt(10)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, snap.Close()) })
			reopened := openFenceDB(t, "db", &pebble.Options{FS: disk.CrashClone(vfs.CrashCloneCfg{}), ErrorIfNotExists: true}, pebble.NoSync)
			requireIndexedCut(t, reopened)
		})
	}
}

func requireIndexedCut(t *testing.T, db *pebbleStore) {
	t.Helper()
	raw, closer, err := db.db.Get(metaAppliedIndexBytes)
	require.NoError(t, err)
	require.Equal(t, binary.LittleEndian.AppendUint64(nil, 10), bytes.Clone(raw))
	require.NoError(t, closer.Close())
	v, err := db.GetAt(t.Context(), []byte("row"), 100)
	require.NoError(t, err)
	require.Equal(t, "cut", string(v))
}

func TestOwnedSnapshotV2PinnedWatermark(t *testing.T) {
	for name, sst := range map[string]bool{"native": false, "sst-enabled": true} {
		t.Run(name, func(t *testing.T) {
			src := openTestMemComparableStore(t, pebbleMemComparableKeys)
			src.sstIngestSnapshots = sst
			key := []byte("row")
			require.NoError(t, src.PutAt(t.Context(), key, []byte("before"), 12, 0))
			pin, err := src.CaptureOwnerSnapshotAt(7)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pin.Close()) })
			require.NoError(t, src.PutAt(t.Context(), key, []byte("after"), 15, 0))
			var out bytes.Buffer
			_, err = pin.WriteTo(&out)
			require.NoError(t, err)
			require.GreaterOrEqual(t, out.Len(), 16)
			require.Equal(t, pebbleSnapshotV2Magic[:], out.Bytes()[:8])
			require.Equal(t, uint64(12), binary.LittleEndian.Uint64(out.Bytes()[8:16]))
			dst := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.NoError(t, dst.Restore(&out))
			got, err := dst.GetAt(t.Context(), key, 15)
			require.NoError(t, err)
			require.Equal(t, []byte("before"), got)
		})
	}
}

func TestIndexedOwnerSnapshotApplyAndExport(t *testing.T) {
	src, fs, release := newRaftDataWALSyncStore(t)
	src.sstIngestSnapshots = true
	// Start with data but no applied marker.
	require.NoError(t, src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "cut"), nil, 1, 2, 0))
	fs.armed.Store(true)
	type result struct {
		snapshot Snapshot
		err      error
	}
	done := make(chan result, 1)
	go func() {
		snap, err := src.CaptureOwnerSnapshotAt(10)
		done <- result{snap, err}
	}()
	select {
	case <-fs.entered:
	case r := <-done:
		if r.snapshot != nil {
			require.NoError(t, r.snapshot.Close())
		}
		t.Fatalf("capture returned before syncing missing marker: %v", r.err)
	case <-time.After(5 * time.Second):
		t.Fatal("capture never entered WAL sync")
	}
	// Queue a DB writer before allowing the sync to finish. If capture
	// drops dbMu and tries to pin in a second critical section, Close
	// wins the lock and retires the source first.
	closed := make(chan error, 1)
	go func() { closed <- src.Close() }()
	require.Eventually(t, func() bool {
		if !src.dbMu.TryRLock() {
			return true
		}
		src.dbMu.RUnlock()
		return false
	}, 5*time.Second, time.Millisecond)
	apply := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		apply <- src.ApplyMutationsRaftAt(t.Context(), raftEntryPut("row", "later"), nil, 3, 4, 11)
	}()
	<-started
	release()
	r := <-done
	require.NoError(t, r.err)
	t.Cleanup(func() { require.NoError(t, r.snapshot.Close()) })
	require.ErrorContains(t, <-closed, "unreleased owned snapshot")
	require.NoError(t, <-apply)
	owned, ok := r.snapshot.(*ownedPebbleSnapshot)
	require.True(t, ok)
	for _, format := range []string{"sst", "fallback"} {
		t.Run(format, func(t *testing.T) {
			magic := pebbleSSTIngestSnapshotMagic[:]
			if format == "fallback" {
				owned.storeDir = filepath.Join(t.TempDir(), "missing", "db")
				magic = pebbleSnapshotMagic[:]
			}
			var raw bytes.Buffer
			_, err := r.snapshot.WriteTo(&raw)
			require.NoError(t, err)
			require.True(t, bytes.HasPrefix(raw.Bytes(), magic))
			dst := openSSTSnapshotTestStore(t, t.TempDir())
			require.NoError(t, dst.Restore(&raw))
			requireIndexedCut(t, dst)
		})
	}
	require.NoError(t, r.snapshot.Close())
	require.NoError(t, r.snapshot.Close())
	n, err := r.snapshot.WriteTo(io.Discard)
	require.Error(t, err)
	require.Zero(t, n)
	require.NoError(t, src.Close())
}
