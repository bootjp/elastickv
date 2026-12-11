package store

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOwnedSnapshotPreventsSourceReplacement(t *testing.T) {
	for _, operation := range []string{"restore", "close"} {
		t.Run(operation, func(t *testing.T) {
			ps := openSSTSnapshotTestStore(t, t.TempDir())
			snapshot, err := ps.CaptureOwnerSnapshot()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
			var image bytes.Buffer
			_, err = snapshot.WriteTo(&image)
			require.NoError(t, err)
			if operation == "restore" {
				require.Error(t, ps.Restore(bytes.NewReader(image.Bytes())))
			} else {
				require.Error(t, ps.Close())
			}
			// Rejection leaves the source and the captured view usable.
			_, err = snapshot.WriteTo(&bytes.Buffer{})
			require.NoError(t, err)
			require.NoError(t, snapshot.Close())
			if operation == "restore" {
				require.NoError(t, ps.Restore(bytes.NewReader(image.Bytes())))
			}
		})
	}
}

func TestOwnedSnapshotPinsReleaseExactlyOnce(t *testing.T) {
	ps, _, _ := newRaftDataWALSyncStore(t)
	first, err := ps.CaptureOwnerSnapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })
	second, err := ps.CaptureOwnerSnapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	require.NoError(t, first.Close())
	require.NoError(t, first.Close())
	require.Error(t, ps.Close(), "closing one handle twice must not release the other")
	_, err = second.WriteTo(&bytes.Buffer{})
	require.NoError(t, err)
	require.NoError(t, second.Close())
	require.Zero(t, ps.ownedSnapshotPins.Load())
}
