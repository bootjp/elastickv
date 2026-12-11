package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type indexedWithoutMarkerValidator struct{ store.MVCCStore }

func (s *indexedWithoutMarkerValidator) CaptureOwnerSnapshotAt(index uint64) (store.Snapshot, error) {
	capturer, ok := s.MVCCStore.(store.IndexedOwnerSnapshotCapturer)
	if !ok {
		return nil, store.ErrNotSupported
	}
	return capturer.CaptureOwnerSnapshotAt(index)
}

func TestIndexedKVSnapshotRequiresMarkerValidator(t *testing.T) {
	t.Parallel()
	backing, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backing.Close()) })
	wrapped := &indexedWithoutMarkerValidator{MVCCStore: backing}
	for _, st := range []store.MVCCStore{wrapped, NewLeaderRoutedStore(wrapped, nil)} {
		f, ok := NewKvFSMWithHLC(st, nil).(*kvFSM)
		require.True(t, ok)
		require.ErrorIs(t, f.ValidateSnapshotMarker(1), store.ErrNotSupported)
	}
	ordinary, ok := NewKvFSMWithHLC(store.NewMVCCStore(), nil).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, ordinary.ValidateSnapshotMarker(1))
}

func TestIndexedKVSnapshotRoutedBacking(t *testing.T) {
	local, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	f, ok := NewKvFSMWithHLC(NewLeaderRoutedStore(local, nil), NewHLC()).(*kvFSM)
	require.True(t, ok)
	f.hlc.SetPhysicalCeiling(100)
	snap, err := f.CaptureOwnerSnapshotAt(10)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	f.hlc.SetPhysicalCeiling(200)
	require.NoError(t, f.SetDurableAppliedIndex(11))
	failed, err := f.CaptureOwnerSnapshotAt(10)
	require.ErrorContains(t, err, "ahead")
	require.Nil(t, failed)

	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	dst, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	clock := NewHLC()
	restored, ok := NewKvFSMWithHLC(dst, clock).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, restored.Restore(&raw))
	idx, present, err := restored.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 10, idx)
	require.EqualValues(t, 100, hlcCeilingFromHLC(clock))
}

func TestIndexedKVSnapshotRequiresCapableBacking(t *testing.T) {
	local := &snapshotDispatchStore{MVCCStore: store.NewMVCCStore()}
	t.Cleanup(func() { require.NoError(t, local.Close()) })
	for _, backing := range []store.MVCCStore{local, NewLeaderRoutedStore(local, nil)} {
		f, ok := NewKvFSMWithHLC(backing, nil).(*kvFSM)
		require.True(t, ok)
		snap, err := f.CaptureOwnerSnapshotAt(10)
		require.ErrorIs(t, err, store.ErrNotSupported)
		require.Nil(t, snap)
	}
	require.Zero(t, local.standard)
	require.Zero(t, local.owned)
}
