package store_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestTSORestoreFailedInstallSync(t *testing.T) {
	open := func(t *testing.T, dir string, opts ...store.PebbleStoreOption) (*kv.GuardedTSOStateMachine, store.MVCCStore) {
		t.Helper()
		st, err := store.NewPebbleStore(dir, opts...)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		backing, ok := st.(kv.TSODurableBacking)
		require.True(t, ok)
		f, err := kv.NewDurableTSOStateMachine(nil, backing)
		require.NoError(t, err)
		return &kv.GuardedTSOStateMachine{TSOStateMachine: f}, st
	}
	initialize := func(t *testing.T, f *kv.GuardedTSOStateMachine, index, floor uint64) {
		t.Helper()
		var scalars [16]byte // legacy V2: physical ceiling followed by allocation floor
		binary.BigEndian.PutUint64(scalars[8:], floor)
		require.NoError(t, f.InitializeLegacyControl(t.Context(), index, index, bytes.NewReader(scalars[:]), nil))
	}
	src, _ := open(t, t.TempDir())
	initialize(t, src, 10, 90)
	snap, err := src.CaptureOwnerSnapshotAt(10)
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	for call, phase := range []string{"database", "parent"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			failure := errors.New("injected " + phase + " sync failure")
			dst, st := open(t, dir, store.FailInstallDirectorySync(call+1, failure))
			initialize(t, dst, 4, 80)
			require.ErrorIs(t, dst.RestoreAt(10, bytes.NewReader(image.Bytes())), failure)
			require.EqualValues(t, 80, dst.AllocationFloor())
			require.EqualValues(t, 4, dst.AppliedConfigurationIndex())
			checkBacking := func(st store.MVCCStore) {
				t.Helper()
				backing, ok := st.(kv.TSODurableBacking)
				require.True(t, ok)
				f, err := kv.NewDurableTSOStateMachine(nil, backing)
				require.NoError(t, err)
				require.EqualValues(t, 80, f.AllocationFloor())
				require.EqualValues(t, 4, f.AppliedConfigurationIndex())
				reader, ok := st.(raftengine.AppliedIndexReader)
				require.True(t, ok)
				index, present, err := reader.LastAppliedIndex()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 4, index)
			}
			checkBacking(st)
			for range 2 {
				require.NoError(t, st.Close())
				_, st = open(t, dir)
				checkBacking(st)
			}
		})
	}
}
