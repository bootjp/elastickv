package kv

import (
	"bufio"
	"bytes"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type snapshotDispatchStore struct {
	store.MVCCStore
	standard, owned int
}

func (s *snapshotDispatchStore) Snapshot() (store.Snapshot, error) {
	s.standard++
	return s.MVCCStore.Snapshot()
}

func (s *snapshotDispatchStore) CaptureOwnerSnapshot() (store.Snapshot, error) {
	s.owned++
	return s.MVCCStore.Snapshot()
}

func TestKVOwnerSnapshotDispatch(t *testing.T) {
	st := &snapshotDispatchStore{MVCCStore: store.NewMVCCStore()}
	defer func() { require.NoError(t, st.Close()) }()
	f := NewKvFSMWithHLC(st, nil)
	standard, err := f.Snapshot()
	require.NoError(t, err)
	require.NoError(t, standard.Close())
	require.Equal(t, 1, st.standard)
	require.Zero(t, st.owned)
	owner, ok := f.(raftengine.OwnerSnapshotCapturer)
	require.True(t, ok)
	snap, err := owner.CaptureOwnerSnapshot()
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.Equal(t, 1, st.standard)
	require.Equal(t, 1, st.owned)
}

func TestKVOwnerSnapshotHeaderAndStoreCut(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir(), store.WithSSTIngestSnapshots(true))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	cutover := &staticCutoverSource{v: 5}
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	f.cutoverSource = cutover
	f.hlc.SetPhysicalCeiling(100)
	cp := encryption.SnapshotCheckpoint{Index: 6, State: [32]byte{1}}
	f.encryption = &checkpointApplier{checkpoint: cp}
	require.NoError(t, f.captureEncryptionCheckpoint(6))
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("cut"), 7, 0))
	snap, err := f.CaptureOwnerSnapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snap.Close()) })
	cutover.v = 9
	f.hlc.SetPhysicalCeiling(200)
	f.encryption = &checkpointApplier{checkpoint: encryption.SnapshotCheckpoint{Index: 9, State: [32]byte{2}}}
	require.NoError(t, f.captureEncryptionCheckpoint(9))
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("later"), 10, 0))
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	reader := bufio.NewReader(bytes.NewReader(raw.Bytes()))
	ceiling, index, restoredCP, err := ReadSnapshotHeaderWithCheckpoint(reader)
	require.NoError(t, err)
	require.Equal(t, uint64(100), ceiling)
	require.Equal(t, uint64(5), index)
	require.Equal(t, cp, restoredCP)
	bodyMagic, err := reader.Peek(8)
	require.NoError(t, err)
	require.Equal(t, "EKVSSTI1", string(bodyMagic))
	require.NoError(t, snap.Close())
	require.NoError(t, snap.Close())
	var afterClose bytes.Buffer
	n, err := snap.WriteTo(&afterClose)
	require.Error(t, err)
	require.Zero(t, n)
	require.Zero(t, afterClose.Len(), "closed KV handle cannot emit even the header")
	require.NoError(t, f.Restore(&raw))
	require.Equal(t, cp, f.encryptionCheckpoint)
	v, err := st.GetAt(t.Context(), []byte("key"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("cut"), v)
}

func TestKVOwnerSnapshotGatesAndFallback(t *testing.T) {
	tracker := NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))
	f := newBackupTestFSMWithGroup(t, tracker, 7)
	pin := backupTrackerTestPinID(1)
	require.NoError(t, haltApplyOf(f.Apply(EncodeBackupPinEntry(BackupPinEntry{
		PinID: pin, ReadTS: 75, Deadline: time.Now().Add(time.Hour),
	}))))
	snap, err := f.CaptureOwnerSnapshot()
	require.Nil(t, snap)
	require.ErrorIs(t, err, ErrBackupSnapshotBlocked)
	require.ErrorIs(t, err, raftengine.ErrSnapshotDeferred)
	require.NoError(t, haltApplyOf(f.Apply(EncodeBackupReleaseEntry(BackupReleaseEntry{PinID: pin}))))

	// This wrapper exposes the standard store API and the checkpoint gate,
	// so capture must still enforce the gate and support the generic image.
	st := &durableCheckpointFixture{MVCCStore: f.store, checkpoint: encryption.SnapshotCheckpoint{Index: 6}}
	f.store = st
	snap, err = f.CaptureOwnerSnapshot()
	require.Nil(t, snap)
	require.ErrorContains(t, err, "durable tail must reconcile")
	f.encryptionCheckpoint = st.checkpoint
	require.NoError(t, st.PutAt(t.Context(), []byte("generic"), []byte("cut"), 80, 0))
	snap, err = f.CaptureOwnerSnapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snap.Close()) }()
	var raw bytes.Buffer
	_, err = snap.WriteTo(&raw)
	require.NoError(t, err)
	target := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	require.NoError(t, NewKvFSMWithHLC(target, nil).Restore(&raw))
	v, err := target.GetAt(t.Context(), []byte("generic"), 80)
	require.NoError(t, err)
	require.Equal(t, []byte("cut"), v)
}

func TestBackedTSODoesNotAdvertiseOwnerSnapshot(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir(), store.WithSSTIngestSnapshots(true))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	backing, ok := st.(TSODurableBacking)
	require.True(t, ok)
	f, err := NewDurableTSOStateMachine(NewHLC(), backing)
	require.NoError(t, err)
	_, ok = any(f).(raftengine.OwnerSnapshotCapturer)
	require.False(t, ok)
}
