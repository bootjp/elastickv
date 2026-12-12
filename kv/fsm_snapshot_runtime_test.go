package kv

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestReceivedSnapshotRuntimeReload(t *testing.T) {
	fsm := newSnapshotRuntimeTestFSM(t)
	image := jointRecoverySnapshot(t, newSnapshotRuntimeTestFSM(t))
	state := replicatedPinStateRecord{
		Version: replicatedPinStateVersion, AppliedIndex: 2,
		Pins: replicatedBackupPins{Epoch: 4, WriteTimestampFloor: 12},
	}
	raw, err := json.Marshal(state)
	require.NoError(t, err)
	walCompleted := false
	err = fsm.RestoreRaftSnapshotGenerationTail(bytes.NewReader(image), 1, 2, []byte("selected"), func(candidate raftengine.StateMachine) error {
		writeSnapshotRuntimeControl(t, testutil.RequireType[*kvFSM](t, candidate), replicatedPinStateKey, raw, 2)
		return nil
	}, func() error {
		walCompleted = true
		return nil
	})
	require.NoError(t, err)
	require.True(t, walCompleted)
	require.Same(t, fsm.store, fsm.replicatedPins.store)
	require.Equal(t, state, fsm.replicatedPins.snapshot())
	require.Equal(t, uint64(12), fsm.backupTimestampFloor.Load())
	require.NoError(t, fsm.replicatedPins.reload(t.Context()))
}

func TestReceivedSnapshotRuntimeWALReceipt(t *testing.T) {
	source := newSnapshotRuntimeTestFSM(t)
	source.hlc.SetPhysicalCeiling(200)
	require.NoError(t, source.RecordAppliedConfiguration(1))
	require.NoError(t, source.store.PutAt(t.Context(), []byte("selected"), []byte("value"), 30, 0))
	image := jointRecoverySnapshot(t, source)
	walFailure := errors.New("injected WAL completion failure")
	for _, tc := range []struct {
		name       string
		receiptErr error
	}{{"failure", walFailure}, {"success", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSnapshotRuntimeTestFSM(t)
			f.hlc.SetPhysicalCeiling(100)
			f.hlc.Observe(5)
			f.shardGroupID = 7
			f.readTracker = NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0))
			require.NoError(t, f.readTracker.ApplyPinWithDeadlineForGroup(BackupPinID{1}, 7, 5, time.Now().Add(time.Hour)))
			require.NoError(t, f.InstallTTLInlineRecoveryProof(t.Context(), true, raftengine.NativeConfiguration{}))
			journal := f.replicatedPins
			var notifications []uint64
			f.readTracker.SetBackupTimestampFloorObserver(func(ts uint64) {
				notifications = append(notifications, ts)
			})
			checkPredecessor := func() {
				t.Helper()
				require.EqualValues(t, 100, f.hlc.PhysicalCeiling())
				require.EqualValues(t, 5, f.hlc.Current())
				require.EqualValues(t, 5, f.readTracker.OldestBackupForGroup(7))
				require.True(t, f.TTLInlineFenceReady())
				require.Zero(t, f.AppliedConfigurationIndex())
				require.Same(t, journal, f.replicatedPins)
				require.Zero(t, f.backupTimestampFloor.Load())
				require.Empty(t, notifications)
			}
			called := false
			err := f.RestoreRaftSnapshotGenerationTail(bytes.NewReader(image), 1, 2, []byte("selected"), func(sm raftengine.StateMachine) error {
				state := replicatedPinStateRecord{Version: replicatedPinStateVersion, AppliedIndex: 2,
					Pins: replicatedBackupPins{Epoch: 4, WriteTimestampFloor: 12}}
				raw, err := json.Marshal(state)
				require.NoError(t, err)
				writeSnapshotRuntimeControl(t, testutil.RequireType[*kvFSM](t, sm), replicatedPinStateKey, raw, 2)
				return nil
			}, func() error {
				called = true
				checkPredecessor()
				return tc.receiptErr
			})
			require.True(t, called)
			if tc.receiptErr != nil {
				require.ErrorIs(t, err, tc.receiptErr)
				checkPredecessor()
				_, err = f.store.GetAt(t.Context(), []byte("selected"), 30)
				require.ErrorContains(t, err, "requires recovery before serving operations")
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 200, f.hlc.PhysicalCeiling())
			require.EqualValues(t, 30, f.hlc.Current())
			require.Zero(t, f.readTracker.OldestBackupForGroup(7))
			require.False(t, f.TTLInlineFenceReady())
			require.EqualValues(t, 1, f.AppliedConfigurationIndex())
			require.EqualValues(t, 12, f.backupTimestampFloor.Load())
			require.Equal(t, []uint64{12}, notifications)
			value, err := f.store.GetAt(t.Context(), []byte("selected"), 30)
			require.NoError(t, err)
			require.Equal(t, []byte("value"), value)
		})
	}
}

func TestReceivedSnapshotRejectsMalformedFinalRuntimeBeforePublication(t *testing.T) {
	image := jointRecoverySnapshot(t, newSnapshotRuntimeTestFSM(t))
	for _, tc := range []struct {
		name string
		key  []byte
		want string
	}{
		{"backup journal", replicatedPinStateKey, "decode replicated backup pins"},
		{"backup floor", backupTimestampFloorKey, "backup timestamp floor has 1 bytes"},
		{"TTL", ttlInlineCapabilityKey, ErrTTLInlineCapabilityMarker.Error()},
		{"migration configuration", migrationConfigurationIndexKey, "restore backup timestamp floor"},
		{"prepare evidence", prepareEvidenceEnabledKey, "invalid prepare evidence marker"},
		{"commit fence", commitTSFenceEnabledKey, "invalid marker value"},
		{"encryption checkpoint", nil, "encryption checkpoint disagrees with the committed candidate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkMalformedSnapshotTailRuntime(t, image, tc.key, tc.want)
		})
	}
}

func checkMalformedSnapshotTailRuntime(t *testing.T, image, key []byte, want string) {
	t.Helper()
	fsm := newSnapshotRuntimeTestFSM(t)
	require.NoError(t, fsm.store.PutAt(t.Context(), []byte("sentinel"), []byte("predecessor"), 1, 0))
	journal := fsm.replicatedPins
	walCompleted := false
	err := fsm.RestoreRaftSnapshotGenerationTail(bytes.NewReader(image), 1, 2, []byte("selected"), func(target raftengine.StateMachine) error {
		injectMalformedSnapshotTailRuntime(t, testutil.RequireType[*kvFSM](t, target), key)
		return nil
	}, func() error {
		walCompleted = true
		return nil
	})
	require.ErrorContains(t, err, "validate received snapshot suffix")
	require.ErrorContains(t, err, want)
	require.False(t, walCompleted)
	require.Same(t, journal, fsm.replicatedPins)
	value, err := fsm.store.GetAt(t.Context(), []byte("sentinel"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("predecessor"), value)
}

func injectMalformedSnapshotTailRuntime(t *testing.T, fsm *kvFSM, key []byte) {
	t.Helper()
	switch {
	case key == nil:
		sink := testutil.RequireType[interface {
			SaveEncryptionSnapshotCheckpoint(encryption.SnapshotCheckpoint) error
		}](t, fsm.store)
		require.NoError(t, sink.SaveEncryptionSnapshotCheckpoint(encryption.SnapshotCheckpoint{Index: 2, State: [32]byte{1}}))
	case store.IsReplicatedControlKey(key):
		writeSnapshotRuntimeControl(t, fsm, key, []byte("{"), 2)
	default:
		require.NoError(t, fsm.store.PutAt(t.Context(), key, []byte("{"), 1, 0))
	}
}

func newSnapshotRuntimeTestFSM(t *testing.T) *kvFSM {
	t.Helper()
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	return newKVFSMWithHLC(st, NewHLC())
}

func writeSnapshotRuntimeControl(t *testing.T, fsm *kvFSM, key, raw []byte, index uint64) {
	t.Helper()
	control := testutil.RequireType[store.ReplicatedControlStore](t, fsm.store)
	applied, err := control.ApplyReplicatedControlState(t.Context(), key, raw, index)
	require.NoError(t, err)
	require.True(t, applied)
}
