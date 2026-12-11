package kv

import (
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// Frozen output of TSOStateMachine.Snapshot on 2db2188c0cfc, using a
// streaming Pebble backing after ApplyWithControl(8, floor 80, P/test=source).
// That producer could attach its image to a later no-op cut without updating
// the body marker. Keep the bytes independent of today's producer and codecs.
const tsoLegacyControlImage = "454b5654534f3036454b565042424c3100000000000000001d000000000000002174786e" +
	"7c6d6574617c726166742d636f6e74726f6c7c502f746573740f00000000000000000000" +
	"000000000000736f7572636525000000000000002174786e7c6d6574617c726166742d63" +
	"6f6e74726f6c7c54534f2f7363616c6172732f76313b0000000000000000000000000000" +
	"000000000000000000000000000000000050000000000000000000000000000000000000" +
	"0000000000000008000000000000000013000000000000005f6d6574615f6170706c6965" +
	"645f696e64657808000000000000000800000000000000"

type tsoLegacyControlCase struct {
	name                           string
	liveIndex, liveFloor, selected uint64
	rejection                      string
}

func TestTSOReceivedLegacyControlImage(t *testing.T) {
	image, err := hex.DecodeString(tsoLegacyControlImage)
	require.NoError(t, err)
	for _, tc := range []tsoLegacyControlCase{
		{"exact", 7, 80, 8, ""},
		{"regresses-floor", 7, 90, 8, "allocation floor"},
		{"old-no-op-cut", 7, 70, 10, "recapture"},
		{"marker-lag-after-allocation", 9, 90, 10, "applied index"},
	} {
		for _, mode := range []string{"live", "cold"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				runTSOReceivedLegacyControlCase(t, tc, mode, image)
			})
		}
	}
}

func runTSOReceivedLegacyControlCase(t *testing.T, tc tsoLegacyControlCase, mode string, image []byte) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	backing := tsoTestBacking(t, st)
	state, err := NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	require.NoError(t, state.ApplyConfigurationWithControl(t.Context(), tc.liveIndex-1, func(ctx context.Context, meta store.RaftControlMetadataStore) error {
		return meta.StageRaftControlMetadata(ctx, []byte("P/test"), []byte("receiver"))
	}))
	require.Nil(t, state.ApplyWithControl(t.Context(), tc.liveIndex, marshalTSOAllocationFloor(tc.liveFloor), nil))
	require.NoError(t, st.PutAt(t.Context(), []byte("local"), []byte("row"), 42, 0))
	scalars, err := backing.ReadRaftControlMetadata(t.Context(), []byte(tsoControlStateKey))
	require.NoError(t, err)

	guard := &GuardedTSOStateMachine{TSOStateMachine: state}
	if mode == "cold" {
		require.NoError(t, st.Close())
		st, err = store.NewPebbleStore(dir)
		require.NoError(t, err)
		backing = tsoTestBacking(t, st)
		err = RestoreTSOControlBacking(backing, tc.selected, bytes.NewReader(image))
	} else {
		err = guard.RestoreAt(tc.selected, bytes.NewReader(image))
	}
	wantIndex, wantFloor, wantPolicy := tc.liveIndex, tc.liveFloor, "receiver"
	if tc.rejection == "" {
		require.NoError(t, err)
		wantIndex, wantFloor, wantPolicy = 8, 80, "source"
	} else {
		require.ErrorIs(t, err, ErrTSODurableBacking)
		require.ErrorContains(t, err, tc.rejection)
		if mode == "live" {
			require.Equal(t, tc.liveIndex-1, guard.AppliedConfigurationIndex())
		}
	}
	if mode == "live" {
		require.Equal(t, wantFloor, guard.AllocationFloor())
	}
	st = verifyTSOLegacyControlReopens(t, dir, st, tc, scalars, wantIndex, wantFloor, wantPolicy)
}

func verifyTSOLegacyControlReopens(t *testing.T, dir string, st store.MVCCStore, tc tsoLegacyControlCase, scalars []byte, wantIndex, wantFloor uint64, wantPolicy string) store.MVCCStore {
	t.Helper()
	for range 2 {
		require.NoError(t, st.Close())
		var err error
		st, err = store.NewPebbleStore(dir)
		require.NoError(t, err)
		backing := tsoTestBacking(t, st)
		raw, err := backing.ReadRaftControlMetadata(t.Context(), []byte(tsoControlStateKey))
		require.NoError(t, err)
		if tc.rejection != "" {
			require.Equal(t, scalars, raw)
		}
		reopened, err := NewDurableTSOStateMachine(nil, backing)
		require.NoError(t, err)
		require.Equal(t, wantFloor, reopened.AllocationFloor())
		policy, err := backing.ReadRaftControlMetadata(t.Context(), []byte("P/test"))
		require.NoError(t, err)
		require.Equal(t, wantPolicy, string(policy))
		value, err := st.GetAt(t.Context(), []byte("local"), 42)
		if tc.rejection == "" {
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		} else {
			require.NoError(t, err)
			require.Equal(t, "row", string(value))
		}
		reader, ok := backing.(raftengine.AppliedIndexReader)
		require.True(t, ok)
		index, present, err := reader.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, wantIndex, index)
	}
	return st
}

func TestTSOReceivedLegacyNoOpRecapture(t *testing.T) {
	image, err := hex.DecodeString(tsoLegacyControlImage)
	require.NoError(t, err)
	open := func() *GuardedTSOStateMachine {
		st, err := store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f, err := NewDurableTSOStateMachine(nil, tsoTestBacking(t, st))
		require.NoError(t, err)
		return &GuardedTSOStateMachine{TSOStateMachine: f}
	}
	receiver := open()
	require.ErrorContains(t, receiver.RestoreAt(10, bytes.NewReader(image)), "recapture")

	sender := open()
	require.NoError(t, sender.RestoreAt(8, bytes.NewReader(image)))
	// The sender's applied cursor has consumed no-ops 9 and 10.
	snap, err := sender.CaptureOwnerSnapshotAt(10)
	require.NoError(t, err)
	var fresh bytes.Buffer
	_, err = snap.WriteTo(&fresh)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, receiver.RestoreAt(10, &fresh))
	require.EqualValues(t, 80, receiver.AllocationFloor())
	raw, err := receiver.backing.ReadRaftControlMetadata(t.Context(), []byte("P/test"))
	require.NoError(t, err)
	require.Equal(t, "source", string(raw))
}

func TestTSOReceivedPhaseDBarriers(t *testing.T) {
	open := func(t *testing.T, dir string) (*GuardedTSOStateMachine, store.MVCCStore) {
		t.Helper()
		st, err := store.NewPebbleStore(dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f, err := NewDurableTSOStateMachine(nil, tsoTestBacking(t, st))
		require.NoError(t, err)
		return &GuardedTSOStateMachine{TSOStateMachine: f}, st
	}
	for _, tc := range []struct {
		name                                         string
		srcCutover                                   bool
		dstPending, srcPending, dstActive, srcActive uint64
	}{
		{"lower", true, 0, 0, 90, 80},
		{"higher", true, 0, 0, 90, 95},
		{"inactive", true, 0, 0, 90, 0},
		{"cutover-cleared", false, 0, 0, 0, 0},
		{"pending-cleared", true, 100, 0, 0, 0},
		{"pending-changed", true, 100, 110, 0, 0},
	} {
		src, _ := open(t, t.TempDir())
		initializeTSOPhaseDBarrier(t, src, tc.srcCutover, tc.srcPending, tc.srcActive)
		snap, err := src.CaptureOwnerSnapshotAt(10)
		require.NoError(t, err)
		var image bytes.Buffer
		_, err = snap.WriteTo(&image)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		for _, mode := range []string{"live", "unindexed", "cold"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				dst, st := open(t, dir)
				initializeTSOPhaseDBarrier(t, dst, true, tc.dstPending, tc.dstActive)
				var err error
				switch mode {
				case "cold":
					require.NoError(t, st.Close())
					dst, st = open(t, dir)
					err = RestoreTSOControlBacking(dst.backing, 10, bytes.NewReader(image.Bytes()))
				case "unindexed":
					err = dst.Restore(bytes.NewReader(image.Bytes()))
				default:
					err = dst.RestoreAt(10, bytes.NewReader(image.Bytes()))
				}
				require.ErrorIs(t, err, ErrTSODurableBacking)
				for pass := 0; pass < 3; pass++ {
					if pass > 0 {
						require.NoError(t, st.Close())
						dst, st = open(t, dir)
					}
					require.True(t, dst.CutoverActive())
					require.Equal(t, tc.dstPending, dst.PendingPhaseDFloor())
					require.Equal(t, tc.dstActive != 0, dst.PhaseDActive())
					require.Equal(t, tc.dstActive, dst.PhaseDFloor())
					require.EqualValues(t, 100, dst.AllocationFloor())
					group := &ShardGroup{
						Engine:   &recordingTSOEngine{state: raftengine.StateLeader, term: 1},
						TSOState: dst.TSOStateMachine,
					}
					allocator, err := newTestRaftTSOAllocator(group, NewHLC())
					require.NoError(t, err)
					if tc.dstActive != 0 {
						require.ErrorIs(t, allocator.ValidateDurableTimestamp(t.Context(), 85), ErrTSOTimestampPrePhaseD)
						require.NoError(t, allocator.ValidateDurableTimestamp(t.Context(), 93))
					} else if tc.dstPending != 0 {
						require.ErrorIs(t, allocator.ValidateLegacyResolutionTimestamps(t.Context(), 90, 101), ErrTSOTimestampInvalid)
					}
					reader, ok := st.(raftengine.AppliedIndexReader)
					require.True(t, ok)
					index, present, err := reader.LastAppliedIndex()
					require.NoError(t, err)
					require.True(t, present)
					require.EqualValues(t, 4, index)
				}
			})
		}
	}
}

func initializeTSOPhaseDBarrier(t *testing.T, f *GuardedTSOStateMachine, cutover bool, pending, active uint64) {
	t.Helper()
	if cutover {
		require.Nil(t, f.ApplyWithControl(t.Context(), 1, marshalTSOCutover(), nil))
	}
	if pending != 0 {
		require.Nil(t, f.ApplyWithControl(t.Context(), 2, marshalTSOPendingPhaseD(pending), nil))
	}
	if active != 0 {
		require.Nil(t, f.ApplyWithControl(t.Context(), 3, marshalTSOPhaseD(active), nil))
	}
	require.Nil(t, f.ApplyWithControl(t.Context(), 4, marshalTSOAllocationFloor(100), nil))
}

type receivedTSOFloors struct {
	protocol, active, allocation uint64
}

func (floors receivedTSOFloors) apply(t *testing.T, f *GuardedTSOStateMachine) {
	t.Helper()
	initializeTSOPhaseDBarrier(t, f, true, floors.protocol, floors.active)
	require.Nil(t, f.ApplyWithControl(t.Context(), 5, marshalTSOAllocationFloor(floors.allocation), nil))
}

func openReceivedTSO(t *testing.T, dir string) (*GuardedTSOStateMachine, store.MVCCStore) {
	t.Helper()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, err := NewDurableTSOStateMachine(nil, tsoTestBacking(t, st))
	require.NoError(t, err)
	return &GuardedTSOStateMachine{TSOStateMachine: f}, st
}

func TestTSOReceivedActivation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, image receivedTSOFloors
		accept        bool
	}{
		{"pending-to-active", receivedTSOFloors{100, 0, 100}, receivedTSOFloors{100, 100, 120}, true},
		{"lost-protocol", receivedTSOFloors{100, 100, 120}, receivedTSOFloors{0, 100, 120}, false},
		{"first-activation-below-allocation", receivedTSOFloors{0, 0, 100}, receivedTSOFloors{0, 90, 110}, false},
	} {
		src, _ := openReceivedTSO(t, t.TempDir())
		tc.image.apply(t, src)
		snapshot, err := src.CaptureOwnerSnapshotAt(10)
		require.NoError(t, err)
		var image bytes.Buffer
		_, err = snapshot.WriteTo(&image)
		require.NoError(t, err)
		require.NoError(t, snapshot.Close())
		for _, mode := range []string{"live", "cold"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				dst, st := openReceivedTSO(t, dir)
				tc.before.apply(t, dst)
				var err error
				if mode == "cold" {
					require.NoError(t, st.Close())
					dst, st = openReceivedTSO(t, dir)
					err = RestoreTSOControlBacking(dst.backing, 10, bytes.NewReader(image.Bytes()))
				} else {
					err = dst.RestoreAt(10, bytes.NewReader(image.Bytes()))
				}
				want, index := tc.before, uint64(5)
				if tc.accept {
					require.NoError(t, err)
					want, index = tc.image, 10
				} else {
					require.ErrorIs(t, err, ErrTSODurableBacking)
				}
				if mode == "live" {
					want.check(t, dst)
				}
				for range 2 {
					require.NoError(t, st.Close())
					dst, st = openReceivedTSO(t, dir)
					want.check(t, dst)
					reader, ok := st.(raftengine.AppliedIndexReader)
					require.True(t, ok)
					got, present, err := reader.LastAppliedIndex()
					require.NoError(t, err)
					require.True(t, present)
					require.Equal(t, index, got)
				}
			})
		}
	}
}

func (floors receivedTSOFloors) check(t *testing.T, f *GuardedTSOStateMachine) {
	t.Helper()
	require.Equal(t, floors.protocol, f.PrepareEvidenceProtocolFloor())
	require.Equal(t, floors.allocation, f.AllocationFloor())
	require.Equal(t, floors.active, f.PhaseDFloor())
	require.Equal(t, floors.active != 0, f.PhaseDActive())
	group := &ShardGroup{Engine: &recordingTSOEngine{state: raftengine.StateLeader, term: 2}, TSOState: f.TSOStateMachine}
	a, err := newTestRaftTSOAllocator(group, NewHLC())
	require.NoError(t, err)
	if floors.active == 0 {
		require.ErrorIs(t, a.ValidateDurableTimestamp(t.Context(), 95), ErrTSOPhaseDInactive)
	} else {
		a.phaseDGate = &testPhaseDGate{checkErr: ErrTSOProtocolUnsupported}
		_, err = a.Next(t.Context())
		require.ErrorIs(t, err, ErrTSOProtocolUnsupported)
	}
}

func TestTSOScalarSnapshotFirstActivationBelowAllocation(t *testing.T) {
	f := NewTSOStateMachine(nil)
	require.Nil(t, f.Apply(marshalTSOCutover()))
	require.Nil(t, f.Apply(marshalTSOAllocationFloor(100)))
	image := snapshotBytesFor(t, &tsoFSMSnapshot{
		allocationFloor: 110, cutoverActive: true, phaseDActive: true, phaseDFloor: 90,
	})
	require.ErrorIs(t, f.Restore(bytes.NewReader(image)), ErrTSOStateMachineInvalidEntry)
	require.False(t, f.PhaseDActive())
	require.EqualValues(t, 100, f.AllocationFloor())
}

func TestTSOReceivedPhysicalCeiling(t *testing.T) {
	src, _ := openReceivedTSO(t, t.TempDir())
	require.Nil(t, src.ApplyWithControl(t.Context(), 4, marshalTSOAllocationFloor(100), nil))
	snap, err := src.CaptureOwnerSnapshotAt(10)
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	dir := t.TempDir()
	dst, st := openReceivedTSO(t, dir)
	require.Nil(t, dst.ApplyWithControl(t.Context(), 4, marshalTSOAllocationFloor(100), nil))
	require.Nil(t, dst.ApplyWithControl(t.Context(), 5, marshalHLCLeaseRenew(123), nil))
	require.ErrorIs(t, dst.RestoreAt(10, &image), ErrTSODurableBacking)
	for range 2 {
		require.NoError(t, st.Close())
		dst, st = openReceivedTSO(t, dir)
		clock := NewHLC()
		_, err := NewDurableTSOStateMachine(clock, dst.backing)
		require.NoError(t, err)
		require.EqualValues(t, 123, clock.PhysicalCeiling())
	}
}
