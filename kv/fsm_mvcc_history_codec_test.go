package kv

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCHistoryCommandCanonicalCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var command mvccHistoryCommand
		switch rapid.IntRange(0, 2).Draw(t, "operation") {
		case 0:
			command.Hold = &MVCCHistoryHoldCommand{OldestRequiredTS: rapid.Uint64().Draw(t, "oldest"),
				Hold: store.MVCCHistoryHold{Start: rapid.SliceOfN(rapid.Byte(), 0, 32).Draw(t, "start")}}
		case 1:
			command.Cleanup = &store.MVCCCleanupPlan{Done: rapid.Bool().Draw(t, "done")}
			command.CleanupRequest = rapid.SliceOfN(rapid.Byte(), 1, 32).Draw(t, "request")
		case 2:
			command.Reclaim = &MVCCHistoryReclamationCommand{}
		}
		checkMVCCCanonicalHistoryCommand(t, command)
	})
}

func checkMVCCCanonicalHistoryCommand(t *rapid.T, command mvccHistoryCommand) {
	t.Helper()
	raw, err := marshalMVCCHistory(command)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeMVCCHistoryCommand(raw[1:])
	if err != nil {
		t.Fatalf("could not decode canonical history command: %v", err)
	}
	again, err := marshalMVCCHistory(decoded)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatalf("history command did not preserve its canonical encoding: %v", err)
	}
	noncanonical := append(bytes.Clone(raw[1:]), ' ')
	if _, err := decodeMVCCHistoryCommand(noncanonical); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected rejection of noncanonical command, got %v", err)
	}
	forged := command
	forged.Hold, forged.Cleanup = &MVCCHistoryHoldCommand{}, &store.MVCCCleanupPlan{}
	withTwo, err := marshalMVCCHistory(forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeMVCCHistoryCommand(withTwo[1:]); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected rejection of composite command, got %v", err)
	}
}

type failingHistoryRetainer struct {
	store.MVCCStore
	store.MVCCHistoryRetainer
	err error
}

func (st failingHistoryRetainer) ApplyMVCCHistoryHold(context.Context, uint64, store.MVCCHistoryHold, store.MVCCHistoryHoldPhase) (store.MVCCHistoryWatermarks, error) {
	return store.MVCCHistoryWatermarks{}, st.err
}

func TestMVCCHistoryReleasePinnedReceipt(t *testing.T) {
	f := &kvFSM{shardGroupID: 1, pendingApplyIdx: 10,
		pendingNativeConfiguration: &raftengine.NativeConfiguration{Index: 2, Voters: []uint64{1}}}
	command := MVCCHistoryHoldCommand{Phase: store.MVCCHistoryRelease, Hold: store.MVCCHistoryHold{
		Source: store.MigrationCaptureIdentity{SourceGroupID: 1}, ConfigurationIndex: 2, PrepareIndex: 6, Floor: 5,
	}}
	f.store = failingHistoryRetainer{err: store.ErrMVCCHistoryHeld}
	response := f.applyMVCCHistoryHold(t.Context(), command)
	require.NoError(t, haltApplyOf(response))
	err, ok := response.(error)
	require.True(t, ok)
	require.ErrorIs(t, err, store.ErrMVCCHistoryHeld)
	require.NotErrorIs(t, err, store.ErrStaleMVCCHistoryHold)

	fault := errors.New("participant receipt read failed")
	f.store = failingHistoryRetainer{err: fault}
	require.ErrorIs(t, haltApplyOf(f.applyMVCCHistoryHold(t.Context(), command)), fault)
}

type failingHistoryReclaimer struct {
	store.MVCCStore
	store.MVCCHistoryReclaimer
	err error
}

func (st failingHistoryReclaimer) BeginMVCCHistoryReclamation(context.Context, store.MVCCHistoryReclamation) error {
	return st.err
}

func TestMVCCHistoryReclamationPinnedReceipt(t *testing.T) {
	f := &kvFSM{shardGroupID: 1, pendingApplyIdx: 10,
		pendingNativeConfiguration: &raftengine.NativeConfiguration{Index: 2, Voters: []uint64{1}}}
	cmd := MVCCHistoryReclamationCommand{Configuration: 2, DrainedReplicas: []uint64{1},
		Reclamation: store.MVCCHistoryReclamation{Key: []byte("n"), Hold: store.MVCCHistoryHold{
			Start: []byte("m"), End: []byte("z"), Source: store.MigrationCaptureIdentity{SourceGroupID: 1}, ConfigurationIndex: 2,
		}}}
	f.store = failingHistoryReclaimer{err: store.ErrMVCCHistoryHeld}
	response := f.applyMVCCHistoryReclamation(t.Context(), cmd)
	require.NoError(t, haltApplyOf(response))
	err, ok := response.(error)
	require.True(t, ok)
	require.ErrorIs(t, err, store.ErrMVCCHistoryHeld)

	fault := errors.New("participant receipt read failed")
	f.store = failingHistoryReclaimer{err: fault}
	require.ErrorIs(t, haltApplyOf(f.applyMVCCHistoryReclamation(t.Context(), cmd)), fault)
}
