package store

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMVCCReclamationClosesRangeUntilNewGenerationIsRechecked(t *testing.T) {
	ctx := t.Context()
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	reclaim, evidence := prepareMVCCReclamation(t, s)
	body := snapshotReclamation(t, s)
	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, target.RestoreRaftSnapshotGeneration(body, 13, []byte("new-raft-generation"), func() error { return nil }))
	_, err := target.GetAt(ctx, []byte("b"), 11)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	_, err = target.ScanAt(ctx, []byte("a"), []byte("d"), 4, 11)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	value, err := target.GetAt(ctx, []byte("z"), 11)
	require.NoError(t, err)
	require.Equal(t, "old", string(value))
	other, err := target.RecheckMVCCHistoryReclamation(ctx, reclaim, 1)
	require.NoError(t, err)
	require.NotEqual(t, evidence.FSMGeneration, other.FSMGeneration)
	_, err = target.GetAt(ctx, []byte("b"), 11)
	require.ErrorIs(t, err, ErrKeyNotFound)
	value, err = target.GetAt(ctx, []byte("b\xff\xff"), 11)
	require.NoError(t, err)
	require.Equal(t, "new", string(value))
	require.ErrorIs(t, target.PutAt(ctx, []byte("b"), []byte("stale replay"), 9, 0), ErrMVCCReclaimedVersion)
	// Reclaiming b must not delete pre-floor history for a distinct key
	// whose legacy physical rows can interleave with versions of b.
	value, err = target.GetAt(ctx, []byte("b\xff\xff"), 10)
	require.NoError(t, err)
	require.Equal(t, "old", string(value))
}

func TestMVCCHistoryReadersFailClosedAfterSnapshotRuntimeInvalidation(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.InvalidateSnapshotRuntime())

	_, _, _, err := s.ReadMVCCHistoryHold(t.Context())
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
	_, err = s.PlanMVCCCleanup(t.Context(), CleanupVersionsOptions{}, MVCCHistoryHold{}, nil)
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
	_, err = s.PlanMVCCPromotion(t.Context(), PromoteVersionsOptions{}, MVCCHistoryHold{})
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
}

func prepareMVCCReclamation(t *testing.T, s *pebbleStore) (MVCCHistoryReclamation, MVCCHistoryReclamationEvidence) {
	t.Helper()
	ctx := t.Context()
	for _, k := range []string{"a", "b", "b\xff\xff", "z"} {
		require.NoError(t, s.PutAt(ctx, []byte(k), []byte("old"), 1, 0))
	}
	require.NoError(t, s.DeleteAt(ctx, []byte("b"), 10))
	require.NoError(t, s.PutAt(ctx, []byte("b\xff\xff"), []byte("new"), 11, 0))
	activate := func(ctx context.Context) error {
		return s.StageMVCCActivation(ctx, MVCCActivation{Group: 2, Index: 8, ConfigurationIndex: 1, Term: 2,
			Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}
	require.NoError(t, s.ApplyRaftEntry(ctx, 8, activate))
	hold := MVCCHistoryHold{Source: MigrationCaptureIdentity{JobID: 4, SourceGroupID: 2, Generation: 1, Index: 8, Lineage: [32]byte{3}},
		ConfigurationIndex: 1, PrepareIndex: 9, Start: []byte("b"), End: []byte("c")}
	_, err := s.ApplyMVCCHistoryHold(ctx, 9, hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	hold.Floor = 10
	_, err = s.ApplyMVCCHistoryHold(ctx, 10, hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	reclaim := MVCCHistoryReclamation{Hold: hold, Key: []byte("b"), DeleteIndex: 12, AnchorTS: 10,
		AnchorDigest: MVCCPromotionDigest(MVCCVersion{Key: []byte("b"), CommitTS: 10, Tombstone: true})}
	require.ErrorIs(t, s.BeginMVCCHistoryReclamation(ctx, reclaim), ErrMVCCHistoryRangeFence)
	require.NoError(t, s.ApplyTargetStagedReadinessAt(ctx, TargetStagedReadinessState{JobID: 4, MigrationJobID: 4,
		Armed: true, SourceReadFence: true, SourceWriteFence: true, MinWriteTSExclusive: 10, RetentionPinTS: 10,
		RouteStart: hold.Start, RouteEnd: hold.End}, 11))
	require.NoError(t, s.BeginMVCCHistoryReclamation(ctx, reclaim))
	_, err = s.GetAt(ctx, []byte("b"), 11)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	evidence, err := s.RecheckMVCCHistoryReclamation(ctx, reclaim, 1)
	require.NoError(t, err)
	require.NoError(t, s.ReleaseMVCCHistoryReclamation(ctx, 13, reclaim))
	return reclaim, evidence
}

func snapshotReclamation(t *testing.T, s *pebbleStore) *bytes.Buffer {
	t.Helper()
	handle, err := s.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = handle.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	return &body
}

func TestMVCCReclamationSurvivesProcessCrashAfterExchange(t *testing.T) {
	dir := t.TempDir()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCReclamationPowerCut$")
	child.Env = append(os.Environ(), "ELASTICKV_TEST_RECLAMATION_MODE=kill", "ELASTICKV_TEST_RECLAMATION_DIR="+dir)
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, status.Signal(), "%s", out)
	verifyReclamationAfterPowerCut(t, dir)
}

func TestMVCCReclamationPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_RECLAMATION_MODE")
	if mode == "" {
		t.Skip("requires a crash subprocess or disposable VM")
	}
	dir := os.Getenv("ELASTICKV_TEST_RECLAMATION_DIR")
	require.NotEmpty(t, dir)
	if mode == "verify" {
		verifyReclamationAfterPowerCut(t, dir)
		return
	}
	require.Contains(t, []string{"cut", "kill"}, mode)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	s, err := newPebbleStoreInFormat(filepath.Join(dir, "fsm.db"), pebbleMemComparableKeys)
	require.NoError(t, err)
	prepareMVCCReclamation(t, s)
	require.NoError(t, s.SetDurableAppliedIndex(14))
	body := snapshotReclamation(t, s)
	require.NoError(t, s.RestoreRaftSnapshotGeneration(body, 14, []byte("new-fsm-generation"), func() error {
		// The canonical FSM has been exchanged and parent-synced. This
		// process has not acknowledged deletion in the new generation.
		if mode == "kill" {
			require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
		} else {
			fmt.Fprintln(os.Stdout, "ELASTICKV_CUT_NOW")
		}
		for {
			time.Sleep(time.Second)
		}
	}))
	t.Fatal("snapshot exchange did not reach the crash point")
}

func verifyReclamationAfterPowerCut(t *testing.T, dir string) {
	t.Helper()
	s, err := newPebbleStoreInFormat(filepath.Join(dir, "fsm.db"), pebbleMemComparableKeys)
	require.NoError(t, err)
	states := s.mvccReclamations
	require.Len(t, states, 1)
	require.Equal(t, uint64(13), states[0].ReleaseIndex)
	_, err = s.GetAt(t.Context(), []byte("b"), 11)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	_, err = s.ScanAt(t.Context(), []byte("a"), []byte("d"), 4, 11)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	_, err = s.RecheckMVCCHistoryReclamation(t.Context(), states[0].MVCCHistoryReclamation, 1)
	require.NoError(t, err)
	require.NoError(t, s.Close())

	s, err = newPebbleStoreInFormat(filepath.Join(dir, "fsm.db"), pebbleMemComparableKeys)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	_, err = s.GetAt(t.Context(), []byte("b"), 11)
	require.ErrorIs(t, err, ErrKeyNotFound)
	got, err := s.GetAt(t.Context(), []byte("b\xff\xff"), 11)
	require.NoError(t, err)
	require.Equal(t, "new", string(got))
}
