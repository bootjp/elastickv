package store

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestMemComparableMigrationRecoversAfterProcessCrash(t *testing.T) {
	for _, phase := range []string{"copy", "verified", "renamed"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMemComparableMigrationPowerCut$")
			child.Env = append(os.Environ(), "ELASTICKV_TEST_MVCC_MIGRATION_MODE=kill", "ELASTICKV_TEST_MVCC_MIGRATION_DIR="+dir,
				"ELASTICKV_TEST_MVCC_MIGRATION_PHASE="+phase)
			out, err := child.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			status, ok := exit.Sys().(syscall.WaitStatus)
			require.True(t, ok)
			require.Equal(t, syscall.SIGKILL, status.Signal(), "%s", out)
			verifyMigrationAfterInterruption(t, dir)
		})
	}
}

// The external controller must cut the disposable machine when it observes
// ELASTICKV_CUT_NOW, then rerun this test in verify mode on the same disk.
func TestMemComparableMigrationPowerCut(t *testing.T) {
	mode := os.Getenv("ELASTICKV_TEST_MVCC_MIGRATION_MODE")
	if mode == "" {
		t.Skip("requires a crash test subprocess or disposable VM")
	}
	dir := os.Getenv("ELASTICKV_TEST_MVCC_MIGRATION_DIR")
	require.NotEmpty(t, dir)
	if mode == "verify" {
		verifyMigrationAfterInterruption(t, dir)
		return
	}
	require.Contains(t, []string{"cut", "kill"}, mode)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	cut := writeMigrationFixture(t, dir)
	require.NoError(t, syncPebbleDirectory(filepath.Join(dir, "fsm.db")))
	require.NoError(t, syncPebbleDirectory(dir))
	stageMigrationPowerCut(t, dir, cut, os.Getenv("ELASTICKV_TEST_MVCC_MIGRATION_PHASE"))
	if mode == "kill" {
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
	} else {
		fmt.Fprintln(os.Stdout, "ELASTICKV_CUT_NOW")
	}
	for {
		time.Sleep(time.Second)
	}
}

func stageMigrationPowerCut(t *testing.T, dir string, cut MemComparableMigrationCut, phase string) {
	t.Helper()
	final := filepath.Join(dir, mvccV2CandidateDir)
	stage := final + ".building"
	require.NoError(t, startMigrationCandidate(stage))
	require.NoError(t, syncPebbleDirectory(dir))
	if phase == "copy" {
		partial, err := openMigrationDB(stage, mvccV2Comparer, false)
		require.NoError(t, err)
		require.NoError(t, partial.Set(encodeMVCCV2Key(nil, []byte("a"), 1), []byte("incomplete"), pebble.Sync))
		return
	}
	require.Contains(t, []string{"verified", "renamed"}, phase)
	source, err := openMigrationDB(filepath.Join(dir, "fsm.db"), nil, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	result, err := copyMigrationRows(t.Context(), source, stage, cut, nil)
	require.NoError(t, err)
	require.NoError(t, verifyMigrationCandidate(t.Context(), source, stage, &result, nil))
	require.NoError(t, writeMigrationFormat(stage, result))
	if phase == "renamed" {
		require.NoError(t, os.Rename(stage, final))
	}
}

func verifyMigrationAfterInterruption(t *testing.T, dir string) {
	t.Helper()
	cut := MemComparableMigrationCut{AppliedIndex: 20, RaftDigest: strings.Repeat("1", 64)}
	prepare := func() MemComparableMigrationResult {
		t.Helper()
		result, err := PrepareMemComparableMigration(t.Context(), dir, cut)
		require.NoError(t, err)
		require.Equal(t, uint64(7), result.Rows)
		require.NoDirExists(t, result.Path+".building")
		return result
	}
	first := prepare()
	require.Equal(t, first, prepare())
	reopened, err := newPebbleStoreInFormat(first.Path, pebbleMemComparableKeys)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	index, present, err := reopened.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, cut.AppliedIndex, index)
	value, err := reopened.GetAt(t.Context(), []byte("a\x00"), 999)
	require.NoError(t, err)
	require.Equal(t, []byte("TTL"), value)
}
