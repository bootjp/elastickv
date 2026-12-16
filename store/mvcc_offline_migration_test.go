package store

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestOfflineMigrationPublishesRestartableV2Store(t *testing.T) {
	group := t.TempDir()
	cut := writeMigrationFixture(t, group)
	dir := filepath.Join(group, "fsm.db")
	result, err := MigratePebbleStoreOffline(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, dir, result.Path)
	repeated, err := MigratePebbleStoreOffline(t.Context(), dir, cut)
	require.NoError(t, err)
	require.Equal(t, result, repeated)

	opened, err := NewPebbleStore(dir)
	require.NoError(t, err)
	s := testutil.RequireType[*pebbleStore](t, opened)
	require.Equal(t, pebbleMemComparableKeys, s.keys)
	value, err := s.GetAt(t.Context(), []byte("a"), 7)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
	require.NoError(t, s.Close())

	restarted, err := NewPebbleStore(dir)
	require.NoError(t, err)
	require.Equal(t, pebbleMemComparableKeys, testutil.RequireType[*pebbleStore](t, restarted).keys)
	require.NoError(t, restarted.Close())
}

func TestOfflineMigrationRejectsUnappliedWALCut(t *testing.T) {
	group := t.TempDir()
	cut := writeMigrationFixture(t, group)
	cut.AppliedIndex++
	dir := filepath.Join(group, "fsm.db")
	_, err := MigratePebbleStoreOffline(t.Context(), dir, cut)
	require.ErrorContains(t, err, "differs from verified WAL commit")
	format, err := detectPebbleKeyFormat(dir)
	require.NoError(t, err)
	require.Equal(t, pebbleLegacyKeys, format)
}

func TestRequiredMemComparableStoreRejectsLegacyAndMissingFSMWithWAL(t *testing.T) {
	group := t.TempDir()
	writeMigrationFixture(t, group)
	_, err := OpenRequiredMemComparableStore(filepath.Join(group, "fsm.db"))
	require.ErrorContains(t, err, "/elastickv-mvcc-migrate -group-dir")
	require.ErrorContains(t, err, group)

	fresh := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(fresh, "wal"), 0o700))
	_, err = OpenRequiredMemComparableStore(filepath.Join(fresh, "fsm.db"))
	require.ErrorContains(t, err, "missing FSM has existing Raft state")

	empty := t.TempDir()
	opened, err := OpenRequiredMemComparableStore(filepath.Join(empty, "fsm.db"))
	require.NoError(t, err)
	require.Equal(t, pebbleMemComparableKeys, testutil.RequireType[*pebbleStore](t, opened).keys)
	require.NoError(t, opened.Close())
}

func TestRequiredMemComparableStoreOpensFreshEncryptedV2(t *testing.T) {
	fixture := newEncryptedStoreFixture(t, 1)
	dir := filepath.Join(t.TempDir(), "fsm.db")
	opts := WithEncryption(fixture.cipher,
		encryption.NewDeterministicNonceFactory(0xABCD, 2),
		func() (uint32, bool) { return fixture.keyID, true })
	opened, err := OpenRequiredMemComparableStore(dir, opts)
	require.NoError(t, err)
	require.Equal(t, pebbleMemComparableKeys, testutil.RequireType[*pebbleStore](t, opened).keys)
	require.NoError(t, opened.Close())
}

func TestOfflineMigrationRecoversInterruptedExchange(t *testing.T) {
	group := t.TempDir()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestOfflineMigrationExchangeCrashChild$")
	child.Env = append(os.Environ(), "ELASTICKV_TEST_OFFLINE_MVCC_GROUP="+group)
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, status.Signal(), "%s", out)

	cut := MemComparableMigrationCut{AppliedIndex: 20, RaftDigest: strings.Repeat("1", 64)}
	_, err = MigratePebbleStoreOffline(t.Context(), filepath.Join(group, "fsm.db"), cut)
	require.NoError(t, err)
	opened, err := OpenRequiredMemComparableStore(filepath.Join(group, "fsm.db"))
	require.NoError(t, err)
	require.NoError(t, opened.Close())
}

func TestOfflineMigrationExchangeCrashChild(t *testing.T) {
	group := os.Getenv("ELASTICKV_TEST_OFFLINE_MVCC_GROUP")
	if group == "" {
		t.Skip("requires crash subprocess")
	}
	writeMigrationFixture(t, group)
	dir := filepath.Join(group, "fsm.db")
	backup, err := makeSnapshotRestoreBackup(dir, true)
	require.NoError(t, err)
	require.NoError(t, os.Rename(dir, backup))
	require.NoError(t, syncPebbleDirectory(group))
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
}
