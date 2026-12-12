//go:build darwin || linux

package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStartupReplaySyncUsesPinnedParent(t *testing.T) {
	root := t.TempDir()
	group := filepath.Join(root, "group")
	require.NoError(t, os.Mkdir(group, 0o700))
	s, err := newPebbleStoreInFormat(filepath.Join(group, "fsm.db"), pebbleLegacyKeys)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	moved := filepath.Join(root, "moved")
	require.NoError(t, os.Rename(group, moved))
	require.NoError(t, os.Mkdir(group, 0o700))
	t.Run("WAL", func(t *testing.T) {
		require.NoError(t, s.SyncRaftStartup())
	})
	t.Run("record", func(t *testing.T) {
		require.NoError(t, s.writeStartupReplayRecord(mvccStartupReplayRecord{Version: 1}))
		require.FileExists(t, filepath.Join(moved, startupReplayRecordName(s.dir)))
	})
	entries, err := os.ReadDir(group)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestMigrationDirectorySyncRejectsEscapingSymlink(t *testing.T) {
	link := filepath.Join(t.TempDir(), "candidate")
	require.NoError(t, os.Symlink(t.TempDir(), link))
	require.Error(t, syncPebbleDirectory(link))
}

func TestWaitingMigrationSyncUsesPinnedParent(t *testing.T) {
	root := t.TempDir()
	group := filepath.Join(root, "group")
	require.NoError(t, os.Mkdir(group, 0o700))
	owner, err := AcquirePebbleLifecycle(filepath.Join(group, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	moved := filepath.Join(root, "moved")
	require.NoError(t, os.Rename(group, moved))
	require.NoError(t, os.Mkdir(group, 0o700))
	binding := [32]byte{1}
	st, err := owner.OpenWaitingRaftPebbleStore(binding)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	opened, ok := st.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, opened.VerifyMVCCWaitingFSM(binding))
	require.DirExists(t, filepath.Join(moved, "fsm.db"))
	entries, err := os.ReadDir(group)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestPinnedStartupReplayPublication(t *testing.T) {
	live, err := newPebbleStoreInFormat(filepath.Join(t.TempDir(), "fsm.db"), pebbleLegacyKeys)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, live.Close()) })

	replay, err := live.BeginMVCCStartupReplay()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replay.Close()) })
	cut := startupMigrationCutFixture()
	require.NoError(t, replay.legacy.ApplyRaftEntry(t.Context(), cut.Activation.Index, func(ctx context.Context) error {
		return replay.legacy.StageMVCCActivation(ctx, cut.Activation)
	}))
	_, err = replay.Convert(t.Context(), cut.Activation)
	require.NoError(t, err)
	require.NoError(t, replay.candidate.SetDurableAppliedIndex(cut.Commit))
	require.NoError(t, replay.Publish(t.Context(), cut))
	require.NoError(t, live.CommitMVCCStartupReplay())
	_, err = os.Stat(replay.root)
	require.ErrorIs(t, err, os.ErrNotExist)
}
