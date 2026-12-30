package noderuntime

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
)

const fencedRaftEngineMarker = "etcd+m1b\n"

func TestReadRaftEngineMarkerFence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		content string
		want    RaftEngineMarker
		bad     bool
	}{
		{name: "legacy", content: "etcd\n", want: RaftEngineMarker{Engine: RaftEngineEtcd}},
		{name: "legacy whitespace", content: " ETCD \n", want: RaftEngineMarker{Engine: RaftEngineEtcd}},
		{name: "fenced", content: fencedRaftEngineMarker, want: RaftEngineMarker{Engine: RaftEngineEtcd, Fenced: true}},
		{name: "malformed fence", content: "etcd+m1b+unknown\n", bad: true},
		{name: "partial fence", content: "etcd+m1b", bad: true},
		{name: "other engine", content: "hashicorp\n", bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), RaftEngineMarkerFile)
			require.NoError(t, os.WriteFile(path, []byte(tc.content), RaftEngineMarkerPerm))
			marker, ok, err := ReadRaftEngineMarkerFence(path)
			if tc.bad {
				require.ErrorIs(t, err, ErrUnsupportedRaftEngine)
				require.False(t, ok)
				return
			}
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, tc.want, marker)
		})
	}

	marker, ok, err := ReadRaftEngineMarkerFence(filepath.Join(t.TempDir(), RaftEngineMarkerFile))
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, RaftEngineMarker{}, marker)
	_, err = ParseRaftEngineType(raftbootstrap.MarkerLegacyFenced)
	require.ErrorIs(t, err, ErrUnsupportedRaftEngine)
}

func TestPrepareFreshRaftEngineMarkerFence(t *testing.T) {
	t.Parallel()
	t.Run("fresh directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "group-1")
		path := filepath.Join(dir, raftbootstrap.MarkerFile)
		require.NoError(t, PrepareFreshRaftEngineMarkerFence(dir))
		// Backdate the marker so even coarse timestamps expose a same-inode rewrite.
		past := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, os.Chtimes(path, past, past))
		before, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(RaftEngineMarkerPerm), before.Mode().Perm())
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, raftbootstrap.MarkerLegacyFenced, string(data))

		// Reopening the data group must preserve the same fenced file.
		require.NoError(t, ensureRaftEngineDataDir(dir, RaftEngineEtcd))
		require.NoError(t, PrepareFreshRaftEngineMarkerFence(dir))
		require.NoError(t, ensureRaftEngineDataDir(dir, RaftEngineEtcd))
		after, err := os.Stat(path)
		require.NoError(t, err)
		require.True(t, os.SameFile(before, after))
		require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
		require.Equal(t, before.ModTime(), after.ModTime(), "startup must preserve the marker's modification time")
		marker, ok, err := ReadRaftEngineMarkerFence(path)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, RaftEngineMarker{Engine: RaftEngineEtcd, Fenced: true}, marker)
	})
	for _, tc := range []struct {
		name    string
		content string
		wantErr error
	}{
		{name: "legacy marker", content: "etcd\n"},
		{name: "legacy whitespace", content: " ETCD \n"},
		{name: "malformed marker", content: "etcd+m1b+unknown\n", wantErr: ErrUnsupportedRaftEngine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, RaftEngineMarkerFile)
			require.NoError(t, os.WriteFile(path, []byte(tc.content), RaftEngineMarkerPerm))
			require.NoError(t, PrepareFreshRaftEngineMarkerFence(dir))
			require.ErrorIs(t, ensureRaftEngineDataDir(dir, RaftEngineEtcd), tc.wantErr)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, tc.content, string(data))
		})
	}
	t.Run("protected marker remains owned by protected startup", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, RaftEngineMarkerFile)
		require.NoError(t, os.WriteFile(path, []byte(raftbootstrap.MarkerV1), RaftEngineMarkerPerm))
		require.NoError(t, PrepareFreshRaftEngineMarkerFence(dir))
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, raftbootstrap.MarkerV1, string(data))
	})
	for _, artifact := range []string{"fsm.db", "etcd-raft-peers.bin"} {
		t.Run(artifact, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, artifact)
			require.NoError(t, os.WriteFile(path, []byte("old"), RaftEngineMarkerPerm))
			require.NoError(t, PrepareFreshRaftEngineMarkerFence(dir))
			require.NoFileExists(t, filepath.Join(dir, RaftEngineMarkerFile))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "old", string(data))
		})
	}
	t.Run("legacy engine", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "raft.db"), []byte("old"), RaftEngineMarkerPerm))
		require.ErrorIs(t, PrepareFreshRaftEngineMarkerFence(dir), ErrLegacyHashicorpDataDir)
		require.NoFileExists(t, filepath.Join(dir, RaftEngineMarkerFile))
	})
}
