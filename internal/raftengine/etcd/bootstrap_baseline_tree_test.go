package etcd

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBaselineTreeDigestPinnedWalk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "source")
	for _, sub := range []string{"a", walDirName} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, sub), 0o700))
	}
	for _, name := range []string{"z", "a/1", "a/2", "wal/ignored"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(name), baselinePrivateFile))
	}

	want := sha256.New()
	for _, name := range []string{"a/1", "a/2", "z"} {
		require.NoError(t, baselineHashFile(want, filepath.Join(dir, name), name))
	}
	got, err := baselineTreeDigest(t.Context(), dir, walDirName)
	require.NoError(t, err)
	require.Equal(t, want.Sum(nil), got[:])

	root, err := openOwnedRaftDirectory(dir)
	require.NoError(t, err)
	defer root.Close()
	require.NoError(t, os.Rename(dir, dir+".moved"))
	require.NoError(t, os.Mkdir(dir, 0o700))
	h := sha256.New()
	require.NoError(t, baselineHashDirectory(t.Context(), h, root, "", walDirName))
	require.Equal(t, want.Sum(nil), h.Sum(nil))

	require.NoError(t, root.Symlink("a", "alias"))
	require.ErrorIs(t, baselineHashDirectory(t.Context(), h, root, "", walDirName), ErrOfflineBaseline)
}

func TestBaselineBackupRejectsSymlinkDestinationEntry(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "source")
	dst := filepath.Join(root, "backup")
	outside := filepath.Join(root, "outside")
	for _, dir := range []string{src, dst, outside} {
		require.NoError(t, os.Mkdir(dir, 0o700))
	}
	const name = "entry"
	require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("source"), baselinePrivateFile))
	target := filepath.Join(outside, name)
	require.NoError(t, os.WriteFile(target, []byte("outside"), baselinePrivateFile))
	require.NoError(t, os.Symlink(target, filepath.Join(dst, name)))

	require.ErrorIs(t, copyBaselineTree(t.Context(), src, dst), ErrOfflineBaseline)
	data, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "outside", string(data))
}
