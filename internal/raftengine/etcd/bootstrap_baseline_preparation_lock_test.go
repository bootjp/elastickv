package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBaselinePreparationTSOLockShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, path, kind string
	}{
		{"foreign lock", ".elastickv-store-locks/another.db", "empty file"},
		{"foreign directory", ".elastickv-store-locks/another.db", "directory"},
		{"nonempty anchor", ".elastickv-store-locks/tso-control.db", "bytes"},
		{"directory anchor", ".elastickv-store-locks/tso-control.db", "directory"},
		{"symlink anchor", ".elastickv-store-locks/tso-control.db", "file symlink"},
		{"file container", ".elastickv-store-locks", "empty file"},
		{"symlink container", ".elastickv-store-locks", "directory symlink"},
		{"sibling file", ".elastickv-store-locks.extra", "empty file"},
		{"sibling directory", ".elastickv-store-locks.extra", "directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := OfflineBaselineOptions{DataDir: t.TempDir(), Preparation: &BaselinePreparationCallbacks{MutablePaths: []string{DedicatedTSOControlStoreName}}}
			paths := OfflineBaselineMigration{BackupDir: t.TempDir()}
			path := filepath.Join(o.DataDir, tc.path)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
			switch tc.kind {
			case "directory":
				require.NoError(t, os.Mkdir(path, 0o700))
			case "directory symlink":
				require.NoError(t, os.Symlink(paths.BackupDir, path))
			case "file symlink":
				empty := filepath.Join(t.TempDir(), "empty")
				require.NoError(t, os.WriteFile(empty, nil, 0o600))
				require.NoError(t, os.Symlink(empty, path))
			case "empty file":
				require.NoError(t, os.WriteFile(path, nil, 0o600))
			case "bytes":
				require.NoError(t, os.WriteFile(path, []byte{1}, 0o600))
			}
			require.ErrorIs(t, verifyBaselineImmutablePreparation(t.Context(), o, paths), ErrOfflineBaseline)
		})
	}
}

func TestBaselinePreparationTSOLockPrefixes(t *testing.T) {
	t.Parallel()
	o := OfflineBaselineOptions{DataDir: t.TempDir(), Preparation: &BaselinePreparationCallbacks{MutablePaths: []string{DedicatedTSOControlStoreName}}}
	paths := OfflineBaselineMigration{BackupDir: t.TempDir()}
	target := filepath.Join(o.DataDir, baselineStoreLockDir)
	check := func() error { return verifyBaselineImmutablePreparation(t.Context(), o, paths) }
	require.NoError(t, check())
	require.NoError(t, os.Mkdir(target, 0o700))
	require.NoError(t, check())
	anchor := filepath.Join(target, DedicatedTSOControlStoreName)
	require.NoError(t, os.WriteFile(anchor, nil, 0o600))
	require.NoError(t, check())
	o.Preparation.MutablePaths = []string{"fsm.db"}
	require.ErrorIs(t, check(), ErrOfflineBaseline)

	o.Preparation.MutablePaths = []string{DedicatedTSOControlStoreName}
	require.NoError(t, copyBaselineTree(t.Context(), o.DataDir, paths.BackupDir))
	require.NoError(t, check())
	require.NoError(t, os.Remove(anchor))
	require.ErrorIs(t, check(), ErrOfflineBaseline, "an existing source anchor cannot disappear")
}
