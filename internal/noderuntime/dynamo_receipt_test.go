package noderuntime

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoReceiptMarkerRejectsLegacyParser(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"etcd+ddi1\n", "etcd+m1b+ddi1\n"} {
		_, err := ParseRaftEngineType(raw)
		require.ErrorIs(t, err, ErrUnsupportedRaftEngine)
		path := filepath.Join(t.TempDir(), RaftEngineMarkerFile)
		require.NoError(t, os.WriteFile(path, []byte(raw), RaftEngineMarkerPerm))
		marker, ok, err := ReadRaftEngineMarkerFence(path)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, RaftEngineEtcd, marker.Engine)
		require.Equal(t, raw == "etcd+m1b+ddi1\n", marker.Fenced)
		require.True(t, marker.DynamoReceipts)
		require.NoError(t, PrepareFreshRaftEngineMarkerFence(filepath.Dir(path)))
		require.NoError(t, ensureRaftEngineDataDir(filepath.Dir(path), RaftEngineEtcd))
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, raw, string(data), "startup must preserve the existing receipt marker")
	}
}

func TestDynamoReceiptMarkerRejectsProtectedOrMalformed(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"etcd-bootstrap-v1+ddi1\n", "etcd-bootstrap-v2-m1b+ddi1\n",
		"etcd+ddi1", "etcd+m1b+ddi1+ddi1\n", " ETCD+ddi1\n",
	} {
		path := filepath.Join(t.TempDir(), RaftEngineMarkerFile)
		require.NoError(t, os.WriteFile(path, []byte(raw), RaftEngineMarkerPerm))
		_, ok, err := ReadRaftEngineMarkerFence(path)
		require.ErrorIs(t, err, ErrUnsupportedRaftEngine, raw)
		require.False(t, ok)
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, raw, string(data))
	}
}
