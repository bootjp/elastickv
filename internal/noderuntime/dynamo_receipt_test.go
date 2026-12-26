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
	}
}
