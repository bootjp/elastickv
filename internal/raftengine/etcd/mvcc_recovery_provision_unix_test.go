//go:build unix

package etcd

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestMVCCRecoveryProvisionRejectsFIFO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "group-1.json")
	require.NoError(t, unix.Mkfifo(path, 0o600))
	_, err := readMVCCProvision(path)
	require.ErrorContains(t, err, "MVCC recovery provision must be a private regular file")
}
