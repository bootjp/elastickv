package raftbootstrap

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTxnOwnerMarkerSurvivesBootstrapAndFence(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"+own1", "+ddi1+own1"} {
		dir := t.TempDir()
		files := NewStore(dir)
		in, e := fixture(t)
		put(t, dir, MarkerFile, []byte("etcd"+suffix+"\n"))
		require.NoError(t, files.Publish(in, e))
		require.Equal(t, "etcd-bootstrap-v1"+suffix+"\n", string(diskBytes(t, dir, MarkerFile)))
		_, err := files.UpgradeRequiredMarkerFence(in.Identity)
		require.NoError(t, err)
		require.Equal(t, "etcd-bootstrap-v2-m1b"+suffix+"\n", string(diskBytes(t, dir, MarkerFile)))
		require.NoError(t, files.RequireDynamoReceipts(&in))
		require.Equal(t, "etcd-bootstrap-v2-m1b+ddi1+own1\n", string(diskBytes(t, dir, MarkerFile)))
	}
	for _, bad := range []string{"etcd+own1+ddi1\n", "etcd+own1+own1\n", "etcd+own1", "etcd+own2\n", "etcd+own1+m1b\n", "etcd+ddi1+own1+own1\n"} {
		_, err := ParseMarker([]byte(bad))
		require.ErrorIs(t, err, ErrUnsupported, bad)
	}
}
