package store

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPebbleLifecycleWaitingRaftHandoff(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fsm.db")
	binding := [32]byte{1}
	for range 2 {
		owner, err := AcquirePebbleLifecycle(dir)
		require.NoError(t, err)
		db, err := owner.OpenWaitingRaftPebbleStore(binding)
		require.NoError(t, err)
		require.NoError(t, owner.Close())
		_, err = AcquirePebbleLifecycle(dir)
		require.Error(t, err)
		opened, ok := db.(*pebbleStore)
		require.True(t, ok)
		require.NoError(t, opened.VerifyMVCCWaitingFSM(binding))
		require.NoError(t, db.Close())
	}
	owner, err := AcquirePebbleLifecycle(dir)
	require.NoError(t, err)
	_, err = owner.OpenRecoveredRaftPebbleStore()
	require.ErrorContains(t, err, "no durable activation")
	next, err := AcquirePebbleLifecycle(dir)
	require.NoError(t, err)
	require.NoError(t, next.Close())
}
