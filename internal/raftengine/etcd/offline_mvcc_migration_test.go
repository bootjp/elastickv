package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadOfflineMVCCMigrationCutFromCompleteWAL(t *testing.T) {
	fixture, _ := offlineBaselineFixture(t, true)
	index, digest, err := ReadOfflineMVCCMigrationCut(t.Context(), fixture.DataDir, fixture.Ownership)
	require.NoError(t, err)
	require.Equal(t, uint64(3), index)
	require.Len(t, digest, 64)
}
