package server

import (
	"os"
	"testing"

	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/stretchr/testify/require"
)

func TestRedisKeyIndexDefaultForDataGroups(t *testing.T) {
	const setting = "ELASTICKV_REDIS_KEY_INDEX"
	t.Setenv(setting, "")
	require.NoError(t, os.Unsetenv(setting))

	single := []noderuntime.GroupSpec{{ID: 1}}
	require.True(t, redisKeyIndexForGroups(single))
	require.True(t, redisKeyIndexForGroups([]noderuntime.GroupSpec{{ID: 1}, {ID: noderuntime.DedicatedTSORaftGroupID}}))
	require.False(t, redisKeyIndexForGroups([]noderuntime.GroupSpec{{ID: 1}, {ID: 2}}))
	require.False(t, redisKeyIndexForGroups(nil))

	t.Setenv(setting, "false")
	require.False(t, redisKeyIndexForGroups(single))
}
