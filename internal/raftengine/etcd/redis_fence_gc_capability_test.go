package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestProtectedRedisFenceGCCapabilityPreservesFloorInheritance(t *testing.T) {
	t.Parallel()

	floor := uint32(raftengine.V4RedisFenceFloorProtocolVersion)
	reclaim := uint32(raftengine.ProtectedRedisFenceGCProtocolVersion)
	legacy := uint32(raftengine.LegacyFenceProtectionProtocolVersion)

	require.True(t, redisFenceGCProtocolMatches(floor, floor))
	require.True(t, redisFenceGCProtocolMatches(reclaim, floor))
	require.True(t, redisFenceGCProtocolMatches(reclaim, reclaim))
	require.False(t, redisFenceGCProtocolMatches(floor, reclaim))
	require.False(t, redisFenceGCProtocolMatches(reclaim, legacy))
}
