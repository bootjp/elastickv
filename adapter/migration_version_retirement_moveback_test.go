package adapter

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationRetirementMoveBackPreservesUnchangedVersions(t *testing.T) {
	r := newResplitAcceptanceRuntime(t)
	for _, client := range r.clients {
		proposer, ok := client.internal.migrationProposer.(*ownershipRuntimeProposer)
		require.True(t, ok)
		result, err := proposer.Propose(t.Context(), kv.EncodeMigrationVersionIdentityActivation())
		require.NoError(t, err)
		require.Nil(t, result.Response)
	}
	first := r.migrate(t, 1, 2, "m")
	r.migrate(t, r.ownership(t, 2)[0].RouteID, 3, "t")
	returned := r.migrate(t, r.ownership(t, 3)[0].RouteID, 1, "x")
	r.read(t, "n", "original-n")
	r.read(t, "y", "original-y")
	row, err := store.GetVersionAt(t.Context(), r.groups[1].Store, []byte("y"), ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, uint64(10), row.TS)
	reader, ok := r.clients[1].internal.leader.(interface{ AppliedConfigurationIndex() (uint64, bool) })
	require.True(t, ok)
	configuration, supported := reader.AppliedConfigurationIndex()
	require.True(t, supported)
	for _, req := range []*pb.CleanupMigrationRequest{
		{JobId: first.JobID, ExpectedSourceGroupId: 1},
		{JobId: returned.JobID, ExpectedSourceGroupId: 3},
	} {
		req.Mode, req.RangeStart, req.RangeEnd = pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, []byte("x"), []byte("z")
		req.RequireConfigurationIndex, req.ExpectedConfigurationIndex, req.MaxCommitTs = true, configuration, returned.FenceTS
		_, err = r.clients[1].CleanupMigration(t.Context(), req)
		require.Error(t, err, "an old job or a wrong-source cleanup cannot retire the returning owner")
		r.read(t, "y", "original-y")
	}
	// Online migration requires a fresh target group, not merely an empty
	// moving interval. Group 2 still owns n; group 3's old y is retired.
	r.migrate(t, moveBackOwnerRoute(t, r, 1), 3, "xx")
	returned = r.migrate(t, moveBackOwnerRoute(t, r, 3), 1, "xxx")
	r.read(t, "y", "original-y")
	row, err = store.GetVersionAt(t.Context(), r.groups[1].Store, []byte("y"), ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, uint64(10), row.TS, "repeat return must not manufacture a timestamp")
	require.NoError(t, r.put(t, 1, "y", "returned-generation", returned.FenceTS+100))
	r.read(t, "y", "returned-generation")
}

func moveBackOwnerRoute(t *testing.T, r *resplitAcceptanceRuntime, groupID uint64) uint64 {
	t.Helper()
	snapshot, err := r.server.catalog.Snapshot(t.Context())
	require.NoError(t, err)
	for _, route := range snapshot.Routes {
		if route.GroupID == groupID && route.State == distribution.RouteStateActive && splitOwnershipRouteContains(route, []byte("y")) {
			return route.RouteID
		}
	}
	t.Fatal("current owner route not found")
	return 0
}
