package kv

import (
	"context"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestApplyMigrationCleanupCommandDeletesBoundedVersions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("old"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("new"), 20, 0))
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	cmd, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
		JobId:           1,
		Mode:            pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart:      []byte("a"),
		RangeEnd:        []byte("b"),
		MaxCommitTs:     10,
		MaxVersions:     16,
		MaxBytes:        1 << 20,
		MaxScannedBytes: 1 << 20,
		KeyFamily:       1,
	})
	require.NoError(t, err)
	result, ok := fsm.applyMigrationCleanup(ctx, cmd[1:]).(store.CleanupVersionsResult)
	require.True(t, ok)
	require.True(t, result.Done)
	require.Equal(t, uint64(1), result.DeletedRows)

	value, err := st.GetAt(ctx, []byte("a"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), value)
	_, err = st.GetAt(ctx, []byte("a"), 10)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestLegacyMigrationCleanupRejectsRetiredJob(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("old"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("new"), 20, 0))
	fsm, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1)).(*kvFSM)
	require.True(t, ok)

	require.NoError(t, fsm.RecordAppliedConfiguration(9))
	ownership, ok := st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	require.NoError(t, ownership.ClearMigrationStateWithOwnership(ctx, store.MigrationOwnershipState{
		JobID: 1, LocalGroupID: 1, OwnerGroupID: 2, Role: store.MigrationNonOwner, Generation: "0123456789abcdef",
		RouteStart: []byte("a"), RouteEnd: []byte("b"), ConfigurationIndex: 9, CatalogVersion: 2, RouteID: 2, DescriptorHash: make([]byte, 32), MinWriteTSExclusive: 10,
	}, 10))
	cmd, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
		JobId: 1, ExpectedConfigurationIndex: 9, RequireConfigurationIndex: true,
		Mode:            pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart:      []byte("a"),
		RangeEnd:        []byte("b"),
		MaxCommitTs:     10,
		MaxVersions:     16,
		MaxBytes:        1 << 20,
		MaxScannedBytes: 1 << 20,
		KeyFamily:       1,
	})
	require.NoError(t, err)
	requireCASRejection(t, fsm.applyMigrationCleanup(ctx, cmd[1:]), store.ErrMigrationRetired)

	value, err := st.GetAt(ctx, []byte("a"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), value)
	value, err = st.GetAt(ctx, []byte("a"), 10)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
}
