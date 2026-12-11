package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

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

func TestVersionIdentityCleanupRejectsTombstoneRemovalWithDifferentRetainedHistory(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"retained", "compacted"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			st, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			fsm, ok := NewKvFSMWithHLC(st, nil).(*kvFSM)
			require.True(t, ok)
			enableCASApplyForTest(t, fsm)
			key := []byte("a")
			require.NoError(t, st.PutAt(ctx, key, []byte("issued"), 10, 0))
			issued, err := store.GetVersionAt(ctx, st, key, 10)
			require.NoError(t, err)
			require.NoError(t, st.DeleteAt(ctx, key, 20))
			if name == "compacted" {
				require.NoError(t, st.Compact(ctx, 21))
			}
			cmd, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
				JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
				RangeStart: key, RangeEnd: nextScanCursor(key), MaxCommitTs: 20, MaxVersions: 1,
			})
			require.NoError(t, err)
			fsm.SetApplyIndex(2)
			requireCASRejection(t, fsm.Apply(cmd), store.ErrMigrationOwnership)
			requireCASProgress(t, fsm, 2)
			requireCASRejection(t, applyCASFrame(t, fsm, 3, casApplyRequest(25, 30, issued.TS, string(key), "resurrect")), ErrCASMismatch)
			requireCASProgress(t, fsm, 3)
			_, err = store.GetVersionAt(ctx, st, key, 30)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		})
	}
}

func TestVersionIdentityCleanupNonOwnerClearCannotAuthorizeStagedDeletion(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"memory", "pebble"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			st := store.NewMVCCStore()
			if name == "pebble" {
				var err error
				st, err = store.NewPebbleStore(t.TempDir())
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			fsm, ok := NewKvFSMWithHLC(st, nil).(*kvFSM)
			require.True(t, ok)
			enableCASApplyForTest(t, fsm)
			const jobID = 7
			key := []byte("a")
			require.NoError(t, st.PutAt(ctx, key, []byte("live"), 11, 0))
			require.IsType(t, store.ImportVersionsResult{}, applyMigrationVersionIdentityImport(t, fsm, &pb.ImportRangeVersionsRequest{
				JobId: jobID, BracketId: 1, BatchSeq: 1, Versions: []*pb.MVCCVersion{{Key: key, CommitTs: 10, Value: []byte("staged")}},
			}, 2))
			// The retained staged head is older than the local read floor.
			require.NoError(t, st.Compact(ctx, 11))
			prefix := distribution.MigrationStagedDataKeyPrefix(jobID)
			cmd, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
				JobId: jobID, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, KeyFamily: distribution.MigrationFamilyUser,
				RangeStart: prefix, RangeEnd: store.PrefixScanEnd(prefix), MaxCommitTs: 10,
			})
			require.NoError(t, err)
			fsm.SetApplyIndex(3)
			require.ErrorIs(t, haltApplyOf(fsm.Apply(cmd)), store.ErrMigrationCleanupCutover)
			staged, err := st.GetAt(ctx, distribution.MigrationStagedDataKey(jobID, key), 20)
			require.NoError(t, err)
			require.Equal(t, []byte("staged"), staged)
			owner, ok := st.(store.MigrationOwnershipStore)
			require.True(t, ok)
			require.NoError(t, owner.ClearMigrationStateWithOwnership(ctx, store.MigrationOwnershipState{
				Generation: "0123456789abcdef", JobID: jobID, LocalGroupID: 2, OwnerGroupID: 1, Role: store.MigrationNonOwner,
				ConfigurationIndex: 1, CatalogVersion: 2, RouteID: 1, DescriptorHash: make([]byte, 32), WriteFloorKnown: true,
			}, 4))
			fsm.SetApplyIndex(5)
			response := fsm.Apply(cmd)
			requireCASRejection(t, response, store.ErrMigrationRetired)
			if name == "pebble" {
				requireCASProgress(t, fsm, 5)
			}
			staged, err = st.GetAt(ctx, distribution.MigrationStagedDataKey(jobID, key), 20)
			require.NoError(t, err)
			require.Equal(t, []byte("staged"), staged)
			live, err := store.GetVersionAt(ctx, st, key, 20)
			require.NoError(t, err)
			require.Equal(t, store.VersionedValue{TS: 11, Value: []byte("live")}, live)
		})
	}
}
