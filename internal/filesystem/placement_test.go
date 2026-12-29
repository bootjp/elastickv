package filesystem

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestServiceListFilePlacementStatsDetectsStaleCrossGroupChunk(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, placement := newMigrationTestService(t, &testCoordinatorFactory{}, 2, 100, 101)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	created, err := svc.Create(ctx, RootInode, []byte("file"), CreateOptions{Mode: testFileMode, ClientID: []byte("client")})
	require.NoError(t, err)
	_, err = svc.Write(ctx, created.Inode, created.FH, 0, []byte("data"))
	require.NoError(t, err)
	_, err = svc.MoveFile(ctx, created.Inode, 2)
	require.NoError(t, err)

	staleSource := fskeys.ChunkKey(10, created.Inode, 0)
	require.NoError(t, placement.PutAt(ctx, staleSource, []byte("stale"), placement.LastCommitTS()+1, 0))

	stats, err := svc.ListFilePlacementStats(ctx)
	require.NoError(t, err)
	require.Equal(t, map[uint64]uint64{2: 1}, stats.FilesByGroup)
	require.EqualValues(t, 1, stats.MultiShardFiles)
	require.Equal(t, []uint64{created.Inode}, stats.MultiShardInodes)
	require.Zero(t, stats.MoveInflight)
	require.EqualValues(t, 1, stats.OpenHandleLeases)
	require.Zero(t, stats.OrphanedInodes)
}

func TestServiceListFilePlacementStatsAllowsMigrationDualPlacement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, placement := newMigrationTestService(t, &testCoordinatorFactory{}, 2, 100)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	created, err := svc.Create(ctx, RootInode, []byte("file"), CreateOptions{Mode: testFileMode})
	require.NoError(t, err)

	ts := placement.LastCommitTS()
	home, err := svc.homeAt(ctx, created.Inode, ts)
	require.NoError(t, err)
	meta, err := svc.inodeAt(ctx, created.Inode, ts)
	require.NoError(t, err)
	home.State = HomeStateMigrating
	home.TargetHomeSlot = 20
	home.Epoch++
	meta.Epoch = home.Epoch
	elems, err := putElems(jsonPut(fskeys.HomeKey(created.Inode), home), jsonPut(fskeys.InodeKey(created.Inode), meta))
	require.NoError(t, err)
	require.NoError(t, svc.dispatchTxn(ctx, ts, elems, [][]byte{fskeys.HomeKey(created.Inode), fskeys.InodeKey(created.Inode)}))
	require.NoError(t, placement.PutAt(ctx, fskeys.ChunkKey(10, created.Inode, 0), []byte("source"), placement.LastCommitTS()+1, 0))
	require.NoError(t, placement.PutAt(ctx, fskeys.ChunkKey(20, created.Inode, 0), []byte("target"), placement.LastCommitTS()+1, 0))

	stats, err := svc.ListFilePlacementStats(ctx)
	require.NoError(t, err)
	require.Zero(t, stats.MultiShardFiles)
	require.Empty(t, stats.MultiShardInodes)
}

func TestServiceListFilePlacementStatsUsesPhysicalSourceGroup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, placement := newMigrationTestService(t, &testCoordinatorFactory{}, 2, 100)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	created, err := svc.Create(ctx, RootInode, []byte("file"), CreateOptions{Mode: testFileMode})
	require.NoError(t, err)

	physical := &physicalPlacementStore{
		migrationPlacementStore: placement,
		groups: map[uint64]store.MVCCStore{
			1: store.NewMVCCStore(),
			2: store.NewMVCCStore(),
		},
	}
	svc.store = physical
	chunkKey := fskeys.ChunkKey(10, created.Inode, 0)
	for _, group := range physical.groups {
		require.NoError(t, group.PutAt(ctx, chunkKey, []byte("data"), 1, 0))
	}

	stats, err := svc.ListFilePlacementStats(ctx)
	require.NoError(t, err)
	require.Equal(t, map[uint64]uint64{1: 1}, stats.FilesByGroup)
	require.EqualValues(t, 1, stats.MultiShardFiles)
	require.Equal(t, []uint64{created.Inode}, stats.MultiShardInodes)
}

type physicalPlacementStore struct {
	*migrationPlacementStore
	groups map[uint64]store.MVCCStore
}

func (s *physicalPlacementStore) FilesystemGroupIDs() []uint64 {
	return []uint64{1, 2}
}

func (s *physicalPlacementStore) ScanGroupAt(
	ctx context.Context,
	groupID uint64,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) ([]*store.KVPair, error) {
	group, ok := s.groups[groupID]
	if !ok {
		return nil, nil
	}
	return group.ScanAt(ctx, start, end, limit, ts)
}
