package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func inventorySegmentFixture(t *testing.T, commit uint64, replace, fullRetry bool) string {
	t.Helper()
	dir := t.TempDir()
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, walDirName), nil)
	require.NoError(t, err)
	add := func(index, id uint64) *raftpb.Entry {
		t.Helper()
		data, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(id)})
		require.NoError(t, err)
		return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: data}
	}
	second := &raftpb.Entry{Index: proto.Uint64(2), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: []byte("original")}
	state := &raftpb.HardState{Term: proto.Uint64(3), Vote: proto.Uint64(7), Commit: proto.Uint64(commit)}
	require.NoError(t, w.Save(state, []*raftpb.Entry{add(1, 7), second}))
	if replace {
		second = add(2, 8)
	}
	state.Commit = proto.Uint64(2)
	retry := []*raftpb.Entry{second}
	if fullRetry {
		retry = []*raftpb.Entry{add(1, 7), second}
	}
	require.NoError(t, w.Save(state, retry))
	require.NoError(t, w.Close())
	return dir
}

func inspectSegmentFixture(t *testing.T, dir string) (*OfflineMVCCWAL, error) {
	t.Helper()
	owner, err := AcquireOfflineBaselineOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	image, err := readInventoryWAL(filepath.Join(dir, walDirName))
	if err != nil {
		return nil, err
	}
	snapshot, err := selectInventorySnapshot(dir, image)
	if err != nil {
		return nil, err
	}
	if err := validateInventorySegmentStart(image, snapshot); err != nil {
		return nil, err
	}
	return inspectInventoryGeneration(t.Context(), dir, image, nil)
}

func TestMVCCInventorySegmentStart(t *testing.T) {
	dir := inventorySegmentFixture(t, 1, false, false)
	original := filepath.Join(dir, walDirName, genesisWALSegment)
	renamed := filepath.Join(dir, walDirName, "0000000000000000-0000000000000001.wal")
	require.NoError(t, os.Rename(original, renamed))
	_, err := wal.OpenForRead(zap.NewNop(), filepath.Dir(original), &walpb.Snapshot{})
	require.Error(t, err)
	report, err := inspectSegmentFixture(t, dir)
	require.Error(t, err, "report: %+v", report)
	require.NoError(t, os.Rename(renamed, original))
	_, err = inspectSegmentFixture(t, dir)
	require.NoError(t, err)
}

func TestMVCCInventorySegmentRewrite(t *testing.T) {
	for _, tc := range []struct {
		name               string
		commit             uint64
		replace, fullRetry bool
		voters             []string
	}{
		{"retry", 2, false, false, []string{"7"}},
		{"uncommitted replacement", 1, true, false, []string{"7", "8"}},
		{"full retry", 2, false, true, []string{"7"}},
		{"changed second entry on full retry", 2, true, true, nil},
		{"committed replacement", 2, true, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := inventorySegmentFixture(t, tc.commit, tc.replace, tc.fullRetry)
			report, err := inspectSegmentFixture(t, dir)
			if tc.voters == nil {
				require.Error(t, err, "report: %+v", report)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.voters, report.Voters)
		})
	}
}

func TestMVCCInventorySegmentCompaction(t *testing.T) {
	for _, retained := range []bool{true, false} {
		o, _ := offlineBaselineFixture(t, retained)
		image, err := readInventoryWAL(filepath.Join(o.DataDir, walDirName))
		require.NoError(t, err)
		snapshot, err := selectInventorySnapshot(o.DataDir, image)
		require.NoError(t, err)
		require.NoError(t, validateInventorySegmentStart(image, snapshot))
		boundary, _, err := readMVCCWALRecoveryBoundary(t.Context(), o.DataDir)
		require.NoError(t, err)
		require.Equal(t, boundary.Physical[:], image.segmentWitness.Sum(nil))
	}
}
