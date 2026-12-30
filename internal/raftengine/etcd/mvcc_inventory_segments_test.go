package etcd

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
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
	image, err := readInventoryWAL(t.Context(), filepath.Join(dir, walDirName))
	if err != nil {
		return nil, err
	}
	return inspectInventoryGeneration(t.Context(), dir, image, nil)
}

func TestMVCCInventoryIgnoresAbandonedSnapshotMarker(t *testing.T) {
	for _, retained := range []bool{false, true} {
		dir := inventorySegmentFixture(t, 2, false, false)
		walDir, snapDir := filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName)
		require.NoError(t, os.Mkdir(snapDir, 0o700))
		w, err := wal.Open(zap.NewNop(), walDir, &walpb.Snapshot{})
		require.NoError(t, err)
		_, _, _, err = w.ReadAll()
		require.NoError(t, err)
		conf := &raftpb.ConfState{Voters: []uint64{7}}
		var cut uint64
		if retained {
			cut = 2
			require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(cut), Term: proto.Uint64(3), ConfState: conf}))
			require.NoError(t, snap.New(zap.NewNop(), snapDir).SaveSnap(&raftpb.Snapshot{
				Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(cut), Term: proto.Uint64(3), ConfState: conf},
				Data:     []byte("snapshot"),
			}))
		}
		require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(100), Term: proto.Uint64(4), ConfState: conf}))
		require.NoError(t, w.Close())
		owner, err := AcquireOfflineBaselineOwnership(dir)
		require.NoError(t, err)
		result, err := InspectOfflineMVCCWAL(t.Context(), dir, owner, func(io.Reader, uint64, bool) (string, error) {
			return "fixture", nil
		})
		require.NoError(t, owner.Close())
		require.NoError(t, err)
		require.Equal(t, cut, result.SnapshotIndex)
		require.Equal(t, uint64(2), result.LastIndex)
		require.Equal(t, uint64(2), result.Commit)
	}
}

func TestMVCCInventoryReceivedSnapshotSupersedesUncommittedEntry(t *testing.T) {
	testInventoryReceivedSnapshotSupersession(t, 1)
	testInventoryReceivedSnapshotSupersession(t, 3)
}

func testInventoryReceivedSnapshotSupersession(t *testing.T, discardedTerm uint64) {
	t.Helper()
	dir := t.TempDir()
	walDir, snapDir := filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName)
	require.NoError(t, os.Mkdir(snapDir, 0o700))
	w, err := wal.Create(zap.NewNop(), walDir, nil)
	require.NoError(t, err)
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)})
	require.NoError(t, err)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(discardedTerm), Commit: proto.Uint64(1)}, []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(1), Type: raftpb.EntryConfChange.Enum(), Data: change},
		{Index: proto.Uint64(2), Term: proto.Uint64(discardedTerm), Type: raftpb.EntryNormal.Enum(), Data: []byte("uncommitted")},
	}))
	conf := &raftpb.ConfState{Voters: []uint64{7}}
	require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(2), Term: proto.Uint64(2), ConfState: conf}))
	require.NoError(t, snap.New(zap.NewNop(), snapDir).SaveSnap(&raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2), Term: proto.Uint64(2), ConfState: conf},
		Data:     []byte("received snapshot"),
	}))
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(4), Commit: proto.Uint64(2)}, nil))
	require.NoError(t, w.Close())

	owner, err := AcquireOfflineBaselineOwnership(dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	result, err := InspectOfflineMVCCWAL(t.Context(), dir, owner, func(io.Reader, uint64, bool) (string, error) {
		return "fixture", nil
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.SnapshotIndex)
	require.Equal(t, uint64(2), result.SnapshotTerm)
	require.Equal(t, uint64(2), result.Commit)
	require.Equal(t, []string{"7"}, result.Voters)
	require.Zero(t, result.ConfigurationIndex)
}

func TestMVCCInventoryRequiresNativeWALSegmentLocks(t *testing.T) {
	dir := inventorySegmentFixture(t, 2, false, false)
	w, err := wal.Open(zap.NewNop(), filepath.Join(dir, walDirName), &walpb.Snapshot{})
	require.NoError(t, err)
	_, err = AcquireOfflineMVCCInventoryOwnership(dir)
	require.Error(t, err)
	require.NoError(t, w.Close())
	owner, err := AcquireOfflineMVCCInventoryOwnership(dir)
	require.NoError(t, err)
	require.NoError(t, owner.Close())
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
		image, err := readInventoryWAL(t.Context(), filepath.Join(o.DataDir, walDirName))
		require.NoError(t, err)
		snapshot, err := selectInventorySnapshot(t.Context(), o.DataDir, image)
		require.NoError(t, err)
		require.NoError(t, validateInventorySegmentStart(image, snapshot))
		boundary, _, err := readMVCCWALRecoveryBoundary(t.Context(), o.DataDir)
		require.NoError(t, err)
		require.Equal(t, boundary.Physical[:], image.segmentWitness.Sum(nil))
	}
}

func TestMVCCInventoryPhysicalReplay(t *testing.T) {
	dir := inventorySegmentFixture(t, 1, false, false)
	image, err := readInventoryWAL(t.Context(), filepath.Join(dir, walDirName))
	require.NoError(t, err)
	require.NoError(t, validateInventorySegmentStart(image, nil))
	r := image.inventory
	r.indexes = []uint64{1, 3, 2, 3}
	require.ErrorContains(t, validateInventorySegmentStart(image, nil), "gap")
	r.indexes = []uint64{1, 2, 3, 2, 3}
	require.ErrorContains(t, validateInventorySegmentStart(image, nil), "tail disagree")
	r.indexes = []uint64{1, 2, 3, 2}
	require.NoError(t, validateInventorySegmentStart(image, nil))
	image.segmentPaths = append(image.segmentPaths, "0000000000000001-0000000000000000.wal")
	r.starts = append(r.starts, inventoryStart{entries: len(r.indexes), snapshots: len(image.snapshots)})
	require.ErrorContains(t, validateInventorySegmentStart(image, nil), "snapshot missing")
	image.snapshots = append(image.snapshots, &walpb.Snapshot{Index: proto.Uint64(2), Term: proto.Uint64(3)})
	snap := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2), Term: proto.Uint64(3)}}
	require.ErrorContains(t, validateInventorySegmentStart(image, snap), "HardState missing")
	raw, err := proto.Marshal(image.hardState)
	require.NoError(t, err)
	require.NoError(t, image.consumeState(raw))
	require.NoError(t, validateInventorySegmentStart(image, snap))
	image.snapshots = append(image.snapshots, &walpb.Snapshot{Index: proto.Uint64(2), Term: proto.Uint64(2)})
	require.ErrorContains(t, validateInventorySegmentStart(image, snap), "conflicting")
}

func TestMVCCInventoryRejectsPhysicalGapBeforeWALRewrite(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, walDirName)
	logger := zap.NewNop()
	w, err := wal.Create(logger, walDir, nil)
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)})
	require.NoError(t, err)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(1)}, []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: data},
		{Index: proto.Uint64(3), Term: proto.Uint64(3)},
	}))
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(3)}, []*raftpb.Entry{
		{Index: proto.Uint64(2), Term: proto.Uint64(3)},
		{Index: proto.Uint64(3), Term: proto.Uint64(3)},
	}))
	require.NoError(t, w.Close())
	reader, err := wal.OpenForRead(logger, walDir, &walpb.Snapshot{})
	require.NoError(t, err)
	_, _, _, err = reader.ReadAll()
	require.Error(t, err)
	if err := reader.Close(); err != nil {
		require.ErrorIs(t, err, os.ErrInvalid)
	}

	report, err := inspectSegmentFixture(t, dir)
	require.ErrorContains(t, err, "gap during WAL replay")
	require.Nil(t, report)
}

func TestMVCCInventorySparseCommittedRewrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), walDirName)
	w, err := wal.Create(zap.NewNop(), dir, nil)
	require.NoError(t, err)
	entry := func(i uint64, value string) *raftpb.Entry {
		return &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: []byte(value)}
	}
	state := &raftpb.HardState{Term: proto.Uint64(3), Commit: proto.Uint64(2)}
	require.NoError(t, w.Save(state, []*raftpb.Entry{entry(2, "before")}))
	require.NoError(t, w.Save(state, []*raftpb.Entry{entry(1, "prefix"), entry(2, "after")}))
	require.NoError(t, w.Close())
	_, err = readInventoryWAL(t.Context(), dir)
	require.ErrorContains(t, err, "replaces a committed entry")
}

func TestMVCCInventorySegmentNames(t *testing.T) {
	old := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 4096
	t.Cleanup(func() { wal.SegmentSizeBytes = old })
	dir := inventorySegmentFixture(t, 1, false, false)
	w, err := wal.Open(zap.NewNop(), filepath.Join(dir, walDirName), &walpb.Snapshot{})
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	entry := &raftpb.Entry{Index: proto.Uint64(3), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: make([]byte, 1<<20)}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Vote: proto.Uint64(7), Commit: proto.Uint64(3)}, []*raftpb.Entry{entry}))
	require.NoError(t, w.Close())
	report, err := inspectSegmentFixture(t, dir)
	require.NoError(t, err)
	require.Equal(t, genesisWALSegment, report.FirstSegment)
	require.Equal(t, "0000000000000001-0000000000000004.wal", report.LastSegment)
}

func TestMVCCInventoryCommittedDigest(t *testing.T) {
	read := func(learner uint64, committed, tail string) *OfflineMVCCWAL {
		t.Helper()
		dir := t.TempDir()
		w, err := wal.Create(zap.NewNop(), filepath.Join(dir, walDirName), nil)
		require.NoError(t, err)
		change := func(index, id uint64, kind raftpb.ConfChangeType) *raftpb.Entry {
			t.Helper()
			data, err := proto.Marshal(&raftpb.ConfChange{Type: kind.Enum(), NodeId: proto.Uint64(id)})
			require.NoError(t, err)
			return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: data}
		}
		entries := []*raftpb.Entry{
			change(1, 7, raftpb.ConfChangeAddNode), change(2, learner, raftpb.ConfChangeAddLearnerNode),
			{Index: proto.Uint64(3), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: []byte(committed)},
			{Index: proto.Uint64(4), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: []byte(tail)},
		}
		require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Vote: proto.Uint64(7), Commit: proto.Uint64(3)}, entries))
		require.NoError(t, w.Close())
		r, err := inspectSegmentFixture(t, dir)
		require.NoError(t, err)
		return r
	}
	a, b, c := read(8, "same", "x"), read(9, "same", "x"), read(8, "same", "y")
	changed := read(8, "different", "x")
	require.Equal(t, a.Commit, changed.Commit)
	require.Equal(t, a.BaseDigest, changed.BaseDigest)
	require.NotEqual(t, a.CommittedDigest, changed.CommittedDigest)
	require.Equal(t, a.BaseDigest, b.BaseDigest)
	require.NotEqual(t, a.CommittedDigest, b.CommittedDigest)
	require.Equal(t, a.CommittedDigest, c.CommittedDigest)
	require.NotEqual(t, a.PhysicalDigest, c.PhysicalDigest)
}

func TestMVCCInventoryWALScanCancellation(t *testing.T) {
	options, _ := offlineBaselineFixture(t, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	image := newBaselineWALImage()
	image.scanContext = ctx
	image.inspectEntry = func(*raftpb.Entry) error {
		cancel()
		return nil
	}
	err := readBaselineSegments(filepath.Join(options.DataDir, walDirName), image)
	require.ErrorIs(t, err, context.Canceled)
}

func TestMVCCInventoryAllowsSupersededSnapshotMarker(t *testing.T) {
	dir := inventorySegmentFixture(t, 2, false, false)
	walDir, snapDir, fsmDir := filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, os.Mkdir(snapDir, 0o700))
	require.NoError(t, os.Mkdir(fsmDir, 0o700))
	lg := zap.NewNop()
	snapshotter := snap.New(lg, snapDir)
	w, err := wal.Open(lg, walDir, &walpb.Snapshot{})
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	abandoned := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(4), Term: proto.Uint64(3), ConfState: &raftpb.ConfState{Voters: []uint64{7}},
	}, Data: []byte("abandoned")}
	require.NoError(t, snapshotter.SaveSnap(abandoned))
	require.NoError(t, w.SaveSnapshot(raftSnapshotMarker(abandoned)))
	require.NoError(t, w.Close())

	selected, err := loadPersistedSnapshot(lg, walDir, snapshotter)
	require.NoError(t, err)
	require.Zero(t, selected.GetMetadata().GetIndex())
	require.NoError(t, discardUncommittedSnapshotFiles(snapDir, fsmDir, 2))

	w, err = wal.Open(lg, walDir, &walpb.Snapshot{})
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	entries := []*raftpb.Entry{{Index: proto.Uint64(3), Term: proto.Uint64(4)}, {Index: proto.Uint64(4), Term: proto.Uint64(4)}}
	require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(4), Term: proto.Uint64(4)}, entries))
	require.NoError(t, w.Save(nil, entries[1:]))
	require.NoError(t, w.Close())

	selected, err = loadPersistedSnapshot(lg, walDir, snapshotter)
	require.NoError(t, err)
	require.Zero(t, selected.GetMetadata().GetIndex())
	w, state, replay, err := openAndReadWAL(lg, walDir, walpb.Snapshot{})
	require.NoError(t, err)
	require.Equal(t, uint64(4), state.GetCommit())
	require.Len(t, replay, 4)
	require.NoError(t, w.Close())

	result, err := inspectSegmentFixture(t, dir)
	require.NoError(t, err)
	require.Equal(t, uint64(0), result.SnapshotIndex)
	require.Equal(t, uint64(4), result.Commit)

	image, err := readInventoryWAL(t.Context(), walDir)
	require.NoError(t, err)
	marker := image.snapshots[len(image.snapshots)-1]
	record := image.inventory.snapshotRecords[marker]
	writtenAfterMarker := image.inventory.replacements[4]
	image.inventory.replacements[4] = record.entries
	_, err = selectInventorySnapshot(t.Context(), dir, image)
	require.ErrorContains(t, err, "no WAL-valid snapshot available")

	image.inventory.replacements[4] = writtenAfterMarker
	image.entries[4].Term = proto.Uint64(3)
	_, err = selectInventorySnapshot(t.Context(), dir, image)
	require.ErrorContains(t, err, "no WAL-valid snapshot available")
}
