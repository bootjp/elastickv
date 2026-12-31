package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2RedoHardStateCutAfterSnapshotOnlyWAL(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	originalSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 64 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = originalSize })

	journal, snapshot := newSnapshotOnlyWALV2TestJournal(t)
	before := journal.current.Boundary
	require.Equal(t, genesisWALSegment, before.FirstSegment)
	require.Equal(t, genesisWALSegment, before.LastSegment)
	require.Equal(t, snapshot.GetMetadata().GetIndex(), before.Last)
	require.Equal(t, before.Last, before.SnapshotIndex)
	require.Empty(t, journal.log)

	wanted := &raftpb.HardState{
		Term: proto.Uint64(before.Term + 1), Vote: proto.Uint64(1), Commit: proto.Uint64(before.Commit),
	}
	pending, err := journal.prepare(t.Context(), wanted, nil)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(journal.dir, mvccWALPrepareFile, pending))

	// Redo opens the copied segment at this offset. Set the threshold there
	// so the HardState-only save must cut even if its frame is still buffered.
	wal.SegmentSizeBytes = before.LastRecordEnd
	reopened := mvccSnapshotCrashJournal(journal.dir, journal.certificate.receipt)
	require.NoError(t, reopened.recover(t.Context(), nil))
	after := reopened.current.Boundary
	require.Equal(t, mvccWALV2, reopened.current.Version)
	require.Equal(t, pending.Sequence, reopened.current.Sequence)
	require.Equal(t, pending.After, after.logical())
	require.Equal(t, before.FirstSegment, after.FirstSegment)
	require.Equal(t, "0000000000000001-000000000000002a.wal", after.LastSegment)
	walDir := filepath.Join(journal.dir, walDirName)
	require.FileExists(t, filepath.Join(walDir, after.LastSegment))
	require.NoFileExists(t, filepath.Join(journal.dir, mvccWALPrepareFile))

	native, state, entries, err := openAndReadWAL(zap.NewNop(), walDir, *raftSnapshotMarker(snapshot))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	require.True(t, proto.Equal(wanted, &state))
	require.Empty(t, entries)
}

func newSnapshotOnlyWALV2TestJournal(t *testing.T) (*mvccWALJournal, *raftpb.Snapshot) {
	t.Helper()
	const index, term = uint64(41), uint64(2)
	dir := t.TempDir()
	walDir := filepath.Join(dir, walDirName)
	snapDir := filepath.Join(dir, snapDirName)
	require.NoError(t, os.Mkdir(snapDir, 0o700))
	w, err := wal.Create(zap.NewNop(), walDir, []byte("snapshot-only WAL"))
	require.NoError(t, err)
	storage := newNativeRaftStorage(zap.NewNop(), w, snapDir)
	crc, err := writeFSMSnapshotFile(&recoveryProofSnapshot{data: []byte("snapshot base")}, filepath.Join(dir, fsmSnapDirName), index)
	require.NoError(t, err)
	snapshot := &raftpb.Snapshot{
		Metadata: testSnapshotMetadata(index, term, []uint64{1}),
		Data:     encodeSnapshotToken(index, crc),
	}
	require.NoError(t, storage.SaveSnap(snapshot))
	require.NoError(t, storage.Save(&raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(index)}, nil))
	require.NoError(t, storage.Close())
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })

	boundary, entries, err := readMVCCWALRecoveryBoundary(t.Context(), dir)
	require.NoError(t, err)
	require.Empty(t, entries)
	receipt := mvccWALRecoveryReceipt{
		KeyID:      "test-key",
		Binding:    mvccWALRecoveryBinding{Replica: 1, Lineage: [16]byte{1}, Generation: [16]byte{2}},
		Activation: raftengine.NewAppliedEntryIdentity(index, term, 0, []byte("snapshot activation")),
		Boundary:   boundary,
	}
	receipt.Tag, err = receipt.tag(testMVCCReceiptKey)
	require.NoError(t, err)
	journal := mvccSnapshotCrashJournal(dir, receipt)
	require.NoError(t, journal.initialize(t.Context()))
	require.NoError(t, journal.recover(t.Context(), nil))
	require.NoError(t, journal.transitionV2(t.Context()))
	return journal, snapshot
}
