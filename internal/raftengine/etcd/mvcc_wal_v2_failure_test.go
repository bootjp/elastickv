package etcd

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type interruptedV2Writer struct {
	mvccWALV2Writer
}

func (w interruptedV2Writer) Sync() error {
	if err := w.mvccWALV2Writer.Sync(); err != nil {
		return err
	}
	return errors.New("injected failure after sync")
}

func TestMVCCWALV2FailedCompletionAndRedo(t *testing.T) {
	j, s := openObservedJournal(t)
	b := j.current.Boundary
	n := b.Commit + 1
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n, b.Term, "a")}))
	previous := j.current
	update := []*raftpb.Entry{testMVCCWALEntry(n, b.Term+1, "b"), testMVCCWALEntry(n+1, b.Term+1, "c")}
	state := &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(n + 1)}
	writer, ok := any(s.w).(mvccWALV2Writer)
	require.True(t, ok)
	require.ErrorContains(t, j.saveV2(state, update, interruptedV2Writer{writer}), "injected failure after sync")
	require.Equal(t, previous, j.current)
	require.True(t, j.pending)
	require.Equal(t, "a", string(j.log[len(j.log)-1].GetData()))
	require.Error(t, authorizeMVCCApply(s, b.Commit, update))
	require.Error(t, s.Save(state, update))
	require.NoError(t, s.Close())
	file := filepath.Join(j.dir, walDirName, previous.Boundary.LastSegment)
	require.NoError(t, os.Truncate(file, previous.Boundary.LastRecordEnd+12))
	var p mvccWALPreparation
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, &p))
	reopened := mvccSnapshotCrashJournal(j.dir, j.certificate.receipt)
	require.NoError(t, reopened.recover(t.Context(), nil))
	require.Equal(t, p.After, reopened.current.Boundary.logical())
	require.Equal(t, previous.Tag, reopened.current.Previous)
	require.Equal(t, previous.Sequence+1, reopened.current.Sequence)
	require.Equal(t, "b", string(reopened.log[len(reopened.log)-2].GetData()))
	require.Equal(t, "c", string(reopened.log[len(reopened.log)-1].GetData()))
	settled := reopened.current
	// A crash after replacing the receipt but before deleting the preparation.
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p))
	require.NoError(t, reopened.recover(t.Context(), nil))
	require.Equal(t, settled, reopened.current)
	require.NoFileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
}

func TestMVCCWALV2DisabledStartupPreservesPendingUpdate(t *testing.T) {
	dir := t.TempDir()
	_, origin := seedMVCCStartupReceipt(t, dir)
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	j := mvccSnapshotCrashJournal(dir, origin)
	require.NoError(t, j.initialize(t.Context()))
	require.NoError(t, j.recover(t.Context(), nil))
	require.NoError(t, j.transitionV2(t.Context()))
	b := j.current.Boundary
	p, err := j.prepare(t.Context(), nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, "pending")})
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, p))
	inactive := mvccSnapshotCrashJournal(dir, origin)
	err = recoverStartupWALJournal(OpenConfig{DataDir: dir, GroupID: origin.Binding.Group, NodeID: origin.Binding.Replica, directoryOwnership: owner, mvccWALJournal: inactive})
	require.ErrorContains(t, err, "explicitly supported version")
	var receipt mvccWALRecoveryReceipt
	var prep mvccWALPreparation
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &receipt))
	require.NoError(t, readMVCCWALJournalRecord(dir, mvccWALPrepareFile, &prep))
	require.Equal(t, j.current, receipt)
	require.Equal(t, p, prep)
	require.NoError(t, j.loadCurrentWAL(t.Context()))
}

func TestMVCCWALV2LatentCorruption(t *testing.T) {
	for _, mode := range []string{"observed", "readback"} {
		t.Run(mode, func(t *testing.T) {
			j, s := openObservedJournal(t)
			j.verifyEverySave = mode == "readback"
			b := j.current.Boundary
			n := b.Commit + 1
			const text = "original durable data"
			require.NoError(t, s.Save(&raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(n)}, []*raftpb.Entry{testMVCCWALEntry(n, b.Term+1, text)}))
			old := j.current
			damageV2Entry(t, j, text)
			err := s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n+1, b.Term+1, "later")})
			if j.verifyEverySave {
				require.Error(t, err)
				require.Equal(t, old, j.current)
			} else {
				require.NoError(t, err)
				// A checkpoint cannot discard the damaged interval.
				require.Error(t, s.SaveSnap(&raftpb.Snapshot{Metadata: testSnapshotMetadata(n, b.Term+1, []uint64{1}), Data: []byte("checkpoint")}))
			}
			require.True(t, j.pending)
			require.NoError(t, s.Close())
			reopened := mvccSnapshotCrashJournal(j.dir, j.certificate.receipt)
			require.Error(t, reopened.recover(t.Context(), nil))
			require.True(t, reopened.pending)
		})
	}
}

func damageV2Entry(t *testing.T, j *mvccWALJournal, text string) {
	t.Helper()
	b := j.current.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_RDWR, 0)
	require.NoError(t, err)
	data := make([]byte, b.LastRecordEnd)
	_, err = f.ReadAt(data, 0)
	require.NoError(t, err)
	offset := bytes.Index(data, []byte(text))
	require.GreaterOrEqual(t, offset, 0)
	_, err = f.WriteAt([]byte{data[offset] ^ 1}, int64(offset))
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
}
