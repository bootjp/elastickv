package etcd

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALResumeMatchesRecovery(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	b := j.current.Boundary
	first := b.Commit + 1
	for _, step := range []struct {
		index, term, commit uint64
		value               string
	}{
		{first, b.Term + 1, b.Commit, "original"},
		{first + 1, b.Term + 1, b.Commit, "truncated"},
		{first, b.Term + 2, b.Commit, "replacement"},
		{0, b.Term + 2, first, ""},
		{first + 1, b.Term + 2, first + 1, "appended"},
	} {
		prev := j.committed.decoded
		require.NotNil(t, prev)
		prior := prev.image.entries[step.index]
		var entries []*raftpb.Entry
		if step.index != 0 {
			entries = []*raftpb.Entry{testMVCCWALEntry(step.index, step.term, step.value)}
		}
		state := &raftpb.HardState{Term: proto.Uint64(step.term), Commit: proto.Uint64(step.commit)}
		require.NoError(t, storage.Save(state, entries))
		require.Same(t, prior, prev.image.entries[step.index])
		if step.index == first+1 || step.index == 0 {
			require.NotNil(t, prev.image.entries[first])
			require.NotNil(t, j.committed.decoded)
			require.Same(t, prev.image.entries[first], j.committed.decoded.image.entries[first])
		}
		full, log, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
		require.NoError(t, err)
		require.Equal(t, full, j.current.Boundary)
		require.Len(t, j.log, len(log))
		for i, e := range log {
			require.True(t, proto.Equal(e, j.log[i]))
		}
	}
}

func TestMVCCWALResumeRejectsMutatedProjection(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	b := j.current.Boundary
	index := b.Commit + 1
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(index, b.Term, "original")}))
	j.log[len(j.log)-1].Data[0] ^= 1
	state := &raftpb.HardState{Term: proto.Uint64(b.Term), Vote: proto.Uint64(b.Vote), Commit: proto.Uint64(index)}
	require.ErrorContains(t, storage.Save(state, nil), "synchronized WAL differs")
	require.True(t, j.pending)
}

func TestMVCCWALResumeBoundsFrameBeforeAllocation(t *testing.T) {
	const start = 4096
	path := filepath.Join(t.TempDir(), "segment.wal")
	data := make([]byte, start+64)
	binary.LittleEndian.PutUint64(data[start:], 1024)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	r := mvccWALSaveReadback{before: mvccWALRecoveryBoundary{LastRecordEnd: start}, prefix: &walDecodedPrefix{image: newBaselineWALImage()}}
	err := r.resume(path, newBaselineWALImage())
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.ErrorContains(t, err, "max entry size limit exceeded")
}

func TestMVCCWALResumeReleasesCheckpointedPayloads(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() {
		if storage != nil {
			require.NoError(t, storage.Close())
		}
	})
	b := j.current.Boundary
	n := b.Commit + 1
	state := &raftpb.HardState{Term: proto.Uint64(b.Term), Vote: proto.Uint64(b.Vote), Commit: proto.Uint64(n)}
	entry := testMVCCWALEntry(n, b.Term, "checkpointed")
	entry.Data = make([]byte, 1<<20)
	require.NoError(t, storage.Save(state, []*raftpb.Entry{entry}))
	require.NoError(t, storage.SaveSnap(&raftpb.Snapshot{Metadata: testSnapshotMetadata(n, b.Term, []uint64{1}), Data: []byte("checkpoint")}))
	check := func() {
		t.Helper()
		require.Empty(t, j.log)
		require.NotNil(t, j.committed.decoded)
		image := j.committed.decoded.image
		require.Zero(t, len(image.entries))
		require.Empty(t, image.entryIndexes)
		require.Empty(t, image.entryDigests)
	}
	check()
	require.NoError(t, storage.Close())
	storage = nil
	require.NoError(t, j.recover(t.Context(), nil))
	check()
	storage = openMVCCWALTestStorage(t, j)
	state = &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(n)}
	require.NoError(t, storage.Save(state, nil))
	check()
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n+1, b.Term+1, "next")}))
	full, log, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
	require.NoError(t, err)
	require.Equal(t, full, j.current.Boundary)
	require.Len(t, log, 1)
	require.Len(t, j.log, 1)
	require.True(t, proto.Equal(log[0], j.log[0]))
}

func TestMVCCWALResumeReusesOnlyUnchangedProjection(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	b := j.current.Boundary
	n := b.Commit + 1
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n, b.Term, "first")}))
	original := j.log[len(j.log)-1]
	require.NotSame(t, original, j.committed.decoded.image.entries[n])
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n+1, b.Term, "second")}))
	require.Same(t, original, j.log[len(j.log)-2])
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(n, b.Term, "replacement")}))
	require.Equal(t, "replacement", string(j.log[len(j.log)-1].Data))
	require.NotSame(t, original, j.log[len(j.log)-1])
}
