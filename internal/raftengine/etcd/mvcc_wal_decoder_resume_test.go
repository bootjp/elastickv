package etcd

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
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
	checkMutatedProjection(t, j, storage)
}

func TestMVCCWALResumeRejectsRolledMutatedProjection(t *testing.T) {
	j, storage := openRolledJournal(t)
	checkMutatedProjection(t, j, storage)
}

func checkMutatedProjection(t *testing.T, j *mvccWALJournal, storage *nativeRaftStorage) {
	t.Helper()
	b := j.current.Boundary
	index := b.Commit + 1
	require.NoError(t, storage.Save(nil, []*raftpb.Entry{testMVCCWALEntry(index, b.Term, "original")}))
	before := j.current
	require.NotNil(t, j.committed.decoded)
	cached := j.committed.decoded.image.entries[index]
	require.NotNil(t, cached)
	j.log[len(j.log)-1].Data[0] ^= 1
	require.Equal(t, "original", string(cached.Data))
	state := &raftpb.HardState{Term: proto.Uint64(b.Term), Vote: proto.Uint64(b.Vote), Commit: proto.Uint64(index)}
	require.ErrorContains(t, storage.Save(state, nil), "synchronized WAL differs")
	require.True(t, j.pending)
	require.Equal(t, before, j.current)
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

func openRolledJournal(t *testing.T) (*mvccWALJournal, *nativeRaftStorage) {
	t.Helper()
	old := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 4 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = old })
	j, s := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	for range 4 {
		b := j.current.Boundary
		n := b.Last + 1
		require.NoError(t, s.Save(&raftpb.HardState{Term: proto.Uint64(b.Term), Vote: proto.Uint64(b.Vote), Commit: proto.Uint64(n)}, []*raftpb.Entry{testMVCCWALEntry(n, b.Term, strings.Repeat("a", 16384))}))
	}
	require.NotNil(t, j.committed.decoded)
	require.GreaterOrEqual(t, len(j.committed.decoded.image.segmentPaths), 3)
	return j, s
}

func TestMVCCWALResumeAcrossSegments(t *testing.T) {
	j, s := openRolledJournal(t)
	b := j.current.Boundary
	index := b.Last + 1
	for i, body := range []string{"old", "new", ""} {
		prev := j.committed.decoded.image
		var entries []*raftpb.Entry
		term, commit := b.Term+uint64(i)+1, b.Commit
		if body != "" {
			entries = []*raftpb.Entry{testMVCCWALEntry(index, term, body)}
		} else {
			commit = index
		}
		require.NoError(t, s.Save(&raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(commit)}, entries))
		require.NotNil(t, j.committed.decoded)
		require.NotNil(t, prev.entries[b.Last])
		require.Same(t, prev.entries[b.Last], j.committed.decoded.image.entries[b.Last])
		full, log, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
		require.NoError(t, err)
		require.Equal(t, full, j.current.Boundary)
		require.Len(t, j.log, len(log))
		for k, e := range log {
			require.True(t, proto.Equal(e, j.log[k]))
		}
	}
}

func TestMVCCWALResumeSealedZeroTail(t *testing.T) {
	for _, size := range []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 4096} {
		t.Run(strconv.FormatInt(size, 10), func(t *testing.T) {
			j, s := openRolledJournal(t)
			before := j.current
			b := before.Boundary
			img := j.committed.decoded.image
			path, end := img.segmentPaths[1], img.segmentEnds[1]
			require.NoError(t, os.Truncate(path, end))
			require.NoError(t, os.Truncate(path, end+size))
			err := s.Save(&raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(b.Commit)}, nil)
			full, _, recoveryErr := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
			if size > 0 && size < 8 {
				require.ErrorIs(t, recoveryErr, io.ErrUnexpectedEOF)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.True(t, j.pending)
				require.Equal(t, before, j.current)
				return
			}
			require.NoError(t, err)
			require.NoError(t, recoveryErr)
			require.Equal(t, full, j.current.Boundary)
			require.NotNil(t, j.committed.decoded)
			require.NotNil(t, img.entries[b.Last])
			require.Same(t, img.entries[b.Last], j.committed.decoded.image.entries[b.Last])
		})
	}
}

func TestMVCCWALResumeRejectsSealedDamage(t *testing.T) {
	for _, kind := range []string{"changed", "short", "padding", "second-buffer"} {
		t.Run(kind, func(t *testing.T) {
			j, s := openRolledJournal(t)
			before := j.current
			b := before.Boundary
			img := j.committed.decoded.image
			path, end := img.segmentPaths[1], img.segmentEnds[1]
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			switch kind {
			case "changed":
				data[end/2] ^= 1
			case "short":
				data = data[:end-1]
			case "padding", "second-buffer":
				// A complete zero length followed by interior corruption.
				zeros := 8
				if kind == "second-buffer" {
					zeros = baselineCopyBufferBytes
				}
				data = append(data[:end], make([]byte, zeros)...)
				data = append(data, 1, 0)
			}
			require.NoError(t, os.WriteFile(path, data, 0600))
			err = s.Save(&raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(b.Commit)}, nil)
			require.Error(t, err)
			if kind == "padding" || kind == "second-buffer" {
				_, _, recoveryErr := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
				require.ErrorContains(t, recoveryErr, "nonzero data after WAL end")
				require.ErrorContains(t, err, "nonzero data after WAL end")
			}
			require.True(t, j.pending)
			require.Equal(t, before, j.current)
		})
	}
}

func TestMVCCWALResumeDoesNotRetrySealedVerification(t *testing.T) {
	j, s := openRolledJournal(t)
	before := j.current
	img := j.committed.decoded.image

	// Full decoding succeeds on disk. Only the cached boundary is invalid,
	// so falling back to full decoding would incorrectly confirm the Save.
	require.NoError(t, os.Truncate(img.segmentPaths[1], img.segmentEnds[1]))
	full, _, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
	require.NoError(t, err)
	require.Equal(t, before.Boundary, full)
	img.segmentEnds[1]++
	state := &raftpb.HardState{Term: proto.Uint64(before.Boundary.Term + 1), Commit: proto.Uint64(before.Boundary.Commit)}
	require.ErrorIs(t, s.Save(state, nil), io.ErrUnexpectedEOF)
	require.True(t, j.pending)
	require.Equal(t, before, j.current)
}

// Keep the record count high enough to expose decoder allocation costs.
func BenchmarkMVCCWALMultiSegmentResume(b *testing.B) {
	for _, mode := range []string{"full", "resume"} {
		b.Run(mode, func(b *testing.B) {
			old := wal.SegmentSizeBytes
			wal.SegmentSizeBytes = 32 << 20
			b.Cleanup(func() { wal.SegmentSizeBytes = old })
			const count = 130000
			history := make([]*raftpb.Entry, count)
			body := make([]byte, (42<<20)/count)
			for i := range history {
				history[i] = &raftpb.Entry{Term: proto.Uint64(1), Index: proto.Uint64(uint64(i) + 4), Data: body}
			}
			j, s := benchmarkMVCCWALSnapshot(b, 64, history...)
			s.mvccJournal = j
			before := j.current.Boundary
			require.NotEqual(b, before.FirstSegment, before.LastSegment)
			term := before.Term
			save := func() {
				term++
				if err := s.Save(&raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(before.Last)}, nil); err != nil {
					b.Fatal(err)
				}
			}
			save()
			var seconds float64
			j.observeReadback = func(v float64) { seconds += v }
			b.ReportAllocs()
			for b.Loop() {
				if mode == "full" {
					j.committed.decoded = nil
				}
				save()
			}
			b.ReportMetric(seconds*1000/float64(b.N), "ms/readback")
		})
	}
}
