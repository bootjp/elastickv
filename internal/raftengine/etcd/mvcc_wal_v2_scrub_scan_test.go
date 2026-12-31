package etcd

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2PinnedScrubAllowsLaterSaves(t *testing.T) {
	for _, cut := range []bool{false, true} {
		name := "append"
		if cut {
			name = "cut"
		}
		t.Run(name, func(t *testing.T) {
			journal, storage := openObservedJournal(t)
			t.Cleanup(func() { require.NoError(t, storage.Close()) })
			pin, err := pinMVCCWALV2(t.Context(), journal)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pin.close()) })

			before := pin.receipt
			if cut {
				originalSize := wal.SegmentSizeBytes
				wal.SegmentSizeBytes = before.Boundary.LastRecordEnd
				t.Cleanup(func() { wal.SegmentSizeBytes = originalSize })
			}
			state := &raftpb.HardState{
				Term: proto.Uint64(before.Boundary.Term + 1), Commit: proto.Uint64(before.Boundary.Commit),
			}
			require.NoError(t, storage.Save(state, nil))
			current := journal.current
			require.Greater(t, current.Sequence, before.Sequence)
			require.Equal(t, cut, current.Boundary.LastSegment != before.Boundary.LastSegment)
			require.NoError(t, pin.scan(t.Context(), math.MaxInt64))
			require.NoError(t, pin.scanActiveTail(storage))
			require.Equal(t, !cut, pin.paddingVerified)
			require.NoError(t, pin.checkLocked(journal))
			require.Equal(t, current, journal.current)
		})
	}
}

func TestMVCCWALV2PinnedScrubChecksPaddingAfterAppend(t *testing.T) {
	j, s := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	before := j.current.Boundary
	path := filepath.Join(j.dir, walDirName, before.LastSegment)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	for _, spot := range []string{"live end", "last byte", "before reverse chunk", "after reverse chunk"} {
		t.Run(spot, func(t *testing.T) {
			pin, err := pinMVCCWALV2(t.Context(), j)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pin.close()) })
			require.NoError(t, pin.scan(t.Context(), math.MaxInt64))

			old := j.current.Boundary
			require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(old.Last+1, old.Term, "append")}))
			live := j.current.Boundary
			require.Equal(t, old.LastSegment, live.LastSegment)
			require.Greater(t, live.LastRecordEnd, old.LastRecordEnd)
			end := pin.active().info.Size()
			spots := map[string]int64{
				"live end": live.LastRecordEnd, "last byte": end - 1,
				"before reverse chunk": end - baselineCopyBufferBytes - 1,
				"after reverse chunk":  end - baselineCopyBufferBytes,
			}
			offset := spots[spot]
			require.GreaterOrEqual(t, offset, live.LastRecordEnd)
			_, err = file.WriteAt([]byte{1}, offset)
			require.NoError(t, err)
			defer func() {
				_, restoreErr := file.WriteAt([]byte{0}, offset)
				require.NoError(t, restoreErr)
			}()
			require.ErrorContains(t, pin.scanActiveTail(s), "nonzero data after WAL end")
			require.False(t, pin.paddingVerified)
		})
	}
}

func TestMVCCWALV2PinnedScrubDoesNotCreditNewPadding(t *testing.T) {
	j, s := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	pin, err := pinMVCCWALV2(t.Context(), j)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pin.close()) })
	require.NoError(t, pin.scan(t.Context(), math.MaxInt64))
	require.NoError(t, pin.scanActiveTail(s))
	require.True(t, pin.paddingVerified)

	before := j.current.Boundary
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(before.Last+1, before.Term, "append")}))
	require.Equal(t, before.LastSegment, j.current.Boundary.LastSegment)
	active := pin.active()
	require.NoError(t, os.Truncate(filepath.Join(j.dir, walDirName, active.name), active.info.Size()+4096))
	require.NoError(t, pin.checkLocked(j))
	require.False(t, pin.paddingVerified)
}

func TestMVCCWALV2PinnedScrubRechecksLiveTailLength(t *testing.T) {
	for _, remaining := range []int64{-1, 0, 1, 7, 8} {
		t.Run(fmt.Sprint(remaining), func(t *testing.T) {
			j, s := openObservedJournal(t)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			pin, err := pinMVCCWALV2(t.Context(), j)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pin.close()) })
			require.NoError(t, pin.scan(t.Context(), math.MaxInt64))
			require.NoError(t, pin.scanActiveTail(s))
			require.True(t, pin.paddingVerified)

			before := j.current.Boundary
			require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(before.Last+1, before.Term, "append")}))
			live := j.current.Boundary
			require.Equal(t, before.LastSegment, live.LastSegment)
			path := filepath.Join(j.dir, walDirName, live.LastSegment)
			require.NoError(t, os.Truncate(path, live.LastRecordEnd+remaining))
			err = pin.checkLocked(j)
			if remaining < 0 || remaining > 0 && remaining < mvccWALFrameHeader {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				return
			}
			require.NoError(t, err)
			require.True(t, pin.paddingVerified)
		})
	}
}

func TestMVCCWALV2PinnedScrubCancelsWhileWriterLocked(t *testing.T) {
	j, s := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	pin, err := pinMVCCWALV2(t.Context(), j)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pin.close()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, pin.scan(ctx, math.MaxInt64))

	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(chan error, 1)
	go func() { result <- pin.scanActiveTail(s) }()
	select {
	case err := <-result:
		t.Fatalf("scan returned before cancellation: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("canceled scan is waiting for the writer lock")
	}
	require.False(t, pin.paddingVerified)
}

func TestMVCCWALV2PinnedScrubDetectsPayloadAndTailDamage(t *testing.T) {
	for name, paddingOffset := range map[string]int64{
		"prefix": 0, "quiescent padding": mvccWALFrameHeader, "third padding block": (128 << 10) + 23,
	} {
		dirtyTail := paddingOffset > 0
		t.Run(name, func(t *testing.T) {
			journal, storage := openObservedJournal(t)
			t.Cleanup(func() { require.NoError(t, storage.Close()) })
			boundary := journal.current.Boundary
			offset := int64(8)
			if dirtyTail {
				offset = boundary.LastRecordEnd + paddingOffset
			}
			path := filepath.Join(journal.dir, walDirName, boundary.LastSegment)
			file, err := os.OpenFile(path, os.O_RDWR, 0)
			require.NoError(t, err)
			var data [1]byte
			_, err = file.ReadAt(data[:], offset)
			require.NoError(t, err)
			data[0] ^= 1
			_, err = file.WriteAt(data[:], offset)
			require.NoError(t, err)
			require.NoError(t, file.Close())

			pin, err := pinMVCCWALV2(t.Context(), journal)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pin.close()) })
			err = pin.scan(t.Context(), math.MaxInt64)
			if dirtyTail {
				require.NoError(t, err)
				require.ErrorContains(t, pin.scanActiveTail(storage), "nonzero data after WAL end")
			} else {
				require.ErrorContains(t, err, "digest differs")
			}
		})
	}
}

func TestMVCCWALV2PinnedScrubRejectsChangedIdentity(t *testing.T) {
	journal, storage := openObservedJournal(t)
	require.NoError(t, storage.Close())
	pin, err := pinMVCCWALV2(t.Context(), journal)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pin.close()) })
	require.NoError(t, pin.scan(t.Context(), math.MaxInt64))

	path := filepath.Join(journal.dir, walDirName, pin.active().name)
	bytes, err := os.ReadFile(path)
	require.NoError(t, err)
	replacement := filepath.Join(t.TempDir(), "replacement.wal")
	require.NoError(t, os.WriteFile(replacement, bytes, 0o600))
	require.NoError(t, os.Rename(replacement, path))
	require.ErrorContains(t, pin.checkLocked(journal), "file identity changed")
}

func TestMVCCWALV2PinnedScrubRejectsCancellationAndUnpublishedReceipt(t *testing.T) {
	journal, storage := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	pin, err := pinMVCCWALV2(t.Context(), journal)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pin.close()) })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, pin.scan(ctx, 1), context.Canceled)
	require.Error(t, pin.checkLocked(journal))

	disk := journal.current
	disk.Tag[0] ^= 1
	require.NoError(t, writeMVCCWALJournalRecord(journal.dir, mvccWALCommitFile, disk))
	_, err = pinMVCCWALV2(t.Context(), journal)
	require.ErrorContains(t, err, "on-disk WAL receipt differs")
}

func TestMVCCWALV2PinnedScrubVerifiesSealedPadding(t *testing.T) {
	journal, storage := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	before := journal.current.Boundary
	originalSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = before.LastRecordEnd
	t.Cleanup(func() { wal.SegmentSizeBytes = originalSize })
	state := &raftpb.HardState{
		Term: proto.Uint64(before.Term + 1), Commit: proto.Uint64(before.Commit),
	}
	require.NoError(t, storage.Save(state, nil))
	require.NotEqual(t, before.LastSegment, journal.current.Boundary.LastSegment)

	path := filepath.Join(journal.dir, walDirName, before.LastSegment)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	// A legacy sealed file can retain preallocation beyond its last frame.
	_, err = file.Write(make([]byte, mvccWALFrameHeader+1))
	require.NoError(t, err)
	clean, err := pinMVCCWALV2(t.Context(), journal)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, clean.close()) })
	require.NoError(t, clean.scan(t.Context(), math.MaxInt64))
	require.NoError(t, clean.scanActiveTail(storage))
	require.True(t, clean.paddingVerified)
	require.NoError(t, clean.checkLocked(journal))

	_, err = file.Write([]byte{1})
	require.NoError(t, err)
	dirty, err := pinMVCCWALV2(t.Context(), journal)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dirty.close()) })
	require.ErrorContains(t, dirty.scan(t.Context(), math.MaxInt64), "nonzero data after sealed WAL end")
}

func TestMVCCWALV2PinnedScrubTailLengthMatchesRecovery(t *testing.T) {
	j, s := openObservedJournal(t)
	require.NoError(t, s.Close())
	b := j.current.Boundary
	file := filepath.Join(j.dir, walDirName, b.LastSegment)
	for _, n := range []int64{0, 1, 7, 8, 9} {
		require.NoError(t, os.Truncate(file, b.LastRecordEnd+n))
		pin, err := pinMVCCWALV2(t.Context(), j)
		if n == 1 || n == 7 {
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Error(t, j.loadCurrentWAL(t.Context()))
			continue
		}
		require.NoError(t, err)
		require.NoError(t, pin.scan(t.Context(), math.MaxInt64))
		require.NoError(t, pin.scanActiveTail(s))
		require.NoError(t, pin.checkLocked(j))
		require.NoError(t, pin.close())
		require.NoError(t, j.loadCurrentWAL(t.Context()))
	}
}
