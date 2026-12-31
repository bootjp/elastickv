package etcd

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2SegmentObserverMatchesIndependentScan(t *testing.T) {
	originalSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 4 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = originalSize })

	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "wal")
	w, err := wal.Create(zap.NewNop(), dir, []byte("metadata"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })

	before := v2TestPhysicalBoundary(t, dir)
	cursor, err := scanMVCCWALV2(ctx, dir, before)
	require.NoError(t, err)
	initial := v2TestDigest(t, cursor)
	before.Physical = initial
	marshal := proto.MarshalOptions{Deterministic: true}
	for index := uint64(1); index <= 4; index++ {
		size := 32
		if index == 2 || index == 4 {
			size = 2 << 20 // Force a native rollover.
		}
		entry := &raftpb.Entry{Index: &index, Term: new(uint64(1)), Data: make([]byte, size)}
		state := &raftpb.HardState{}
		if index == 1 {
			state = &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1))}
		}
		p := mvccWALPreparation{After: before.logical()}
		p.After.Last = index
		require.NoError(t, p.After.projectHardState(state))
		if !raftHardStateEmpty(state) {
			p.State, err = marshal.Marshal(state)
			require.NoError(t, err)
		}
		raw, err := marshal.Marshal(entry)
		require.NoError(t, err)
		p.Entries = [][]byte{raw}
		observer, err := cursor.observeSave(before, p)
		require.NoError(t, err)

		require.NoError(t, w.Save(state, []*raftpb.Entry{entry}))
		require.NoError(t, w.Sync())
		observed := v2TestPhysicalBoundary(t, dir)
		v2TestReplayFrames(t, dir, before, observed, observer.observe)
		after, next, err := observer.finish()
		require.NoError(t, err)
		require.Equal(t, observed.LastRecordEnd, after.LastRecordEnd)
		require.Equal(t, observed.LastSegment, after.LastSegment)
		if index == 2 || index == 4 {
			require.NotEqual(t, before.LastSegment, after.LastSegment)
		}
		full, err := scanMVCCWALV2(ctx, dir, observed)
		require.NoError(t, err)
		require.Equal(t, v2TestDigest(t, full), after.Physical)
		require.Equal(t, full.hardState(), next.hardState())
		require.Equal(t, uint64(1), next.hardState().GetVote())
		require.Error(t, observer.observe(after.LastSegment, after.LastRecordEnd, 0, nil, nil))

		cursor, before = next, after
	}
	require.NotEqual(t, initial, v2TestDigest(t, cursor))
}

func TestMVCCWALV2ObserverRejectsIncompleteAndMalformedOutput(t *testing.T) {
	originalSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 4 << 10
	t.Cleanup(func() { wal.SegmentSizeBytes = originalSize })
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "wal")
	w, err := wal.Create(zap.NewNop(), dir, []byte("metadata"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })

	before := v2TestPhysicalBoundary(t, dir)
	cursor, err := scanMVCCWALV2(ctx, dir, before)
	require.NoError(t, err)
	originalDigest := v2TestDigest(t, cursor)
	before.Physical = originalDigest
	entry := &raftpb.Entry{Index: new(uint64(1)), Term: new(uint64(1)), Data: make([]byte, 2<<20)}
	state := &raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}
	rawEntry, err := proto.Marshal(entry)
	require.NoError(t, err)
	rawState, err := proto.Marshal(state)
	require.NoError(t, err)
	p := mvccWALPreparation{After: before.logical(), Entries: [][]byte{rawEntry}, State: rawState}
	p.After.Last = 1
	require.NoError(t, p.After.projectHardState(state))
	require.NoError(t, w.Save(state, []*raftpb.Entry{entry}))
	require.NoError(t, w.Sync())
	current := v2TestPhysicalBoundary(t, dir)
	require.NotEqual(t, before.LastSegment, current.LastSegment)

	for _, test := range []struct {
		name   string
		count  int
		mutate func(*v2TestFrame)
	}{
		{name: "missing cut HardState", count: 4},
		{name: "noncontiguous frame", count: 1, mutate: func(f *v2TestFrame) { f.offset++ }},
		{name: "partial frame", count: 1, mutate: func(f *v2TestFrame) { f.bytes = f.bytes[:len(f.bytes)-1] }},
		{name: "mismatched payload", count: 1, mutate: func(f *v2TestFrame) { f.payload = nil }},
		{name: "wrong cut identity", count: 3, mutate: func(f *v2TestFrame) { f.segment = "0000000000000001-0000000000000003.wal" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			observer, err := cursor.observeSave(before, p)
			require.NoError(t, err)
			var ordinal int
			v2TestReplayFrames(t, dir, before, current, func(segment string, offset, typ int64, payload, frame []byte) error {
				ordinal++
				if ordinal > test.count {
					return nil
				}
				event := v2TestFrame{segment: segment, offset: offset, typ: typ, payload: payload, bytes: frame}
				if ordinal == test.count && test.mutate != nil {
					test.mutate(&event)
					require.Error(t, observer.observe(event.segment, event.offset, event.typ, event.payload, event.bytes))
					return nil
				}
				return observer.observe(event.segment, event.offset, event.typ, event.payload, event.bytes)
			})
			_, _, err = observer.finish()
			require.Error(t, err)
			require.Equal(t, originalDigest, v2TestDigest(t, cursor))
		})
	}

	wrongDigest := current
	wrongDigest.Physical[0] ^= 1
	_, err = scanMVCCWALV2(ctx, dir, wrongDigest)
	require.ErrorContains(t, err, "changed since the v1 inspection")
	file, err := os.OpenFile(filepath.Join(dir, current.LastSegment), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte{1}, current.LastRecordEnd+8)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	_, err = scanMVCCWALV2(ctx, dir, current)
	require.ErrorContains(t, err, "nonzero data after WAL end")
}

type v2TestFrame struct {
	segment string
	offset  int64
	typ     int64
	payload []byte
	bytes   []byte
}

func v2TestDigest(t *testing.T, cursor *mvccWALV2Cursor) [32]byte {
	t.Helper()
	d, err := cursor.physical()
	require.NoError(t, err)
	return d
}

func v2TestPhysicalBoundary(t *testing.T, dir string) mvccWALRecoveryBoundary {
	t.Helper()
	image, err := readActiveMVCCWAL(dir, "")
	require.NoError(t, err)
	boundary := mvccWALRecoveryBoundary{
		FirstSegment: filepath.Base(image.segmentPaths[0]), LastSegment: image.lastSegment,
		LastRecordEnd: image.lastRecordEnd, Physical: [32]byte(image.segmentWitness.Sum(nil)),
		Last: image.lastIndex(),
	}
	if raftHardStateEmpty(image.hardState) {
		boundary.HardStateDigest, err = digestMVCCWALHardState(image.hardState)
		require.NoError(t, err)
	} else {
		require.NoError(t, boundary.projectHardState(image.hardState))
	}
	return boundary
}

func v2TestReplayFrames(t *testing.T, dir string, before, after mvccWALRecoveryBoundary, observe func(string, int64, int64, []byte, []byte) error) {
	t.Helper()
	image, err := readActiveMVCCWAL(dir, "")
	require.NoError(t, err)
	for index, path := range image.segmentPaths {
		name := filepath.Base(path)
		if name < before.LastSegment || name > after.LastSegment {
			continue
		}
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		offset := int64(0)
		if name == before.LastSegment {
			offset = before.LastRecordEnd
		}
		for offset < image.segmentEnds[index] {
			size, padding, err := mvccWALV2FrameSize(data[offset : offset+mvccWALFrameHeader])
			require.NoError(t, err)
			end := offset + mvccWALFrameHeader + size + padding
			record, err := mvccWALV2DecodeFrame(data[offset+mvccWALFrameHeader:end], size)
			require.NoError(t, err)
			require.NoError(t, observe(name, offset, record.GetType(), record.Data, data[offset:end]))
			offset = end
		}
	}
}
