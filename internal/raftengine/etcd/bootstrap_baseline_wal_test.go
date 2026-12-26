package etcd

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestBaselineWALReplayReplacesOnlyRetainedSuffix(t *testing.T) {
	image := newBaselineWALImage()
	sequence := sha256.New()
	expected := make(map[uint64]*raftpb.Entry)
	expectedDigests := make(map[uint64][sha256.Size]byte)

	steps := []struct {
		index uint64
		term  uint64
		want  []uint64
	}{
		{10, 1, []uint64{10}},
		{15, 1, []uint64{10, 15}},
		{30, 1, []uint64{10, 15, 30}},
		{20, 2, []uint64{10, 15, 20}},
		{15, 3, []uint64{10, 15}},
		{5, 4, []uint64{5}},
		{6, 4, []uint64{5, 6}},
		{1 << 60, 4, []uint64{5, 6, 1 << 60}},
		{7, 5, []uint64{5, 6, 7}},
		{7, 6, []uint64{5, 6, 7}},
	}
	for _, step := range steps {
		payload := fmt.Appendf(nil, "%d:%d", step.term, step.index)
		incoming := &raftpb.Entry{
			Type: raftpb.EntryNormal.Enum(), Index: proto.Uint64(step.index), Term: proto.Uint64(step.term),
			Data: payload,
		}
		encoded, err := proto.Marshal(incoming)
		require.NoError(t, err)
		require.NoError(t, image.consumeEntry(encoded))

		for index := range expected {
			if index >= step.index {
				delete(expected, index)
				delete(expectedDigests, index)
			}
		}
		expected[step.index] = &raftpb.Entry{Type: incoming.Type, Index: incoming.Index, Term: incoming.Term}
		digest := sha256.Sum256(payload)
		expectedDigests[step.index] = digest
		frame := baselineAppendUint64(nil, step.index)
		frame = append(frame, baselineNormalKind)
		frame = append(frame, digest[:]...)
		frame = baselineAppendUint64(frame, 0)
		_, _ = sequence.Write(frame)

		require.Equal(t, step.want, image.entryIndexes)
		require.Len(t, image.entries, len(expected))
		require.Len(t, image.entryDigests, len(expected))
		for index, entry := range expected {
			require.True(t, proto.Equal(entry, image.entries[index]))
			require.Equal(t, expectedDigests[index], [sha256.Size]byte(image.entryDigests[index]))
		}
		require.Equal(t, sequence.Sum(nil), image.entrySequence.Sum(nil))
		require.Equal(t, step.index, image.lastIndex())
	}
}

func BenchmarkBaselineWALReplayAppend(b *testing.B) {
	for _, size := range []int{10000, 100000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			records := make([][]byte, size)
			for i := range records {
				entry := &raftpb.Entry{
					Type: raftpb.EntryNormal.Enum(), Index: proto.Uint64(uint64(i + 1)),
					Term: proto.Uint64(1), Data: []byte("payload"),
				}
				var err error
				records[i], err = proto.Marshal(entry)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				image := newBaselineWALImage()
				for _, record := range records {
					if err := image.consumeEntry(record); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
