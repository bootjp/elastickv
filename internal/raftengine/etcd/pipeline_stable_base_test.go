package etcd

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestPipelineStableBaseRange(t *testing.T) {
	ms := etcdraft.NewMemoryStorage()
	e := &Engine{storage: ms}
	empty, err := e.pipelineStableBase()
	require.NoError(t, err)
	require.Empty(t, empty)
	entries := []*raftpb.Entry{ledgerEntry(1, 1, "a"), ledgerEntry(2, 1, "bb"), ledgerEntry(3, 1, "ccc"), ledgerEntry(4, 1, "dddd")}
	require.NoError(t, ms.Append(entries))
	require.NoError(t, ms.Compact(1))
	_, err = ms.Entries(1, 3, math.MaxUint64)
	require.ErrorIs(t, err, etcdraft.ErrCompacted)
	all, err := e.pipelineStableBase()
	require.NoError(t, err)
	require.Len(t, all, 3)
	for i, entry := range all {
		require.Same(t, entries[i+1], entry)
	}
	middle, err := ms.Entries(3, 5, math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, middle, 2)
	require.Equal(t, 2, cap(middle))
	require.Same(t, &all[1], &middle[0])
	require.Same(t, entries[2], middle[0])
	require.Same(t, entries[3], middle[1])

	total := uint64(proto.Size(entries[1]) + proto.Size(entries[2]))
	for _, tc := range []struct {
		limit uint64
		want  int
	}{
		{total - 1, 1}, {total, 2}, {0, 1}, {uint64(proto.Size(entries[1])), 1}, {1 << 32, 2}, {math.MaxUint64 - 1, 2}, {math.MaxUint64, 2},
	} {
		part, err := ms.Entries(2, 4, tc.limit)
		require.NoError(t, err)
		require.Len(t, part, tc.want)
		require.Equal(t, len(part), cap(part))
		require.Same(t, &all[0], &part[0])
		part = append(part, entries[0])
		require.Same(t, entries[0], part[len(part)-1])
		require.Same(t, entries[tc.want+1], all[tc.want])
	}
}

func BenchmarkPipelineStableBase(b *testing.B) {
	for _, n := range []int{1000, 20000, 74000, 150000} {
		b.Run(fmt.Sprintf("entries_%d", n), func(b *testing.B) {
			ms := etcdraft.NewMemoryStorage()
			entries := make([]*raftpb.Entry, n)
			for i := range entries {
				entries[i] = ledgerEntry(uint64(i+1), 1, "retained entry")
			}
			require.NoError(b, ms.Append(entries))
			e := &Engine{storage: ms}
			b.ReportAllocs()
			for b.Loop() {
				stable, err := e.pipelineStableBase()
				if err != nil || len(stable) != n {
					b.Fatalf("stable base length %d, err %v", len(stable), err)
				}
			}
		})
	}
}
