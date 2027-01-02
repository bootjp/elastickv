package etcd

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Include both journal records, all syncs and publication. Compare a single
// committed append on the same initial history, outside recovery/checkpoints.
func BenchmarkMVCCWALV2Save(b *testing.B) {
	if !mvccWALV2Supported() {
		b.Skip("requires the native WAL writer -overlay")
	}
	for _, history := range []string{"base", "42MiB", "42MiB-cut"} {
		b.Run(history, func(b *testing.B) { benchmarkMVCCWALV2Save(b, history) })
	}
}

func benchmarkMVCCWALV2Save(b *testing.B, history string) {
	var entries []*raftpb.Entry
	if history != "base" {
		entries = benchmarkMVCCWALHistory()
	}
	if history == "42MiB-cut" {
		original := wal.SegmentSizeBytes
		wal.SegmentSizeBytes = 32 << 20
		b.Cleanup(func() { wal.SegmentSizeBytes = original })
	}
	for _, mode := range []string{"v1", "v2-readback", "v2-observed"} {
		b.Run(mode, func(b *testing.B) {
			j, storage := benchmarkMVCCWALSnapshot(b, 64, entries...)
			require.Equal(b, history == "42MiB-cut", j.current.Boundary.FirstSegment != j.current.Boundary.LastSegment)
			require.NoError(b, storage.Close())
			storage.Storage = nil // fixture cleanup must not close the old writer again
			if mode != "v1" {
				j.experimentalV2 = true
				j.verifyEverySave = mode == "v2-readback"
				require.NoError(b, j.transitionV2(b.Context()))
			}
			storage = openMVCCWALTestStorage(b, j)
			reads := 0
			j.observeReadback = func(float64) { reads++ }
			payload := strings.Repeat("x", 4096)
			term := j.current.Boundary.Term
			index := j.current.Boundary.Last
			b.ReportAllocs()
			for b.Loop() {
				index++
				hs := &raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(index)}
				if err := storage.Save(hs, []*raftpb.Entry{testMVCCWALEntry(index, term, payload)}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(reads)/float64(b.N), "readbacks/op")
			require.NoError(b, storage.Close())
			require.NoError(b, j.recover(b.Context(), nil))
			require.Equal(b, index, j.current.Boundary.Commit)
		})
	}
}
