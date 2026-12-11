package etcd

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// Run on a remote disk with space for source, spool and sibling. Set
// EKV_RECEIVED_WAL_ENTRIES to 10000, 50000 or 100000; a 100000 x 65536
// profile needs over 18 GiB before filesystem overhead. Set
// EKV_RECEIVED_WAL_PAYLOAD_BYTES for a fixed-count payload-size sweep.
// Fixture generation completes before heap sampling and timing start.
// Owner callback latency needs the Phase 2 owner integration.
func TestReceivedWALScale(t *testing.T) {
	count := 512
	if value := os.Getenv("EKV_RECEIVED_WAL_ENTRIES"); value != "" {
		n, err := strconv.Atoi(value)
		require.NoError(t, err)
		require.Contains(t, []int{10000, 50000, 100000}, n)
		count = n
	}
	payloadBytes := 64 << 10
	if value := os.Getenv("EKV_RECEIVED_WAL_PAYLOAD_BYTES"); value != "" {
		n, err := strconv.Atoi(value)
		require.NoError(t, err)
		require.Positive(t, n)
		require.Less(t, n, receivedMaxFrame-128)
		payloadBytes = n
	}
	for _, divergent := range []bool{false, true} {
		t.Run(fmt.Sprintf("divergent_%t", divergent), func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, walDirName)
			writeReceivedScaleWAL(t, dir, count, payloadBytes, divergent)
			candidate := uint64(count)
			stop := sampleReceivedHeap()
			defer stop()
			start := time.Now()
			img, err := inspectReceivedWAL(root, dir, candidate, true)
			require.NoError(t, err)
			defer img.spool.close()
			scan := time.Since(start)
			require.Equal(t, divergent, img.replace)
			payloadSpool := img.spool.dataEnd
			var build, retire time.Duration
			if divergent {
				r := &receivedRecord{Sibling: "sibling", After: receivedCut{Index: candidate}}
				start = time.Now()
				w, err := r.seedSibling(root, img)
				require.NoError(t, err)
				require.NoError(t, w.Close())
				build = time.Since(start)
				require.NoError(t, img.spool.close())
				start = time.Now()
				displaced, err := inspectReceivedWAL(root, dir, candidate, false)
				require.NoError(t, err)
				require.Equal(t, img.header.entrySequence.Sum(nil), displaced.header.entrySequence.Sum(nil))
				require.NoError(t, displaced.spool.close())
				retire = time.Since(start)
			}
			peak := stop()
			t.Logf("entries=%d payload_bytes=%d payload_spool_bytes=%d push=%d pop=%d scan=%s scan_MiB_per_s=%.1f sibling=%s displaced=%s peak_incremental_HeapAlloc_bytes=%d", count, payloadBytes, payloadSpool, img.header.entryCount, int64(img.header.entryCount)-img.spool.depth, scan, float64(count*payloadBytes)/(1<<20)/scan.Seconds(), build, retire, peak)
			require.LessOrEqual(t, peak, uint64(64<<20))
		})
	}
}

// Reuse one synthetic payload, and only retain a bounded writer batch.
// An additional entry above S followed by a shorter uncommitted overwrite
// exercises reconstruction even though no effective entry exceeds S.
func writeReceivedScaleWAL(t *testing.T, dir string, count, size int, divergent bool) {
	t.Helper()
	w, err := wal.Create(zap.NewNop(), dir, []byte("synthetic-scale"))
	require.NoError(t, err)
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i)
	}
	for first := 1; first <= count; {
		const batchSize = 16
		last := min(first+batchSize-1, count)
		entries := nativeReceivedEntries(uint64(first), uint64(last), 1)
		for _, e := range entries {
			e.Data = payload
		}
		require.NoError(t, w.Save(nil, entries))
		first = last + 1
	}
	if divergent {
		require.NoError(t, w.Save(nil, nativeReceivedEntries(uint64(count+1), uint64(count+1), 1)))
		es := nativeReceivedEntries(uint64(count), uint64(count), 2)
		es[0].Data = payload
		require.NoError(t, w.Save(nil, es))
	}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(uint64(count - 1))}, nil))
	require.NoError(t, w.Close())
}

// Sample allocated heap, including garbage awaiting collection. Do not
// force collections during inspection or use cumulative allocation bytes.
func sampleReceivedHeap() func() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	base := m.HeapAlloc
	done := make(chan struct{})
	result := make(chan uint64, 1)
	go func() {
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		peak := base
		for {
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc)
			select {
			case <-done:
				result <- peak - base
				return
			case <-tick.C:
			}
		}
	}()
	return sync.OnceValue(func() uint64 {
		close(done)
		return <-result
	})
}
