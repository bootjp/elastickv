package etcd

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type restartByteCounter struct {
	io.ReaderAt
	total int64
}

func (r *restartByteCounter) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	r.total += int64(n)
	return n, err
}

// BenchmarkFSMRestart2GiB reopens Pebble and the Raft disk state for each
// iteration. It does not evict the OS page cache. Count logical .fsm bytes
// separately through the same verifier, without timing the instrumentation.
func BenchmarkFSMRestart2GiB(b *testing.B) {
	if testing.Short() {
		b.Skip("requires a 2 GiB snapshot")
	}
	dir, db := b.TempDir(), b.TempDir()
	st, err := store.NewPebbleStore(db)
	require.NoError(b, err)
	value := make([]byte, 1<<20)
	for i := range 2048 {
		require.NoError(b, st.PutAt(b.Context(), []byte(strconv.Itoa(i)), value, 10, 0))
	}
	writer, ok := st.(raftengine.AppliedIndexWriter)
	require.True(b, ok)
	require.NoError(b, writer.SetDurableAppliedIndex(1))
	cfg := OpenConfig{DataDir: dir, GroupID: 7, Bootstrap: true, StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC())}
	disk, err := openDiskState(cfg, []Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}})
	require.NoError(b, err)
	require.NoError(b, disk.Persist.Close())
	require.NoError(b, st.Close())
	key, err := restartKey(cfg.GroupID, &disk.LocalSnap)
	require.NoError(b, err)
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	file, err := os.Open(fsmSnapPath(fsmDir, 1))
	require.NoError(b, err)
	defer file.Close()
	info, err := file.Stat()
	require.NoError(b, err)
	require.Greater(b, info.Size(), int64(2<<30))

	for _, mode := range []string{"cached", "missing"} {
		b.Run(mode, func(b *testing.B) {
			counter := &restartByteCounter{ReaderAt: file}
			var raftOpen time.Duration
			for b.Loop() {
				// Each open refreshes a missing record. Leave it in place
				// for the next iteration, including a new -count run.
				b.StopTimer()
				if mode == "missing" {
					require.NoError(b, os.Remove(filepath.Join(fsmDir, restartHeaderFile)))
				}
				if counter.total == 0 {
					_, err := key.verify(counter, info.Size(), fsmDir, restartCheckHeader)
					require.NoError(b, err)
				}
				b.StartTimer()
				current, err := store.NewPebbleStore(db)
				require.NoError(b, err)
				fsm := kv.NewKvFSMWithHLC(current, kv.NewHLC())
				start := time.Now()
				disk, err := openDiskState(OpenConfig{DataDir: dir, GroupID: cfg.GroupID, StateMachine: fsm}, nil)
				require.NoError(b, err)
				raftOpen += time.Since(start)
				b.StopTimer()
				require.Equal(b, uint64(1), disk.EffectiveApplied)
				require.NoError(b, disk.Persist.Close())
				require.NoError(b, current.Close())
				b.StartTimer()
			}
			b.ReportMetric(float64(counter.total), "fsm-B/op")
			b.ReportMetric(float64(raftOpen.Nanoseconds())/float64(b.N), "raft-open-ns/op")
		})
	}
}
