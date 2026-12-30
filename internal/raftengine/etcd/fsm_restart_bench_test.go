package etcd

import (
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

type restartOpenObserver struct {
	recordingObs
	total int64
}

func (o *restartOpenObserver) SnapshotHeaderBytesRead(n int64) {
	o.total += n
}

type restartFixture struct {
	db, dir, fsmDir string
	size            int64
}

func newRestartFixture(t testing.TB, sizeMiB int) restartFixture {
	t.Helper()
	dir, db := t.TempDir(), t.TempDir()
	st, err := store.NewPebbleStore(db)
	require.NoError(t, err)
	value := make([]byte, 1<<20)
	for i := range sizeMiB {
		require.NoError(t, st.PutAt(t.Context(), []byte(strconv.Itoa(i)), value, 10, 0))
	}
	writer, ok := st.(raftengine.AppliedIndexWriter)
	require.True(t, ok)
	require.NoError(t, writer.SetDurableAppliedIndex(1))
	cfg := OpenConfig{DataDir: dir, GroupID: 7, Bootstrap: true, StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC())}
	disk, err := openDiskState(cfg, []Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001"}})
	require.NoError(t, err)
	require.NoError(t, disk.Persist.Close())
	require.NoError(t, st.Close())
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	info, err := os.Stat(fsmSnapPath(fsmDir, 1))
	require.NoError(t, err)
	require.Greater(t, info.Size(), int64(sizeMiB)<<20)
	return restartFixture{db: db, dir: dir, fsmDir: fsmDir, size: info.Size()}
}

func (f restartFixture) open(t testing.TB, observer *restartOpenObserver) (time.Duration, func()) {
	t.Helper()
	current, err := store.NewPebbleStore(f.db)
	require.NoError(t, err)
	fsm := kv.NewKvFSMWithHLC(current, kv.NewHLC())
	cfg := OpenConfig{DataDir: f.dir, GroupID: 7, StateMachine: fsm, ColdStartObserver: observer}
	start := time.Now()
	disk, err := openDiskState(cfg, nil)
	elapsed := time.Since(start)
	require.NoError(t, err)
	return elapsed, func() {
		require.Equal(t, uint64(1), disk.EffectiveApplied)
		require.NoError(t, disk.Persist.Close())
		require.NoError(t, current.Close())
	}
}

func TestFSMRestartMeasuredReads(t *testing.T) {
	t.Parallel()
	f := newRestartFixture(t, 2)
	observer := &restartOpenObserver{}
	var want int64
	for i, missing := range []bool{false, false, true, false, true} {
		if missing {
			require.NoError(t, os.Remove(filepath.Join(f.fsmDir, restartHeaderFile)))
			want += f.size
		} else {
			want += restartPrefixLimit + fsmFooterSize
		}
		_, closeState := f.open(t, observer)
		closeState()
		require.Len(t, observer.skipped, i+1)
		require.Equal(t, want, observer.total)
	}
}

// BenchmarkFSMRestart2GiB reopens Pebble and Raft on every iteration
// without evicting the OS page cache. Measure the logical .fsm reads
// performed by the skip path during those same opens.
func BenchmarkFSMRestart2GiB(b *testing.B) {
	if testing.Short() {
		b.Skip("requires a 2 GiB snapshot")
	}
	f := newRestartFixture(b, 2048)
	for _, mode := range []string{"cached", "missing"} {
		b.Run(mode, func(b *testing.B) {
			observer := &restartOpenObserver{}
			var raftOpen time.Duration
			for b.Loop() {
				b.StopTimer()
				if mode == "missing" {
					require.NoError(b, os.Remove(filepath.Join(f.fsmDir, restartHeaderFile)))
				}
				b.StartTimer()
				elapsed, closeState := f.open(b, observer)
				raftOpen += elapsed
				b.StopTimer()
				closeState()
				b.StartTimer()
			}
			require.Len(b, observer.skipped, b.N)
			require.Positive(b, observer.total)
			b.ReportMetric(float64(observer.total)/float64(b.N), "fsm-B/op")
			b.ReportMetric(float64(raftOpen.Nanoseconds())/float64(b.N), "raft-open-ns/op")
		})
	}
}
