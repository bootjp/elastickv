package etcd

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ownedSnapshotCloseProbe struct {
	raftengine.Snapshot
	calls atomic.Int32
	once  sync.Once
	err   error
}

func (p *ownedSnapshotCloseProbe) Close() error {
	p.calls.Add(1)
	p.once.Do(func() { p.err = p.Snapshot.Close() })
	return p.err
}

func TestStopSnapshotWorkerReleasesBufferedPebbleSnapshot(t *testing.T) {
	t.Parallel()
	for _, sst := range []bool{false, true} {
		t.Run(fmt.Sprintf("sst=%t", sst), func(t *testing.T) {
			t.Parallel()
			st, err := store.NewPebbleStore(t.TempDir(), store.WithSSTIngestSnapshots(sst))
			require.NoError(t, err)
			snapshot, err := st.Snapshot()
			require.NoError(t, err)
			probe := &ownedSnapshotCloseProbe{Snapshot: snapshot}
			e := &Engine{snapshotReqCh: make(chan snapshotRequest, 1), snapshotStopCh: make(chan struct{})}
			e.snapshotReqCh <- snapshotRequest{index: 1, snapshot: probe}
			require.NoError(t, e.stopSnapshotWorker())
			assert.EqualValues(t, 1, probe.calls.Load(), "accepted buffered capture must be closed before the store")
			assert.Empty(t, e.snapshotReqCh)
			if probe.calls.Load() == 0 {
				require.NoError(t, probe.Close())
			}
			require.NoError(t, st.Close(), "no Pebble snapshot pin may remain after worker shutdown")
		})
	}
}

var _ raftengine.Snapshot = (*ownedSnapshotCloseProbe)(nil)
