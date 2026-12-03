package etcd

import (
	"errors"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestSnapshotShutdownRetainsPersistenceErrors(t *testing.T) {
	for _, phase := range []string{"export", "save", "buffered"} {
		t.Run(phase, func(t *testing.T) {
			f := newOwnershipFixture(t, false)
			e := f.e
			failure := errors.New("injected snapshot persistence failure")
			pause, entered, release := ownershipBarrier()
			t.Cleanup(release)
			if phase == "export" {
				f.fsm.probe.writeErr = failure
				f.fsm.probe.beforeClose = pause
				e.snapshotResCh = nil
			} else {
				e.persist = &snapshotPhaseCallbackStorage{Storage: e.persist,
					beforeSave: func(*raftpb.Snapshot) error {
						if phase == "save" {
							pause()
						}
						return failure
					},
				}
				if phase == "save" {
					e.snapshotResCh = nil
				}
			}
			e.startSnapshotWorker()
			t.Cleanup(func() {
				release()
				_ = e.stopSnapshotWorker()
			})
			require.NoError(t, e.maybePersistLocalSnapshot())
			if phase == "buffered" {
				require.Eventually(t, func() bool { return len(e.snapshotResCh) == 1 }, 10*time.Second, time.Millisecond)
			} else {
				testutil.Closed(t, entered, 10*time.Second, "active snapshot persistence")
			}
			// A normal-close sentinel must not hide an independent I/O failure.
			e.runErr = errClosed
			e.closeCh, e.doneCh = make(chan struct{}), make(chan struct{})
			go func() {
				<-e.closeCh
				e.shutdown()
				close(e.doneCh)
			}()
			closed := make(chan error, 1)
			go func() { closed <- e.Close() }()
			testutil.Closed(t, e.snapshotStopCh, 10*time.Second, "shutdown joins worker")
			release()
			require.ErrorIs(t, testutil.Recv(t, closed, 10*time.Second, "shutdown result"), failure)
			require.ErrorIs(t, e.Err(), failure)
			require.ErrorIs(t, e.Close(), failure)
			require.EqualValues(t, 1, f.fsm.probe.closes.Load())
		})
	}
}
