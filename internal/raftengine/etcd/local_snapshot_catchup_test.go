package etcd

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestOwnedCatchUpSnapshotCancelledBeforeExport(t *testing.T) {
	f := newOwnershipFixture(t, false)
	e := f.e
	req, err := e.captureLocalSnapshotRequest(e.applied)
	require.NoError(t, err)
	req.forNewMember = true
	leadership, cancel := context.WithCancel(t.Context())
	req.leadership = leadership
	cancel()

	require.NoError(t, e.persistLocalSnapshot(req))
	require.NoError(t, e.stopSnapshotWorker())
	require.Zero(t, f.fsm.probe.writes.Load())
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, req.index))
}

func TestOwnedCatchUpSnapshotWorkerFailures(t *testing.T) {
	for _, phase := range []string{"write", "cancel-during-write", "write-and-close", "rename"} {
		t.Run(phase, func(t *testing.T) {
			f := newOwnershipFixture(t, false)
			e := f.e
			req, err := e.captureLocalSnapshotRequest(e.applied)
			require.NoError(t, err)
			req.forNewMember = true
			e.startSnapshotWorker()
			t.Cleanup(func() { _ = e.stopSnapshotWorker() })
			switch phase {
			case "rename":
				// Install the obstruction after pre-write orphan cleanup.
				f.fsm.probe.beforeWrite = func() {
					f.fsm.probe.writeErr = os.Mkdir(fsmSnapPath(e.fsmSnapDir, req.index), 0o700)
				}
			case "cancel-during-write":
				f.fsm.probe.beforeWrite = e.snapshotCancel
			default:
				f.fsm.probe.writeErr = errors.New("injected payload write failure")
			}
			if phase == "write-and-close" {
				f.fsm.probe.closeErr = errors.New("injected source close failure")
			}
			require.NoError(t, e.enqueueSnapshotRequest(req))
			result := testutil.Recv(t, e.snapshotResCh, time.Second, "catch-up export")
			ownerErr := e.handleSnapshotResult(result)
			shutdownErr := e.stopSnapshotWorker()
			switch phase {
			case "write", "cancel-during-write":
				require.True(t, errors.Is(result.err, errCatchUpSnapshotWrite))
				require.NoError(t, ownerErr)
				require.False(t, e.snapshotRetryAt.IsZero())
				require.NoError(t, shutdownErr)
			case "write-and-close":
				requireCatchUpSnapshotErrors(t, []error{ownerErr, shutdownErr}, f.fsm.probe.writeErr, f.fsm.probe.closeErr)
			case "rename":
				for _, err := range []error{ownerErr, shutdownErr} {
					var linkErr *os.LinkError
					require.ErrorAs(t, err, &linkErr)
					require.Contains(t, []string{"rename", "renameat"}, linkErr.Op)
					require.Equal(t, filepath.Base(fsmSnapPath(e.fsmSnapDir, req.index)), filepath.Base(linkErr.New))
				}
			}
			require.EqualValues(t, 1, f.fsm.probe.closes.Load())
			snapshotPhaseRequireMemoryState(t, e.storage, configPhaseBaseIndex, 1, configPhaseIndex)
		})
	}
}

func requireCatchUpSnapshotErrors(t *testing.T, results []error, writeErr, closeErr error) {
	t.Helper()
	for _, err := range results {
		require.ErrorIs(t, err, writeErr)
		require.ErrorIs(t, err, closeErr)
	}
}
