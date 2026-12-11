package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

func TestReceivedCleanupPreservesUncertainReferences(t *testing.T) {
	for _, state := range []string{"mismatch", "corrupt", "backup", "valid", "empty"} {
		t.Run(state, func(t *testing.T) {
			snapDir, fsmDir := t.TempDir(), t.TempDir()
			crc, path := writeFSMFileForTest(t, fsmDir, 5, []byte("recovery evidence"))
			name := "0000000000000002-000000000000000a.snap"
			switch state {
			case "mismatch":
				s := &raftpb.Snapshot{Metadata: testSnapshotMetadata(10, 2, []uint64{1}), Data: encodeSnapshotToken(5, crc)}
				require.NoError(t, etcdsnap.New(zap.NewNop(), snapDir).SaveSnap(s))
			case "corrupt":
				require.NoError(t, os.WriteFile(filepath.Join(snapDir, name), []byte("incomplete descriptor"), 0o600))
			case "backup":
				require.NoError(t, os.WriteFile(filepath.Join(snapDir, name+pipelineSnapshotBackupSuffix), []byte("pending normalization"), 0o600))
			case "valid":
				createTokenSnapFileWithTerm(t, snapDir, 2, 5, crc)
			case "empty":
			}
			require.NoError(t, cleanupStaleFSMSnaps(snapDir, fsmDir, true))
			if state == "empty" {
				require.NoFileExists(t, path)
				return
			}
			got, err := readFSMSnapshotPayload(path)
			require.NoError(t, err)
			require.Equal(t, "recovery evidence", string(got))
		})
	}
}

func TestReceivedCleanupBeforeMalformedColdOpen(t *testing.T) {
	e, client, _ := referenceDiskReceiver(t)
	prior := queueReferenceSnapshot(t, e, client, 5, "prior evidence")
	require.True(t, e.handleProtectedStep(prior))
	require.NoError(t, e.drainReady())
	bad := appliedIndexTestSnapshot(10, prior.message.GetSnapshot().GetData())
	require.NoError(t, e.persist.SaveSnap(&bad))
	hs := testHardState(2, 10)
	require.NoError(t, e.persist.Save(&hs, nil))
	require.NoError(t, closePersist(e.persist))
	e.persist = nil
	require.NoError(t, os.Remove(filepath.Join(e.dataDir, snapDirName, "0000000000000002-0000000000000005.snap")))
	_, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: &dummyFSM{}}, nil)
	require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
	got, err := readFSMSnapshotPayload(fsmSnapPath(e.fsmSnapDir, 5))
	require.NoError(t, err)
	require.Equal(t, "prior evidence", string(got))
}
