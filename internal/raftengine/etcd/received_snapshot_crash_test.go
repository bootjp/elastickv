package etcd

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const receivedCrashExit = 42

// Capture the last durable prefix before a commit-only Save. Flush the native
// encoder with fsync disabled, then die inside the explicit Sync. The parent
// can restart against dirty pages or model their loss using that exact prefix.
type receivedCrashStorage struct {
	etcdstorage.Storage
	writer *wal.WAL
	t      *testing.T
	root   string
}

func (s receivedCrashStorage) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	s.t.Helper()
	require.Empty(s.t, entries)
	path := receivedTestSegment(s.t, s.root)
	prefix, err := os.ReadFile(path)
	require.NoError(s.t, err)
	require.NoError(s.t, os.WriteFile(filepath.Join(s.root, "test-durable-prefix"), prefix, 0600))
	s.writer.SetUnsafeNoFsync()
	return s.Storage.Save(hs, entries)
}

func (s receivedCrashStorage) Sync() error {
	require.NoError(s.t, s.Storage.Sync())
	os.Exit(receivedCrashExit)
	return nil
}

func receivedTestSegment(t *testing.T, root string) string {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(root, walDirName, "*.wal"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	return segments[0]
}

func TestReceivedInstallCommitOnlyCrash(t *testing.T) {
	smallReceivedWAL(t)
	if dir := os.Getenv("EKV_TEST_RECEIVED_CRASH_ROOT"); dir != "" {
		receivedCrashChild(t, dir, os.Getenv("EKV_TEST_RECEIVED_CRASH_PHASE"))
		t.Fatal("crash point was not reached")
	}
	for _, mode := range []string{"dirty-restart", "lost-commit"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			f.snapshot.Metadata.Term = proto.Uint64(1)
			previous, _, err := f.e.storage.InitialState()
			require.NoError(t, err)
			f.state = proto.CloneOf(previous)
			f.state.Commit = proto.Uint64(10)
			require.EqualValues(t, 1, f.state.GetTerm())
			f.stage(t)
			f.stop(t)
			crashReceivedProcess(t, f.cfg.DataDir, "commit")
			want := uint64(10)
			if mode == "lost-commit" {
				prefix, err := os.ReadFile(filepath.Join(f.cfg.DataDir, "test-durable-prefix"))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(receivedTestSegment(t, f.cfg.DataDir), prefix, 0600))
				want = 1
			} else {
				// Die again inside the first cold restore, after its WAL durability
				// barrier and before the marker, pending unlink or clean WAL close.
				crashReceivedProcess(t, f.cfg.DataDir, "cold")
				require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
			}
			for range 2 {
				f.cfg.StateMachine = &testStateMachine{}
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.NoError(t, err)
				require.Equal(t, want, p.CommitIndex())
				require.Equal(t, want, p.SnapshotIndex())
				require.Empty(t, p.selected.entries)
				f.cfg.ReceivedSnapshotOpen = p
				node, err := Open(t.Context(), f.cfg)
				require.NoError(t, err)
				require.Equal(t, want, node.AppliedIndex())
				require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
				require.NoError(t, node.Close())
			}
		})
	}
}

func crashReceivedProcess(t *testing.T, root, phase string) {
	t.Helper()
	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestReceivedInstallCommitOnlyCrash$")
	cmd.Env = []string{"EKV_TEST_RECEIVED_CRASH_ROOT=" + root, "EKV_TEST_RECEIVED_CRASH_PHASE=" + phase}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, receivedCrashExit, exit.ExitCode(), "%s", out)
}

func receivedCrashChild(t *testing.T, root, phase string) {
	t.Helper()
	if phase == "cold" {
		p, err := PrepareReceivedSnapshotOpen(OpenConfig{DataDir: root, NodeID: 1, LocalID: "1", LocalAddress: "127.0.0.1:7001"})
		require.NoError(t, err)
		require.True(t, p.Pending())
		image := &receivedMarkerFSM{have: 1}
		require.NoError(t, p.RestorePendingFSM(image))
		require.Equal(t, [][]byte{[]byte("received value")}, image.Applied())
		os.Exit(receivedCrashExit)
		return
	}
	require.Equal(t, "commit", phase)
	logger := zap.NewNop()
	snapDir := filepath.Join(root, snapDirName)
	d, err := readWALRestoreState(logger, filepath.Join(root, walDirName), snapDir)
	require.NoError(t, err)
	candidate := raftTestSnapshot(10, 1, []uint64{1, 2, 3}, receivedValuePayload(t))
	hs := proto.CloneOf(&d.hardState)
	hs.Commit = proto.Uint64(10)
	writer := receivedCrashStorage{etcdstorage.NewStorage(logger, d.w, snap.New(logger, snapDir)), d.w, t, root}
	require.NoError(t, saveReceivedCut(writer, root, &candidate, hs))
}
