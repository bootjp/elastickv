package etcd

import (
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	restartCrashDir = "ELASTICKV_TEST_HEADER_CRASH_DIR"
	restartCrashCut = "ELASTICKV_TEST_HEADER_CRASH_CUT"
)

// The store includes the lease at 2, but the committed write at 3 is
// still only in the WAL. The old and new snapshots must both recover it.
func seedRestartHeaderCrash(t *testing.T, dir string) {
	t.Helper()
	st, clock, cfg := openSnapshotCrashStore(t, dir)
	require.NoError(t, st.PutAt(t.Context(), []byte("seed"), make([]byte, 8192), 1, 0))
	cfg.Bootstrap = true
	cfg.GroupID = 7
	clock.SetPhysicalCeiling(restartTestCeiling)
	prepared, err := prepareOpenState(cfg)
	require.NoError(t, err)
	lease := binary.BigEndian.AppendUint64([]byte{0x02}, restartTestCeiling+1)
	write, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 10,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte("tail")}},
	}}})
	require.NoError(t, err)
	entries := []raftpb.Entry{
		testEntry(2, 1, encodeProposalEnvelope(2, lease)),
		testEntry(3, 1, encodeProposalEnvelope(3, write)),
	}
	hard := &raftpb.HardState{Term: uint64Ptr(1), Commit: uint64Ptr(3)}
	require.NoError(t, prepared.disk.Persist.Save(hard, entryPointers(entries)))
	require.NoError(t, prepared.disk.Persist.Sync())
	require.NoError(t, prepared.disk.Persist.Close())
	require.NoError(t, testutil.RequireType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(2))
	require.NoError(t, st.Close())
}

func TestRestartHeaderCrashRecovery(t *testing.T) {
	for _, cut := range []string{"during-record", "before-wal", "after-wal"} {
		t.Run(cut, func(t *testing.T) {
			dir := t.TempDir()
			seedRestartHeaderCrash(t, dir)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRestartHeaderCrashChild$")
			cmd.Env = append(os.Environ(), restartCrashDir+"="+dir, restartCrashCut+"="+cut)
			out, err := cmd.CombinedOutput()
			var stopped *exec.ExitError
			require.ErrorAs(t, err, &stopped, "%s", out)
			require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, stopped.Sys()).Signal(), "%s", out)
			want := uint64(1)
			if cut == "after-wal" {
				want = 2
			}
			checkRestartHeaderCrash(t, dir, want)
		})
	}
}

func checkRestartHeaderCrash(t *testing.T, dir string, want uint64) {
	t.Helper()
	st, clock, cfg := openSnapshotCrashStore(t, dir)
	defer st.Close()
	cfg.GroupID = 7
	engine, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer engine.Close()
	require.Eventually(t, func() bool { return engine.AppliedIndex() >= 3 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, restartTestCeiling+1, clock.PhysicalCeiling())
	got, err := st.GetAt(t.Context(), []byte("key"), 10)
	require.NoError(t, err)
	require.Equal(t, "tail", string(got))
	selected, err := engine.storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, want, selected.GetMetadata().GetIndex())
	key, err := restartKey(cfg.GroupID, selected)
	require.NoError(t, err)
	dir = filepath.Join(dir, fsmSnapDirName)
	stages, err := filepath.Glob(filepath.Join(dir, restartHeaderFile+".tmp-*"))
	require.NoError(t, err)
	require.Empty(t, stages)
	checkRestartBytes(t, key, dir, restartCheckHeader, true)
}

func TestRestartHeaderCrashChild(t *testing.T) {
	dir := os.Getenv(restartCrashDir)
	if dir == "" {
		t.Skip("subprocess fixture")
	}
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	st, clock, cfg := openSnapshotCrashStore(t, dir)
	defer st.Close()
	clock.SetPhysicalCeiling(restartTestCeiling + 1)
	handle, err := cfg.StateMachine.Snapshot()
	require.NoError(t, err)
	capture := restartCapture{Snapshot: handle}
	crc, err := writeFSMSnapshotFile(&capture, fsmDir, 2)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	selected := raftTestSnapshot(2, 1, []uint64{1}, encodeSnapshotToken(2, crc))
	cut := os.Getenv(restartCrashCut)
	if cut == "during-record" {
		require.NoError(t, replaceFile(filepath.Join(fsmDir, restartHeaderFile), func(w io.Writer) error {
			_, err := w.Write([]byte("partial"))
			require.NoError(t, err)
			stopSnapshotCrashProcess()
			return nil
		}))
	}
	capture.publish(fsmDir, 7, &selected)
	if cut == "after-wal" {
		snapDir := filepath.Join(dir, snapDirName)
		logger := zap.NewNop()
		state, err := readWALRestoreState(logger, filepath.Join(dir, walDirName), snapDir)
		require.NoError(t, err)
		persist := newNativeRaftStorage(logger, state.w, snapDir)
		require.NoError(t, persist.SaveSnap(&selected))
		require.NoError(t, persist.Sync())
	}
	stopSnapshotCrashProcess()
}
