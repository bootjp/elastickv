package etcd

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotCrashIndex   = 100
	snapshotCrashCeiling = 1 << 50
)

type snapshotCrashWAL struct {
	etcdstorage.Storage
	phase string
}

func (s snapshotCrashWAL) SaveSnap(snap *raftpb.Snapshot) error {
	if err := s.Storage.SaveSnap(snap); err != nil {
		return err
	}
	if s.phase == "wal-marker-before-hard-state" {
		stopSnapshotCrashProcess()
	}
	return nil
}

type snapshotCrashFSM struct {
	StateMachine
	restorer raftengine.IndexedSnapshotCommitRestorer
	phase    string
}

func (f snapshotCrashFSM) RestoreWithRaftSnapshotCommit(r io.Reader, commit func() error) error {
	return f.RestoreWithRaftSnapshotCommitAt(r, 0, commit)
}

func (f snapshotCrashFSM) RestoreWithRaftSnapshotCommitAt(r io.Reader, index uint64, commit func() error) error {
	err := f.restorer.RestoreWithRaftSnapshotCommitAt(r, index, func() error {
		if err := commit(); err != nil {
			return err
		}
		if f.phase == "synced-wal-before-fsm-swap" || f.phase == "forward-first-rename-before-candidate" {
			stopSnapshotCrashProcess()
		}
		return nil
	})
	// The FSM index is durable in the swapped DB, while the engine has
	// yet to publish its applied position.
	if err == nil && f.phase == "fsm-swap-before-applied-index" {
		stopSnapshotCrashProcess()
	}
	return err
}

func stopSnapshotCrashProcess() {
	if os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT") == "cut" {
		fmt.Fprintln(os.Stdout, "ELASTICKV_CUT_NOW")
	} else if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		panic(err)
	}
	for {
		time.Sleep(time.Second)
	}
}

func TestReceivedSnapshotRecoversAfterProcessCrash(t *testing.T) {
	for _, phase := range []string{"wal-marker-before-hard-state", "synced-wal-before-fsm-swap", "forward-first-rename-before-candidate", "fsm-swap-before-applied-index"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			oldIndex := seedSnapshotCrashFixture(t, dir)

			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReceivedSnapshotCrashChild$")
			cmd.Env = append(os.Environ(), "ELASTICKV_TEST_SNAPSHOT_CRASH_DIR="+dir, "ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE="+phase)
			out, err := cmd.CombinedOutput()
			var stopped *exec.ExitError
			require.ErrorAs(t, err, &stopped, "%s", out)
			require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, stopped.Sys()).Signal(), "%s", out)
			if phase == "forward-first-rename-before-candidate" {
				fsmDir := filepath.Join(dir, "fsm.db")
				require.NoError(t, os.Rename(fsmDir, fsmDir+"-restore-backup-forward-power-cut"))
				require.NoError(t, syncDir(dir))
			}

			for range 2 {
				checkSnapshotCrashRestart(t, dir, oldIndex, phase != "wal-marker-before-hard-state")
			}
		})
	}
}

// The external controller must power off the test machine on ELASTICKV_CUT_NOW.
// Use a local filesystem on the test machine and keep it across the reboot.
func TestReceivedSnapshotPowerCut(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	phase := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE")
	switch os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT") {
	case "cut":
		require.NotEmpty(t, dir)
		require.NotEmpty(t, phase)
		seedSnapshotCrashFixture(t, dir)
		TestReceivedSnapshotCrashChild(t)
	case "verify":
		require.NotEmpty(t, dir)
		require.NotEmpty(t, phase)
		checkSnapshotCrashRestart(t, dir, 1, phase != "wal-marker-before-hard-state")
	default:
		t.Skip("requires a disposable VM and external power controller")
	}
}

// Cut the guest after injecting a torn HardState record in a regular WAL
// update, then verify the restart retains the last readable commit boundary.
func TestWALUpdatePowerCut(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	switch os.Getenv("ELASTICKV_TEST_SNAPSHOT_POWER_CUT") {
	case "cut":
		require.NotEmpty(t, dir)
		seedWALInDir(t, dir, [][]byte{[]byte("one"), []byte("two")})
		interruptWALCommit(t, dir)
		stopSnapshotCrashProcess()
	case "verify":
		require.NotEmpty(t, dir)
		state, err := readWALRestoreState(zap.NewNop(), filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName))
		require.NoError(t, err)
		defer func() { require.NoError(t, state.w.Close()) }()
		require.GreaterOrEqual(t, len(state.entries), 3)
		prior := &state.entries[len(state.entries)-2]
		_, value, ok := decodeProposalEnvelope(prior.GetData())
		require.True(t, ok)
		require.Equal(t, "two", string(value))
		require.Equal(t, prior.GetIndex(), state.hardState.GetCommit())
		pending := &state.entries[len(state.entries)-1]
		require.Equal(t, prior.GetIndex()+1, pending.GetIndex())
		require.Equal(t, "unconfirmed", string(pending.GetData()))
	default:
		t.Skip("requires a disposable VM and external power controller")
	}
}

func seedSnapshotCrashFixture(t *testing.T, dir string) uint64 {
	t.Helper()
	st, _, cfg := openSnapshotCrashStore(t, dir)
	cfg.Bootstrap = true
	engine, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	result := writeSnapshotCrashValue(t, engine, "old", 1)
	require.NoError(t, engine.Close())
	require.NoError(t, st.Close())
	writeSnapshotCrashSource(t, dir)
	return result.CommitIndex
}

func writeSnapshotCrashSource(t *testing.T, dir string) {
	t.Helper()
	st, clock, cfg := openSnapshotCrashStore(t, t.TempDir())
	defer func() { require.NoError(t, st.Close()) }()
	require.NoError(t, st.PutAt(t.Context(), []byte("key"), []byte("new"), 2, 0))
	clock.SetPhysicalCeiling(snapshotCrashCeiling)
	snapshot, err := cfg.StateMachine.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	file, err := os.Create(filepath.Join(dir, "test-snapshot"))
	require.NoError(t, err)
	_, err = snapshot.WriteTo(file)
	require.NoError(t, err)
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	require.NoError(t, syncDir(dir))
}

func TestReceivedSnapshotCrashChild(t *testing.T) {
	dir := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_DIR")
	if dir == "" {
		t.Skip("requires the parent crash test")
	}
	phase := os.Getenv("ELASTICKV_TEST_SNAPSHOT_CRASH_PHASE")
	_, _, cfg := openSnapshotCrashStore(t, dir)
	peer := Peer{NodeID: cfg.NodeID, ID: cfg.LocalID, Address: cfg.LocalAddress}
	disk, err := openDiskState(cfg, []Peer{peer})
	require.NoError(t, err)
	snapshot, err := os.ReadFile(filepath.Join(dir, "test-snapshot"))
	require.NoError(t, err)
	fsmSnapDir := filepath.Join(dir, fsmSnapDirName)
	crc, err := writeFSMSnapshotFile(&recoveryProofSnapshot{data: snapshot}, fsmSnapDir, snapshotCrashIndex)
	require.NoError(t, err)
	restorer, ok := cfg.StateMachine.(raftengine.IndexedSnapshotCommitRestorer)
	require.True(t, ok)
	engine := &Engine{
		nodeID: cfg.NodeID, localID: cfg.LocalID, localAddress: cfg.LocalAddress,
		dataDir: dir, fsmSnapDir: fsmSnapDir,
		peers: map[uint64]Peer{cfg.NodeID: peer}, storage: disk.Storage,
		fsm:     snapshotCrashFSM{StateMachine: cfg.StateMachine, restorer: restorer, phase: phase},
		persist: snapshotCrashWAL{Storage: disk.Persist, phase: phase},
	}
	ready := etcdraft.Ready{
		HardState: &raftpb.HardState{Term: uint64Ptr(3), Commit: uint64Ptr(snapshotCrashIndex)},
		Snapshot: &raftpb.Snapshot{Data: encodeSnapshotToken(snapshotCrashIndex, crc), Metadata: &raftpb.SnapshotMetadata{
			Index: uint64Ptr(snapshotCrashIndex), Term: uint64Ptr(3), ConfState: &raftpb.ConfState{Voters: []uint64{cfg.NodeID}},
		}},
	}
	require.NoError(t, engine.persistReady(ready))
	t.Fatalf("crash point %q was not reached", phase)
}

func openSnapshotCrashStore(t *testing.T, dir string) (store.MVCCStore, *kv.HLC, OpenConfig) {
	t.Helper()
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	clock := kv.NewHLC()
	return st, clock, OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001", DataDir: dir,
		StateMachine: kv.NewKvFSMWithHLC(st, clock)}
}

func writeSnapshotCrashValue(t *testing.T, engine *Engine, value string, timestamp uint64) *raftengine.ProposalResult {
	t.Helper()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: timestamp,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("key"), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	result, err := engine.Propose(t.Context(), payload)
	require.NoError(t, err)
	return result
}

func checkSnapshotCrashRestart(t *testing.T, dir string, oldIndex uint64, useSnapshot bool) {
	t.Helper()
	st, clock, cfg := openSnapshotCrashStore(t, dir)
	defer func() { require.NoError(t, st.Close()) }()
	engine, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, engine.Close())
		wal, err := readBaselineWAL(filepath.Join(dir, walDirName))
		require.NoError(t, err)
		commit := wal.hardState.GetCommit()
		if useSnapshot {
			require.GreaterOrEqual(t, commit, uint64(snapshotCrashIndex))
			marker := latestCommittedSnapshot(wal.snapshots, commit)
			require.EqualValues(t, snapshotCrashIndex, marker.GetIndex())
			require.EqualValues(t, 3, marker.GetTerm())
		} else {
			require.GreaterOrEqual(t, commit, oldIndex)
			require.Less(t, commit, uint64(snapshotCrashIndex))
			for _, marker := range wal.snapshots {
				require.Less(t, marker.GetIndex(), uint64(snapshotCrashIndex))
			}
		}
	}()
	value, err := st.GetAt(t.Context(), []byte("key"), 2)
	require.NoError(t, err)
	index, present, err := testutil.RequireType[raftengine.AppliedIndexReader](t, cfg.StateMachine).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	if useSnapshot {
		require.Equal(t, "new", string(value))
		require.GreaterOrEqual(t, index, uint64(snapshotCrashIndex))
		require.EqualValues(t, snapshotCrashCeiling, clock.PhysicalCeiling())
	} else {
		require.NoFileExists(t, filepath.Join(dir, snapDirName, fmt.Sprintf("%016x-%016x.snap", 3, snapshotCrashIndex)))
		// Rollback may retain the FSM payload alongside its quarantined descriptor.
		require.Zero(t, clock.PhysicalCeiling())
		require.Less(t, engine.AppliedIndex(), uint64(snapshotCrashIndex))
		require.Equal(t, "old", string(value))
		require.GreaterOrEqual(t, index, oldIndex)
		require.Less(t, index, uint64(snapshotCrashIndex))
	}
	require.LessOrEqual(t, index, engine.AppliedIndex())
}
