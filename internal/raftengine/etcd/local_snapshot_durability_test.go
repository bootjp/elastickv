package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	ownedCrashPhase = "ELASTICKV_TEST_OWNED_SNAPSHOT_CRASH"
	ownedCrashExit  = 77
	ownedCutIndex   = uint64(5) // bootstrap, leader no-op, then three PUTs
)

// The header has reached the real file writer. Stop before the owned snapshot
// serializes the pinned rows, so a later proposal can commit during WriteTo.
type ownedCrashWriter struct {
	io.Writer
	pause func()
}

func (w *ownedCrashWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if w.pause != nil && err == nil {
		w.pause()
		w.pause = nil
	}
	return n, err
}

type ownedCrashSnapshot struct {
	Snapshot
	pause func()
}

func (s *ownedCrashSnapshot) WriteTo(w io.Writer) (int64, error) {
	return s.Snapshot.WriteTo(&ownedCrashWriter{w, s.pause})
}

type ownedCrashMachine interface {
	pipelineNativeConfigurationStateMachine
	raftengine.ApplyEntryIdentityAware
	raftengine.OwnerSnapshotCapturer
}

type ownedCrashFSM struct {
	ownedCrashMachine
	pause func()
}

func (f *ownedCrashFSM) CaptureOwnerSnapshot() (Snapshot, error) {
	s, err := f.ownedCrashMachine.CaptureOwnerSnapshot()
	if err != nil {
		return nil, err
	}
	return &ownedCrashSnapshot{s, f.pause}, nil
}

func ownedCrashConfig(dir string, fsm StateMachine) OpenConfig {
	return OpenConfig{NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
		DataDir: dir, StateMachine: fsm}
}

func ownedCrashValue(ts uint64) []byte {
	// Each proposal rotates the child's small WAL. Distinct MVCC versions let
	// us check both the selected image and the retained tail after replay.
	return bytes.Repeat([]byte{byte(ts)}, 8192)
}

func ownedCrashPut(t *testing.T, e *Engine, ts uint64) uint64 {
	t.Helper()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: ts,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("history"), Value: ownedCrashValue(ts)}},
	}}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	result, err := e.Propose(ctx, payload)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Nil(t, result.Response, "the committed PUT must succeed")
	return result.CommitIndex
}

func TestOwnedSnapshotWALCrashRecovery(t *testing.T) {
	if phase := os.Getenv(ownedCrashPhase); phase != "" {
		runOwnedSnapshotCrash(t, phase)
		return
	}
	for _, mode := range []string{"sync", "nosync"} {
		for _, phase := range []string{"exporting", "save-error", "published"} {
			t.Run(mode+"/"+phase, func(t *testing.T) {
				t.Setenv("ELASTICKV_FSM_SYNC_MODE", mode)
				dir := t.TempDir()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOwnedSnapshotWALCrashRecovery$")
				cmd.Dir = dir
				cmd.Env = append(os.Environ(), ownedCrashPhase+"="+phase)
				out, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "%s", out)
				require.Equal(t, ownedCrashExit, exit.ExitCode(), "%s", out)
				require.NotContains(t, string(out), "WARNING: DATA RACE")
				verifyOwnedSnapshotRecovery(t, dir, phase)
			})
		}
	}
}

func runOwnedSnapshotCrash(t *testing.T, phase string) {
	t.Helper()
	// Process-private settings. Only the fatal SaveSnap branch shuts its
	// engine down. All branches leave the source Pebble store open at exit.
	wal.SegmentSizeBytes = 4096
	t.Setenv(snapshotEveryEnvVar, "4")
	t.Setenv(maxWALFilesEnvVar, "1")
	st, err := store.NewPebbleStore("source", store.WithSSTIngestSnapshots(true))
	require.NoError(t, err)
	label, ok := st.(interface{ FSMApplySyncModeLabel() string })
	require.True(t, ok)
	require.Equal(t, os.Getenv("ELASTICKV_FSM_SYNC_MODE"), label.FSMApplySyncModeLabel())
	clock := kv.NewHLC()
	clock.SetPhysicalCeiling(10)
	actual := kv.NewKvFSMWithHLC(st, clock)
	pause, writing, unblock := ownershipBarrier()
	machine, ok := actual.(ownedCrashMachine)
	require.True(t, ok)
	fsm := &ownedCrashFSM{machine, pause}
	cfg := ownedCrashConfig("raft", fsm)
	cfg.Bootstrap = true
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	clock.SetPhysicalCeiling(20)
	ownedCrashPut(t, e, 1)
	ownedCrashPut(t, e, 2)
	require.Equal(t, ownedCutIndex, ownedCrashPut(t, e, 3))
	testutil.Closed(t, writing, 10*time.Second, "owned WriteTo after header")
	clock.SetPhysicalCeiling(30)
	require.Equal(t, ownedCutIndex+1, ownedCrashPut(t, e, 4))

	walDir := filepath.Join(e.dataDir, walDirName)
	before := listWALFiles(t, walDir)
	require.Greater(t, len(before), 2)
	current, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshotIndex(current))
	switch phase {
	case "exporting":
		// Exit with the writer still blocked and the Pebble pin still live.
	case "save-error":
		// Make the native snapshotter's write fail at the new .snap path.
		// The old .snap and the new synced .fsm remain accessible.
		term, err := e.storage.Term(ownedCutIndex)
		require.NoError(t, err)
		path := filepath.Join(e.dataDir, snapDirName, fmt.Sprintf("%016x-%016x.snap", term, ownedCutIndex))
		require.NoError(t, os.Mkdir(path, 0o700))
		unblock()
		testutil.Closed(t, e.doneCh, 10*time.Second, "SaveSnap failure")
		var pathErr *os.PathError
		require.ErrorAs(t, e.Err(), &pathErr)
		require.Equal(t, path, pathErr.Path)
		require.FileExists(t, fsmSnapPath(e.fsmSnapDir, ownedCutIndex))
		require.Equal(t, before, listWALFiles(t, walDir))
		current, err = e.storage.Snapshot()
		require.NoError(t, err)
		require.Equal(t, uint64(1), snapshotIndex(current))
	case "published":
		unblock()
		// WriteTo already holds snapshotMu. Acquiring it waits through
		// SaveSnap, memory publication, WAL Release and segment purge.
		e.snapshotMu.Lock()
		current, err = e.storage.Snapshot()
		require.NoError(t, err)
		require.Equal(t, ownedCutIndex, snapshotIndex(current))
		require.Less(t, len(listWALFiles(t, walDir)), len(before), "must exercise real WAL reclamation")
		e.snapshotMu.Unlock()
	default:
		t.Fatalf("unexpected crash phase %q", phase)
	}
	os.Exit(ownedCrashExit)
}

func verifyOwnedSnapshotRecovery(t *testing.T, dir, phase string) {
	t.Helper()
	// Discard all source-Pebble state as a recovery oracle. In particular a
	// surviving NoSync memtable or OS page cache cannot satisfy this check.
	st, err := store.NewPebbleStore(filepath.Join(dir, "recovered"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	clock := kv.NewHLC()
	cfg := ownedCrashConfig(filepath.Join(dir, "raft"), kv.NewKvFSMWithHLC(st, clock))
	disk, err := openDiskState(cfg, nil)
	require.NoError(t, err)
	require.NoError(t, closePersist(disk.Persist))
	hs, _, err := disk.Storage.InitialState()
	require.NoError(t, err)
	require.Equal(t, ownedCutIndex+1, hs.GetCommit(), "persisted commit must cover the ACK")
	idx, ceiling := uint64(1), int64(10)
	term := uint64(1)
	if phase == "published" {
		idx, ceiling = ownedCutIndex, 20
		term, err = disk.Storage.Term(ownedCutIndex + 1) // same single-node leadership term
		require.NoError(t, err)
	}
	meta := disk.LocalSnap.GetMetadata()
	require.Equal(t, idx, meta.GetIndex())
	require.Equal(t, term, meta.GetTerm())
	require.NoError(t, meta.GetConfState().Equivalent(&raftpb.ConfState{Voters: []uint64{1}}))
	token, err := decodeSnapshotToken(disk.LocalSnap.GetData())
	require.NoError(t, err)
	require.Equal(t, idx, token.Index)
	require.Equal(t, ceiling, clock.PhysicalCeiling())
	epoch, err := kv.MigrationConfigurationIndex(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, uint64(1), epoch)
	version, err := store.GetVersionAt(t.Context(), st, []byte("history"), 4)
	if phase == "published" {
		require.NoError(t, err)
		require.EqualValues(t, 3, version.TS, "snapshot must contain the cut before the ACK")
		require.True(t, bytes.Equal(ownedCrashValue(3), version.Value), "corrupt value at snapshot cut")
		reader, ok := cfg.StateMachine.(raftengine.AppliedIndexReader)
		require.True(t, ok)
		applied, present, readErr := reader.LastAppliedIndex()
		require.NoError(t, readErr)
		require.True(t, present)
		require.Equal(t, idx, applied, "raw applied-index row must agree with the token")
	} else {
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
	// Re-enter native startup and let Raft deliver the committed WAL suffix.
	e, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	require.GreaterOrEqual(t, e.AppliedIndex(), ownedCutIndex+1)
	for ts := uint64(1); ts <= 4; ts++ {
		version, err = store.GetVersionAt(t.Context(), st, []byte("history"), ts)
		require.NoError(t, err)
		require.Equal(t, ts, version.TS)
		require.True(t, bytes.Equal(ownedCrashValue(ts), version.Value), "corrupt version at ts=%d", ts)
	}
	require.NoError(t, e.Close())
	verifyOwnedSnapshotExistingStoreRecovery(t, dir)
}

func verifyOwnedSnapshotExistingStoreRecovery(t *testing.T, dir string) {
	t.Helper()
	// Supplement the fresh-store oracle with the normal existing-store skip
	// path. Process exit retains OS cache; CrashClone tests cover lost NoSync
	// bytes separately at the source durability fence.
	st, err := store.NewPebbleStore(filepath.Join(dir, "source"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	e, err := Open(t.Context(), ownedCrashConfig(filepath.Join(dir, "raft"), kv.NewKvFSMWithHLC(st, kv.NewHLC())))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	require.GreaterOrEqual(t, e.AppliedIndex(), ownedCutIndex+1)
	for ts := uint64(1); ts <= 4; ts++ {
		version, err := store.GetVersionAt(t.Context(), st, []byte("history"), ts)
		require.NoError(t, err)
		require.Equal(t, ts, version.TS)
		require.True(t, bytes.Equal(ownedCrashValue(ts), version.Value), "corrupt existing-store version at ts=%d", ts)
	}
}

type partialOwnedSnapshot struct{ Snapshot }

func (s partialOwnedSnapshot) WriteTo(w io.Writer) (int64, error) {
	// Force an actual temp-file prefix past the production bufio buffer.
	n, err := w.Write(make([]byte, fsmWriteBufSize+1))
	return int64(n), errors.Join(err, io.ErrUnexpectedEOF)
}

func TestOwnedSnapshotFailureBeforeRelease(t *testing.T) {
	for _, phase := range []string{"partial", "close", "save"} {
		t.Run(phase, func(t *testing.T) {
			f := newOwnershipFixture(t, true)
			e := f.e
			req, err := e.captureLocalSnapshotRequest(e.applied)
			require.NoError(t, err)
			failure := errors.New("injected " + phase)
			if phase == "partial" {
				f.fsm.probe.Snapshot = partialOwnedSnapshot{f.fsm.probe.Snapshot}
				failure = io.ErrUnexpectedEOF
			}
			if phase == "close" {
				f.fsm.probe.closeErr = failure
			}
			saveCalls := 0
			e.persist = &snapshotPhaseCallbackStorage{Storage: e.persist,
				beforeSave: func(*raftpb.Snapshot) error {
					saveCalls++
					require.EqualValues(t, 1, f.fsm.probe.closes.Load())
					require.Equal(t, "save", phase, "publication after failed export or Close")
					return failure
				},
				beforeRelease: func(*raftpb.Snapshot) error {
					t.Fatal("WAL Release before successful publication")
					return nil
				},
			}
			walDir := snapshotDiskPurgeFixture(t, e)
			require.ErrorIs(t, e.persistLocalSnapshot(req), failure)
			if phase == "save" {
				require.Equal(t, 1, saveCalls)
			} else {
				require.Zero(t, saveCalls)
			}
			require.EqualValues(t, 1, f.fsm.probe.closes.Load())
			snapshotPhaseRequireMemoryState(t, e.storage, configPhaseBaseIndex, 1, configPhaseIndex)
			require.Len(t, listWALFiles(t, walDir), 2, "failed snapshot purged WAL")
			if phase == "partial" {
				require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, req.index))
			}
		})
	}
}
