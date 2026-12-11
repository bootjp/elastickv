package etcd

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func ordinaryCrashConfig(root string) OpenConfig {
	return OpenConfig{DataDir: filepath.Join(root, "raft"), NodeID: 1, LocalID: "1",
		LocalAddress: "127.0.0.1:7001", TickInterval: time.Hour}
}

func checkOrdinaryRows(t *testing.T, st store.MVCCStore, fsm pipelineNativeConfigurationStateMachine, want uint64) {
	t.Helper()
	marker, present, err := fsm.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, want, marker)
	for ts, value := range map[uint64]string{1: "old", 10: "received", 11: "tail"} {
		v, err := store.GetVersionAt(t.Context(), st, []byte("history"), ts)
		require.NoError(t, err)
		if ts > want {
			require.Equal(t, want, v.TS)
			require.Equal(t, "received", string(v.Value))
		} else {
			require.Equal(t, ts, v.TS)
			require.Equal(t, value, string(v.Value))
		}
	}
}

func killOrdinaryOwner(t *testing.T) {
	t.Helper()
	self, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, self.Kill())
	select {}
}

func runOrdinaryCrashChild(t *testing.T, root, phase string) {
	t.Helper()
	bin, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestCommitOnlyOrdinaryTwoCrash$")
	cmd.Env = []string{"EKV_ORDINARY_CRASH_ROOT=" + root, "EKV_ORDINARY_CRASH_PHASE=" + phase, "TMPDIR=" + root}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok, "unexpected child exit status %T", exit.Sys())
	require.Equal(t, syscall.SIGKILL, status.Signal(), "%s", out)
}

func requireOrdinaryAppendAck(t *testing.T, e *Engine, index uint64) {
	t.Helper()
	q := e.peerDispatchers[2].normal
	require.Len(t, q, 1)
	reply := <-q
	require.Equal(t, raftpb.MsgAppResp, reply.msg.GetType())
	require.False(t, reply.msg.GetReject())
	require.Equal(t, index, reply.msg.GetIndex())
	require.NoError(t, reply.Close())
}

func crashOrdinaryLiveTurn(t *testing.T, root string, afterApply bool) {
	t.Helper()
	cfg := ordinaryCrashConfig(root)
	st, fsm := openReceivedPebble(t, filepath.Join(root, "pebble"), false)
	e := identityElectionEngine(t, 1)
	cfg.StateMachine, cfg.Bootstrap = fsm, true
	cfg.Peers = []Peer{e.peers[1], e.peers[2], e.peers[3]}
	e.fsm, e.localID, e.localAddress = fsm, cfg.LocalID, cfg.LocalAddress
	e.dataDir, e.fsmSnapDir = cfg.DataDir, filepath.Join(cfg.DataDir, fsmSnapDirName)
	e.recoveredIdentity, e.raftCutoverIndex = nil, orInertCutover(nil)
	prepared, lease, err := prepareBaselineOwnedOpen(cfg)
	require.NoError(t, err)
	defer lease.Close()
	e.storage, e.persist = prepared.disk.Storage, prepared.disk.Persist
	e.rawNode = mustRawNode(t, e.storage, 1)
	payload := receivedPebblePayload(t, false, 10)
	crc, _ := writeFSMFileForTest(t, e.fsmSnapDir, 10, payload)
	s := raftTestSnapshot(10, 2, []uint64{1, 2, 3}, encodeSnapshotToken(10, crc))
	e.handleStep(raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(2), Snapshot: &s})
	require.NoError(t, e.Err())
	requireOrdinaryAppendAck(t, e, 10)
	require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
	entry := nativeReceivedEntries(11, 11, 2)[0]
	data, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 11,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("history"), Value: []byte("tail")}}}}})
	require.NoError(t, err)
	entry.Data = encodeProposalEnvelope(0, data)
	require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 10, 2, 10, entry)))
	require.NoError(t, e.drainReady())
	requireOrdinaryAppendAck(t, e, 11)
	checkOrdinaryRows(t, st, fsm, 10)
	if !afterApply {
		// Reopen just the WAL writer so the test can disable its fsync and
		// independently flush the real native encoder to the kernel cache.
		require.NoError(t, e.persist.Close())
		logger := zap.NewNop()
		snapDir := filepath.Join(e.dataDir, snapDirName)
		d, err := readWALRestoreState(logger, filepath.Join(e.dataDir, walDirName), snapDir)
		require.NoError(t, err)
		require.EqualValues(t, 10, d.hardState.GetCommit())
		require.Len(t, d.entries, 1)
		writer := etcdstorage.NewStorage(logger, d.w, etcdsnap.New(logger, snapDir))
		capture := receivedCrashStorage{writer, d.w, t, e.dataDir}
		e.persist = &commitTestStorage{capture, func() error {
			require.NoError(t, writer.Sync()) // encoder flush only; capture.Save disabled fsync
			checkOrdinaryRows(t, st, fsm, 10)
			require.Empty(t, e.peerDispatchers[2].normal)
			killOrdinaryOwner(t)
			return nil
		}}
	}
	require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 11, 2, 11)))
	require.NoError(t, e.drainReady())
	require.True(t, afterApply, "commit was applied without entering Sync")
	requireOrdinaryAppendAck(t, e, 11)
	checkOrdinaryRows(t, st, fsm, 11)
	killOrdinaryOwner(t)
}

func crashOrdinaryRestart(t *testing.T, root string, beforeSync bool) {
	t.Helper()
	cfg := ordinaryCrashConfig(root)
	st, fsm := openReceivedPebble(t, filepath.Join(root, "pebble"), false)
	cfg.StateMachine = fsm
	checkOrdinaryRows(t, st, fsm, 10)
	guard, err := baselineLockDirectory(cfg.DataDir)
	require.NoError(t, err)
	segment := receivedTestSegment(t, cfg.DataDir)
	var stabilized bool
	p, err := preparePinnedReceivedWithSync(cfg, guard, func(f *os.File) error {
		if f.Name() != segment {
			return f.Sync()
		}
		checkOrdinaryRows(t, st, fsm, 10)
		if beforeSync {
			killOrdinaryOwner(t)
		}
		if err := f.Sync(); err != nil {
			return err
		}
		// A later power cut may discard everything after this observed barrier.
		prefix, err := os.ReadFile(segment)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, "stabilized-prefix"), prefix, 0600))
		stabilized = true
		return nil
	})
	require.NoError(t, err)
	require.True(t, stabilized)
	require.False(t, p.Pending())
	require.EqualValues(t, 11, p.CommitIndex())
	cfg.ReceivedSnapshotOpen = p
	node, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	require.EqualValues(t, 11, node.AppliedIndex())
	checkOrdinaryRows(t, st, fsm, 11)
	killOrdinaryOwner(t)
}

func TestCommitOnlyOrdinaryTwoCrash(t *testing.T) {
	smallReceivedWAL(t)
	if root := os.Getenv("EKV_ORDINARY_CRASH_ROOT"); root != "" {
		phase := os.Getenv("EKV_ORDINARY_CRASH_PHASE")
		switch phase {
		case "live-sync", "live-applied":
			crashOrdinaryLiveTurn(t, root, phase == "live-applied")
		case "cold-sync", "cold-replayed":
			crashOrdinaryRestart(t, root, phase == "cold-sync")
		}
		t.Fatal("ordinary crash point was not reached")
	}
	for _, phase := range []string{"cold-sync", "cold-replayed", "live-applied"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			cfg := ordinaryCrashConfig(root)
			want := uint64(11)
			if phase == "live-applied" {
				runOrdinaryCrashChild(t, root, phase)
			} else {
				runOrdinaryCrashChild(t, root, "live-sync")
				image, err := readRuntimeNamespaceWAL(filepath.Join(cfg.DataDir, walDirName))
				require.NoError(t, err)
				require.EqualValues(t, 11, image.hardState.GetCommit(), "first kill left commit readable")
				require.NoFileExists(t, filepath.Join(cfg.DataDir, receivedPendingName))
				runOrdinaryCrashChild(t, root, phase)
				prefix := filepath.Join(root, "stabilized-prefix")
				if phase == "cold-sync" {
					want = 10
					prefix = filepath.Join(cfg.DataDir, "test-durable-prefix")
				}
				stable, err := os.ReadFile(prefix)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(receivedTestSegment(t, cfg.DataDir), stable, 0600))
			}
			for range 2 {
				image, err := readRuntimeNamespaceWAL(filepath.Join(cfg.DataDir, walDirName))
				require.NoError(t, err)
				require.Equal(t, want, image.hardState.GetCommit())
				st, fsm := openReceivedPebble(t, filepath.Join(root, "pebble"), false)
				checkOrdinaryRows(t, st, fsm, want)
				cfg.StateMachine = fsm
				node, err := Open(t.Context(), cfg)
				require.NoError(t, err)
				require.Equal(t, want, node.AppliedIndex())
				checkOrdinaryRows(t, st, fsm, want)
				require.NoError(t, node.Close())
				require.NoError(t, st.Close())
			}
		})
	}
}

func TestOrdinaryColdSyncFailurePreservesSelection(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	// Force multiple canonical segments. The chosen snapshot remains the
	// bootstrap EKVT pair, while the uncommitted tail spans the rotation.
	tail := nativeReceivedEntries(2, 5, 1)
	for _, entry := range tail {
		entry.Data = bytes.Repeat([]byte("wal"), 16<<10)
		require.NoError(t, f.e.persist.Save(nil, []*raftpb.Entry{entry}))
	}
	f.stop(t)
	dir := f.cfg.DataDir
	walDir := filepath.Join(dir, walDirName)
	paths, err := filepath.Glob(filepath.Join(walDir, "*.wal"))
	require.NoError(t, err)
	require.Greater(t, len(paths), 1)
	descriptor := filepath.Join(dir, snapDirName, "0000000000000001-0000000000000001.snap")
	payload := fsmSnapPath(f.e.fsmSnapDir, 1)
	paths = append(paths, walDir, payload, f.e.fsmSnapDir, descriptor, filepath.Dir(descriptor), dir)
	expected := make(map[string][]byte)
	for _, path := range paths {
		info, err := os.Stat(path)
		require.NoError(t, err)
		if info.Mode().IsRegular() {
			expected[path], err = os.ReadFile(path)
			require.NoError(t, err)
		}
	}
	marker := &receivedMarkerFSM{have: 1}
	f.cfg.StateMachine = marker
	for i, fail := range paths {
		var calls []string
		guard, err := baselineLockDirectory(dir)
		require.NoError(t, err)
		p, err := preparePinnedReceivedWithSync(f.cfg, guard, func(file *os.File) error {
			calls = append(calls, file.Name())
			require.NoError(t, file.Sync())
			if file.Name() == fail {
				return io.ErrClosedPipe // ambiguous after real fsync
			}
			return nil
		})
		require.NoError(t, guard.Close())
		require.ErrorIs(t, err, io.ErrClosedPipe)
		require.Nil(t, p)
		require.Equal(t, paths[:i+1], calls)
		require.Zero(t, marker.restores)
		require.EqualValues(t, 1, marker.have)
		for path, before := range expected {
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
		}
	}
}

func TestOrdinaryColdDirectAndFactoryRequireCanonicalSelection(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.stop(t)
	dir := filepath.Join(f.cfg.DataDir, snapDirName)
	// The upstream loader accepts the embedded WAL-valid metadata even if
	// the filename belongs to another index. Neither Open may replay it.
	require.NoError(t, os.Rename(filepath.Join(dir, "0000000000000001-0000000000000001.snap"),
		filepath.Join(dir, "0000000000000001-0000000000000002.snap")))
	marker := &receivedMarkerFSM{have: 1}
	f.cfg.StateMachine = marker
	n, err := Open(t.Context(), f.cfg)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Nil(t, n)
	factory := &Factory{}
	result, err := factory.Create(raftengine.FactoryConfig{LocalID: f.cfg.LocalID, LocalAddress: f.cfg.LocalAddress,
		DataDir: f.cfg.DataDir, StateMachine: marker})
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Nil(t, result)
	require.Zero(t, marker.restores)
}
