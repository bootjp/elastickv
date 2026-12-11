package etcd

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type receivedPebbleFSM struct {
	pipelineNativeConfigurationStateMachine
	visit func(string) error
}

func (f *receivedPebbleFSM) Restore(r io.Reader) error {
	if err := f.visit("restore"); err != nil {
		return err
	}
	return f.pipelineNativeConfigurationStateMachine.Restore(r)
}

func (f *receivedPebbleFSM) SetDurableAppliedIndex(index uint64) error {
	if err := f.visit("durable"); err != nil {
		return err
	}
	return f.pipelineNativeConfigurationStateMachine.SetDurableAppliedIndex(index)
}

func openReceivedPebble(t *testing.T, dir string, sst bool) (store.MVCCStore, pipelineNativeConfigurationStateMachine) {
	t.Helper()
	st, err := store.NewPebbleStore(dir, store.WithSSTIngestSnapshots(sst))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm, ok := kv.NewKvFSMWithHLC(st, kv.NewHLC()).(pipelineNativeConfigurationStateMachine)
	require.True(t, ok)
	return st, fsm
}

func receivedPebblePut(t *testing.T, fsm pipelineNativeConfigurationStateMachine, index, ts uint64, value string) {
	t.Helper()
	data, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: ts,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("history"), Value: []byte(value)}},
	}}})
	require.NoError(t, err)
	fsm.SetApplyIndex(index)
	require.Nil(t, fsm.Apply(data))
	applied, present, err := fsm.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, index, applied)
}

func receivedPebblePayload(t *testing.T, sst bool, lastMutation uint64) []byte {
	t.Helper()
	st, fsm := openReceivedPebble(t, t.TempDir(), sst)
	require.NoError(t, fsm.RecordAppliedNamespaceConfiguration(1, []uint64{1, 2, 3}))
	receivedPebblePut(t, fsm, 1, 1, "old")
	receivedPebblePut(t, fsm, lastMutation, 10, "received")
	snap, err := fsm.Snapshot()
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = snap.WriteTo(&buf)
	require.NoError(t, snap.Close())
	require.NoError(t, err)
	require.NoError(t, st.Close())
	return buf.Bytes()
}

// Exercise the synchronous Ready persistence boundary with a real receiver
// lease and Raft-generated response. Peer authorization is tested separately.
func TestReceivedSnapshotPebbleReopen(t *testing.T) {
	oldSegmentSize := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 32 * 1024
	t.Cleanup(func() { wal.SegmentSizeBytes = oldSegmentSize })
	for _, format := range []string{"stream", "sst"} {
		for _, stage := range []string{"preflight", "restore", "save-snapshot", "wal", "sync", "durable", "accepted"} {
			t.Run(format+"/"+stage, func(t *testing.T) {
				testReceivedSnapshotPebbleReopen(t, format == "sst", stage, false)
			})
		}
	}
	t.Run("protected/validate", func(t *testing.T) { testReceivedSnapshotPebbleReopen(t, true, "validate", true) })
	t.Run("protected/wal", func(t *testing.T) {
		testReceivedSnapshotPebbleReopen(t, true, "wal", true)
	})
}

func testReceivedSnapshotPebbleReopen(t *testing.T, sst bool, stage string, protectedOpen bool) {
	t.Helper()
	dir := t.TempDir()
	st, fsm := openReceivedPebble(t, filepath.Join(dir, "pebble"), sst)
	receivedPebblePut(t, fsm, 1, 1, "old")
	e := identityElectionEngine(t, 1)
	e.localID, e.localAddress = e.peers[e.nodeID].ID, e.peers[e.nodeID].Address
	e.closeCh = make(chan struct{})
	e.transport.peerSession = &peerSessionTransport{}
	e.transport.syncSnapshotReceiver = e
	e.dataDir = filepath.Join(dir, "raft")
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	cfg := OpenConfig{NodeID: 1, LocalID: e.peers[1].ID, LocalAddress: e.peers[1].Address,
		DataDir: e.dataDir, Bootstrap: true, StateMachine: fsm, Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}}
	if protectedOpen {
		cfg.NativeIdentity = identityFixture()
		cfg.NativeIdentity.NodeID = cfg.NodeID
		cfg.GroupID = cfg.NativeIdentity.Identity.Group
		cfg.NativeAdmission = fixtureNativeAdmission{}
		cfg.RecoveredAdmission = func(RecoveredState) error { return nil }
		cfg.ValidateReceivedSnapshot = func([]Peer, SnapshotCut, io.Reader) error { return nil }
		cfg.ValidateRecovered = cfg.RecoveredAdmission
		e.validateReceivedSnapshot, e.validateRecovered = cfg.ValidateReceivedSnapshot, cfg.ValidateRecovered
		e.nativeAdmission, e.groupID = cfg.NativeAdmission, cfg.GroupID
		e.recoveredAdmission = cfg.RecoveredAdmission
	}
	boot, err := prepareOpenState(cfg)
	require.NoError(t, err)
	e.storage, e.persist = boot.disk.Storage, boot.disk.Persist
	e.recoveredIdentity = boot.disk.VerifiedIdentity
	e.rawNode = mustRawNode(t, e.storage, 1)
	t.Cleanup(func() {
		if !e.closed {
			e.shutdown()
		}
	})
	lastMutation := uint64(10)
	if stage == "durable" {
		// A no-op at the cut can leave the last FSM mutation one entry behind.
		// In this case the failed setter was needed to advance the local row.
		lastMutation = 9
	}
	r, msg, err := readLeasedChunk(t, e, receivedChunk(t, 10, receivedPebblePayload(t, sst, lastMutation)))
	require.NoError(t, err)
	require.NotNil(t, r.lease)
	reply := e.peerDispatchers[2].normal
	failure := errors.New("injected " + stage)
	var events []string
	visit := func(event string) error {
		snapshotDiskRequireLocked(t, e)
		require.Same(t, r.lease, e.steppedLease)
		require.Same(t, r.lease, e.receivedLeases[10])
		require.Equal(t, 1, e.protectedReceivedFSMSnaps[10])
		require.Empty(t, reply)
		events = append(events, event)
		if event == stage {
			return failure
		}
		return nil
	}
	if stage == "validate" {
		e.validateRecovered = func(RecoveredState) error { return visit("validate") }
	}
	e.fsm = &receivedPebbleFSM{fsm, visit}
	e.persist = &receiveBoundaryStorage{Storage: e.persist, visit: visit}
	ok := e.stepWithReceivedLease(msg, r.lease, &raftengine.NativeRequest{}, func(step func() error) error { return step() })
	err = e.Err()
	require.Equal(t, stage == "accepted", ok, "%v", err)
	wantEvents := []string{"preflight", "save-snapshot", "wal", "sync", "restore", "durable"}
	if stage == "validate" {
		wantEvents = append(wantEvents, "validate")
	}
	for i, event := range wantEvents {
		if event == stage {
			wantEvents = wantEvents[:i+1]
			break
		}
	}
	require.Equal(t, wantEvents, events)
	if stage == "accepted" {
		require.NoError(t, err)
		require.Len(t, reply, 1)
		response := (<-reply).msg
		require.Equal(t, raftpb.MsgAppResp, response.GetType())
		require.False(t, response.GetReject())
		require.EqualValues(t, 10, response.GetIndex())
		require.Nil(t, e.steppedLease)
		require.Empty(t, e.receivedLeases)
		e.shutdown()
	} else {
		require.ErrorIs(t, err, failure)
		require.Empty(t, reply)
		require.Nil(t, e.steppedLease)
		require.ErrorIs(t, e.Err(), failure)
	}
	require.Nil(t, e.steppedLease)
	require.Empty(t, e.receivedLeases)
	require.Zero(t, receivePinCount(e, 10))
	require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
	require.NoError(t, st.Close())
	verifyReceivedPebbleReopen(t, dir, cfg, sst, stage)
}

func verifyReceivedPebbleReopen(t *testing.T, dir string, cfg OpenConfig, sst bool, stage string) {
	t.Helper()
	selected, want, value := verifyReceivedReopenWAL(t, cfg, stage)
	for attempt := 0; attempt < 2; attempt++ {
		st, fsm := openReceivedPebble(t, filepath.Join(dir, "pebble"), sst)
		checkReceivedPebbleBeforeOpen(t, st, fsm, selected, stage, attempt)
		cfg.StateMachine, cfg.Bootstrap = fsm, false
		if stage == "validate" && attempt == 0 {
			verifyRejectedReceivedOpen(t, cfg, fsm)
		}
		reopened, err := Open(t.Context(), cfg)

		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reopened.Close()) })
		applied, present, err := fsm.LastAppliedIndex()
		require.NoError(t, err)
		require.True(t, present)
		assert.Equal(t, want, applied, "persisted Pebble marker vs WAL commit")
		assert.Equal(t, want, reopened.AppliedIndex(), "running engine vs WAL commit")
		early, err := store.GetVersionAt(t.Context(), st, []byte("history"), 1)
		require.NoError(t, err)
		assert.EqualValues(t, 1, early.TS)
		assert.Equal(t, "old", string(early.Value))
		latest, err := store.GetVersionAt(t.Context(), st, []byte("history"), 10)
		require.NoError(t, err)
		assert.Equal(t, want, latest.TS)
		assert.Equal(t, value, string(latest.Value), "MVCC data vs WAL commit")
		require.NoError(t, reopened.Close())
		require.NoError(t, st.Close())
		if attempt > 0 {
			continue
		}
		path := fsmSnapPath(filepath.Join(cfg.DataDir, fsmSnapDirName), 10)
		if stage == "preflight" || stage == "save-snapshot" {
			require.NoFileExists(t, path, "startup must sweep the orphan")
		} else {
			require.FileExists(t, path)
		}
	}
}

func verifyReceivedReopenWAL(t *testing.T, cfg OpenConfig, stage string) (*walRestoreState, uint64, string) {
	t.Helper()
	snapDir := filepath.Join(cfg.DataDir, snapDirName)
	receivedSnap := filepath.Join(snapDir, "0000000000000002-000000000000000a.snap")
	if stage == "preflight" || stage == "save-snapshot" {
		require.NoFileExists(t, receivedSnap)
	} else {
		require.FileExists(t, receivedSnap)
	}
	want := uint64(1)
	value := "old"
	if stage == "accepted" || stage == "durable" || stage == "restore" || stage == "sync" || stage == "validate" {
		want, value = 10, "received"
	}
	// Observe the last committed cut without opening a writer. In the
	// Save failure arm the pending transaction still owns snapshot 10.
	logger := zap.NewNop()
	walDir := filepath.Join(cfg.DataDir, walDirName)
	snapshot, err := loadPersistedSnapshot(logger, walDir, snapDir)
	require.NoError(t, err)
	boundary := walSnapshotFor(snapshot)
	reader, err := wal.OpenForRead(logger, walDir, &boundary)
	require.NoError(t, err)
	metadata, state, entries, err := reader.ReadAll()
	require.NoError(t, err)
	require.NoError(t, verifyWALIdentity(metadata, cfg.NativeIdentity))
	selected := &walRestoreState{snapshot: snapshot, hardState: *state, entries: entryValues(entries)}
	require.Equal(t, want, selected.snapshot.GetMetadata().GetIndex())
	require.Equal(t, want, selected.hardState.GetCommit())
	require.Empty(t, selected.entries)
	return selected, want, value
}

func checkReceivedPebbleBeforeOpen(t *testing.T, st store.MVCCStore, fsm pipelineNativeConfigurationStateMachine, selected *walRestoreState, stage string, attempt int) {
	t.Helper()
	before, found, err := fsm.LastAppliedIndex()
	require.NoError(t, err)
	beforeVersion, err := store.GetVersionAt(t.Context(), st, []byte("history"), 10)
	require.NoError(t, err)
	t.Logf("cold disk: WAL snapshot=%d commit=%d, Pebble marker=%d present=%t, latest=%q@%d",
		selected.snapshot.GetMetadata().GetIndex(), selected.hardState.GetCommit(), before, found, beforeVersion.Value, beforeVersion.TS)
	if attempt == 0 {
		marker, ts, v := uint64(1), uint64(1), "old"
		switch stage {
		case "durable":
			marker, ts, v = 9, 10, "received"
		case "accepted", "validate":
			marker, ts, v = 10, 10, "received"
		}
		require.True(t, found)
		require.Equal(t, marker, before)
		require.Equal(t, ts, beforeVersion.TS)
		require.Equal(t, v, string(beforeVersion.Value))
	}
}

func verifyRejectedReceivedOpen(t *testing.T, cfg OpenConfig, fsm pipelineNativeConfigurationStateMachine) {
	t.Helper()
	refused := errors.New("recovered policy refused")
	retry := cfg
	retry.ValidateRecovered = func(RecoveredState) error { return refused }
	retry.RecoveredAdmission = func(RecoveredState) error { t.Fatal("published rejected installation"); return nil }
	restores := 0
	retry.StateMachine = &receivedPebbleFSM{fsm, func(event string) error {
		if event == "restore" {
			restores++
		}
		return nil
	}}
	for n := 1; n <= 2; n++ {
		node, err := Open(t.Context(), retry)
		require.ErrorIs(t, err, refused)
		require.Nil(t, node)
		require.Equal(t, n, restores)
		require.FileExists(t, filepath.Join(cfg.DataDir, receivedPendingName))
	}
}
