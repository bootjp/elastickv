package etcd

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestReceivedIngressAdmission(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"revoked", "ignored", "scratch-full", "scratch-quota", "active-sync-full", "ready-full", "metadata"} {
		t.Run(mode, func(t *testing.T) { testReceivedIngressAdmission(t, mode) })
	}
}

func testReceivedIngressAdmission(t *testing.T, mode string) {
	t.Helper()
	e, owner, client := leaseQueueFixture(t)
	cfg := OpenConfig{DataDir: e.dataDir, NodeID: e.nodeID, LocalID: e.localID, LocalAddress: e.localAddress,
		Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}, Bootstrap: true, StateMachine: e.fsm}
	boot, err := prepareOpenState(cfg)
	require.NoError(t, err)
	e.storage, e.persist, e.recoveredIdentity = boot.disk.Storage, boot.disk.Persist, boot.disk.VerifiedIdentity
	t.Cleanup(func() {
		if !e.closed {
			require.NoError(t, e.persist.Close())
		}
	})
	e.rawNode = mustRawNode(t, e.storage, 1)
	if mode == "revoked" || mode == "ignored" {
		// Give the worker a committed index newer than the on-disk snapshot.
		entries := nativeReceivedEntries(2, 2, 1)
		entries[0].Data = encodeProposalEnvelope(1, []byte("local"))
		state := &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)}
		require.NoError(t, e.persist.Save(state, entries))
		require.NoError(t, e.storage.Append(entries))
		e.storage.SetHardState(state)
		e.rawNode = mustRawNode(t, e.storage, 1)
		e.raftCutoverIndex = orInertCutover(nil)
		require.NoError(t, e.drainReady())
	}
	capture, err := e.captureLocalSnapshot(e.applied)
	require.NoError(t, err)
	local := snapshotRequest{index: e.applied, snapshot: capture}
	injectReceivedIngressFailure(t, e, owner, mode)
	chunk := receivedChunk(t, 10, receivedValuePayload(t))
	if mode == "ignored" {
		var msg raftpb.Message
		require.NoError(t, proto.Unmarshal(chunk.Metadata, &msg))
		msg.Snapshot.Metadata.ConfState.Voters = []uint64{2, 3}
		chunk.Metadata, err = proto.Marshal(&msg)
		require.NoError(t, err)
	}
	stream := sendReceivedChunk(t, t.Context(), client, chunk)
	_, err = stream.CloseAndRecv()
	require.NoError(t, err)
	if mode == "metadata" {
		old := raftTestSnapshot(2, 1, []uint64{1, 2, 3}, []byte("old"))
		old.Metadata.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 15, protowire.BytesType), make([]byte, pipelineControlBytes)))
		require.NoError(t, boot.disk.Persist.SaveSnap(&old))
		require.NoError(t, e.storage.ApplySnapshot(&old))
		state := &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)}
		require.NoError(t, boot.disk.Persist.Save(state, nil))
		e.storage.SetHardState(state)
		e.applied = 2
		e.rawNode = mustRawNode(t, e.storage, 1)
	}
	checkReceivedIngressResult(t, e, mode, local)
}

func checkReceivedIngressResult(t *testing.T, e *Engine, mode string, local snapshotRequest) {
	t.Helper()
	if local.index == 2 || mode == "ready-full" {
		queueLocalDuringReceivedStep(t, e, local)
	}
	before := e.rawNode.BasicStatus()
	accepted := e.handleProtectedStep(<-e.protectedPriorityStepCh)
	if mode == "active-sync-full" || mode == "ready-full" {
		require.ErrorIs(t, e.Err(), syscall.ENOSPC)
		require.False(t, accepted)
		return
	}
	require.NoError(t, e.Err())
	require.Equal(t, mode == "ignored", accepted)
	if !accepted {
		require.Equal(t, before.GetTerm(), e.rawNode.BasicStatus().GetTerm())
		require.True(t, e.lastLeaderContactAt.IsZero())
	}
	if local.index == 2 {
		result := testutil.Recv(t, e.snapshotResCh, 5*time.Second, "local publication after receive")
		require.NoError(t, result.err)
		require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 2))
	} else {
		require.Same(t, local.snapshot, e.pendingLocalSnapshot)
		require.NoError(t, e.persistLocalSnapshot(local))
	}
	require.Nil(t, e.pendingLocalSnapshot)
	require.Empty(t, e.receivedLeases)
	require.Zero(t, receivePinCount(e, 10))
	require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
}

func queueLocalDuringReceivedStep(t *testing.T, e *Engine, local snapshotRequest) {
	t.Helper()
	e.snapshotStopCh = make(chan struct{})
	e.snapshotReqCh = make(chan snapshotRequest)
	e.snapshotResCh = make(chan snapshotResult, 1)
	e.startSnapshotWorker()
	t.Cleanup(func() { require.NoError(t, e.stopSnapshotWorker()) })
	e.syncObserver = &syncRaftObserver{beforeStep: func(uint64, raftpb.MessageType, uint64, bool) func() {
		return func() {
			// The unbuffered handoff puts the worker between Step and Ready.
			e.snapshotReqCh <- local
			testutil.NoRecv(t, e.snapshotResCh, 25*time.Millisecond, "worker passed receive inspection")
		}
	}}
}

func injectReceivedIngressFailure(t *testing.T, e *Engine, owner *peersession.Owner, mode string) {
	t.Helper()
	e.persist = &receiveBoundaryStorage{Storage: e.persist, visit: func(stage string) error {
		if stage == "preflight" && mode == "revoked" {
			owner.SuspendGroup(1)
		}
		if stage == "preflight" && mode == "active-sync-full" || stage == "save-snapshot" && mode == "ready-full" {
			return syscall.ENOSPC
		}
		return nil
	}}
	if mode == "scratch-full" || mode == "scratch-quota" {
		capacity := syscall.ENOSPC
		if mode == "scratch-quota" {
			capacity = syscall.EDQUOT
		}
		save := writeReceivedRowAt
		t.Cleanup(func() { writeReceivedRowAt = save })
		writeReceivedRowAt = func(file *os.File, _ []byte, _ int64) (int, error) {
			return 0, &os.PathError{Op: "write", Path: file.Name(), Err: capacity}
		}
	}
}
