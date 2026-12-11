package etcd

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestReceivedReferenceRetainsFileAfterDiskWriterLoss(t *testing.T) {
	dir := t.TempDir()
	fsmDir := filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, os.MkdirAll(fsmDir, defaultDirPerm))
	path := fsmSnapPath(fsmDir, 10)
	require.NoError(t, os.WriteFile(path, []byte("retained payload"), 0o600))
	e := &Engine{
		dataDir:              dir,
		fsmSnapDir:           fsmDir,
		baselineStartupGuard: io.NopCloser(strings.NewReader("")),
	}
	e.snapshotMu.Lock()
	e.removeUnreferencedReceivedPathLocked(10)
	e.snapshotMu.Unlock()
	require.FileExists(t, path)
}

func referenceDiskReceiver(t *testing.T) (*Engine, pb.EtcdRaftClient, *dummyFSM) {
	t.Helper()
	e, _, client := leaseQueueFixture(t)
	smallReceivedWAL(t)
	prepared, err := prepareOpenState(OpenConfig{DataDir: e.dataDir, NodeID: e.nodeID, LocalID: e.localID, LocalAddress: e.localAddress, Bootstrap: true, StateMachine: &testStateMachine{}, Peers: []Peer{e.peers[1], e.peers[2], e.peers[3]}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closePersist(e.persist)) })
	e.storage, e.persist, e.recoveredIdentity = prepared.disk.Storage, prepared.disk.Persist, prepared.disk.VerifiedIdentity
	e.rawNode = mustRawNode(t, e.storage, 1)
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	e.transport.SetFSMSnapDir(e.fsmSnapDir)
	fsm := &dummyFSM{}
	e.fsm = fsm
	return e, client, fsm
}

func queueReferenceSnapshot(t *testing.T, e *Engine, client pb.EtcdRaftClient, index uint64, payload string) protectedStep {
	t.Helper()
	stream := sendReceivedChunk(t, t.Context(), client, receivedChunk(t, index, []byte(payload)))
	_, err := stream.CloseAndRecv()
	require.NoError(t, err)
	require.Len(t, e.protectedPriorityStepCh, 1)
	return <-e.protectedPriorityStepCh
}

func sendReferenceUnary(t *testing.T, client pb.EtcdRaftClient, msg *raftpb.Message) error {
	t.Helper()
	raw, err := proto.Marshal(msg)
	require.NoError(t, err)
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: raw})
	return err
}

func TestReceivedReferenceRetainedDuplicate(t *testing.T) {
	e, client, _ := referenceDiskReceiver(t)
	older := queueReferenceSnapshot(t, e, client, 5, "older")
	require.True(t, e.handleProtectedStep(older))
	require.NoError(t, e.drainReady())
	newer := queueReferenceSnapshot(t, e, client, 10, "newer")
	require.True(t, e.handleProtectedStep(newer))
	require.NoError(t, e.drainReady())
	require.NoError(t, sendReferenceUnary(t, client, &older.message))
	duplicate := <-e.protectedPriorityStepCh
	require.Nil(t, duplicate.lease)
	require.True(t, e.handleProtectedStep(duplicate))
	require.NoError(t, e.drainReady())
	current, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.EqualValues(t, 10, snapshotIndex(current))
	olderSnap, err := etcdsnap.Read(zap.NewNop(), filepath.Join(e.dataDir, snapDirName, "0000000000000002-0000000000000005.snap"))
	require.NoError(t, err)
	recovered := &dummyFSM{}
	_, err = restoreSnapshotState(recovered, *olderSnap, 5, e.fsmSnapDir, nil, zap.NewNop())
	require.NoError(t, err)
	require.Equal(t, "older", string(recovered.restored))
}

func TestReceivedReferenceMismatch(t *testing.T) {
	for _, boundary := range []string{"unary", "ready", "cold-restore", "stream-header"} {
		t.Run(boundary, func(t *testing.T) {
			e, client, fsm := referenceDiskReceiver(t)
			prior := queueReferenceSnapshot(t, e, client, 5, "prior durable value")
			require.True(t, e.handleProtectedStep(prior))
			require.NoError(t, e.drainReady())
			pending := queueReferenceSnapshot(t, e, client, 10, "different value")
			bad := proto.CloneOf(&pending.message)
			bad.Snapshot.Metadata.Index = proto.Uint64(11)
			switch boundary {
			case "unary":
				require.ErrorContains(t, sendReferenceUnary(t, client, bad), ErrFSMSnapshotTokenInvalid.Error())
				require.Empty(t, e.protectedPriorityStepCh)
			case "ready":
				require.ErrorIs(t, e.applyReadySnapshot(bad.Snapshot), ErrFSMSnapshotTokenInvalid)
			case "cold-restore":
				_, err := restoreSnapshotState(fsm, *bad.Snapshot, 11, e.fsmSnapDir, nil, zap.NewNop())
				require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
			case "stream-header":
				chunk := receivedChunk(t, 11, []byte("bad header"))
				var err error
				chunk.Metadata, err = proto.Marshal(bad)
				require.NoError(t, err)
				r, _, err := readLeasedChunk(t, e, chunk)
				r.discard()
				require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
				require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, 11))
			}
			require.Equal(t, "prior durable value", string(fsm.restored))
			e.finishReceivedLease(pending.lease, false)
			require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, 10))
			require.NoError(t, closePersist(e.persist))
			e.persist = nil
			recovered := &dummyFSM{}
			disk, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: recovered}, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, closePersist(disk.Persist)) }()
			require.EqualValues(t, 5, snapshotIndex(&disk.LocalSnap))
			hs, _, err := disk.Storage.InitialState()
			require.NoError(t, err)
			require.EqualValues(t, 5, hs.GetCommit())
			require.Equal(t, "prior durable value", string(recovered.restored))
		})
	}
}

func TestReceivedReferenceDiscardEvidence(t *testing.T) {
	for _, evidence := range []string{"missing", "not-directory", "truncated", "mismatched", "empty"} {
		t.Run(evidence, func(t *testing.T) {
			e, client, _ := referenceDiskReceiver(t)
			pending := queueReferenceSnapshot(t, e, client, 10, "owned")
			dir := filepath.Join(e.dataDir, snapDirName)
			require.NoError(t, os.Rename(dir, dir+".held"))
			if evidence == "not-directory" {
				require.NoError(t, os.WriteFile(dir, []byte("not a directory"), 0o600))
			} else if evidence != "missing" {
				require.NoError(t, os.Mkdir(dir, defaultDirPerm))
			}
			switch evidence {
			case "truncated":
				require.NoError(t, os.WriteFile(filepath.Join(dir, "0000000000000002-0000000000000011.snap"), []byte("truncated"), 0o600))
			case "mismatched":
				s := proto.CloneOf(pending.message.Snapshot)
				s.Metadata.Index = proto.Uint64(11)
				require.NoError(t, etcdsnap.New(zap.NewNop(), dir).SaveSnap(s))
			}
			e.finishReceivedLease(pending.lease, false)
			require.Zero(t, receivePinCount(e, 10))
			path := fsmSnapPath(e.fsmSnapDir, 10)
			if evidence == "empty" {
				require.NoFileExists(t, path)
				writeFSMFileForTest(t, e.fsmSnapDir, 10, []byte("owned"))
				e.discardSnapshotStep(pending.message)
				require.NoFileExists(t, path)
				return
			}
			require.FileExists(t, path)
			e.discardSnapshotStep(pending.message)
			payload, err := readFSMSnapshotPayload(path)
			require.NoError(t, err)
			require.Equal(t, "owned", string(payload))
		})
	}
}

func TestReceivedReferenceMalformedPersistedSelection(t *testing.T) {
	e, client, _ := referenceDiskReceiver(t)
	prior := queueReferenceSnapshot(t, e, client, 5, "prior")
	require.True(t, e.handleProtectedStep(prior))
	require.NoError(t, e.drainReady())
	bad := proto.CloneOf(prior.message.Snapshot)
	bad.Metadata.Index = proto.Uint64(10)
	require.NoError(t, e.persist.SaveSnap(bad))
	require.NoError(t, e.persist.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(10)}, nil))
	require.NoError(t, closePersist(e.persist))
	e.persist = nil
	t.Run("preflight", func(t *testing.T) {
		r, _, err := OpenNewestFSMSnapshotPayload(e.dataDir)
		if r != nil {
			require.NoError(t, r.Close())
		}
		require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
	})
	t.Run("cold-open", func(t *testing.T) {
		recovered := &dummyFSM{}
		disk, err := openDiskState(OpenConfig{DataDir: e.dataDir, StateMachine: recovered}, nil)
		if disk != nil {
			require.NoError(t, closePersist(disk.Persist))
		}
		require.ErrorIs(t, err, ErrFSMSnapshotTokenInvalid)
		require.Empty(t, recovered.restored)
	})
}

func TestReceivedReferencePreparationError(t *testing.T) {
	e, _, _ := referenceDiskReceiver(t)
	_, path := writeFSMFileForTest(t, e.fsmSnapDir, 10, []byte("existing"))
	dir := filepath.Join(e.dataDir, snapDirName)
	require.NoError(t, os.Rename(dir, dir+".held"))
	_, _, err := readLeasedChunk(t, e, receivedChunk(t, 10, []byte("retry")))
	require.ErrorIs(t, err, os.ErrNotExist)
	payload, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, "existing", string(payload))
	require.Zero(t, receivePinCount(e, 10))
}

func TestReceivedReferenceProtectedRetry(t *testing.T) {
	e, client, _ := referenceDiskReceiver(t)
	_, path := writeFSMFileForTest(t, e.fsmSnapDir, 10, []byte("orphan"))
	pending := queueReferenceSnapshot(t, e, client, 10, "retry")
	payload, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, "retry", string(payload))
	require.Equal(t, 1, receivePinCount(e, 10))
	e.finishReceivedLease(pending.lease, false)
	require.NoFileExists(t, path)
}

func TestReceivedReferenceLateCollision(t *testing.T) {
	e, client, _ := referenceDiskReceiver(t)
	chunk := receivedChunk(t, 10, []byte("incoming"))
	chunk.Final = false
	stream := sendReceivedChunk(t, t.Context(), client, chunk)
	require.Eventually(t, func() bool { return receivePinCount(e, 10) == 1 }, time.Second, time.Millisecond)
	_, path := writeFSMFileForTest(t, e.fsmSnapDir, 10, []byte("other owner"))
	require.NoError(t, stream.Send(&pb.EtcdRaftSnapshotChunk{Final: true}))
	_, err := stream.CloseAndRecv()
	require.ErrorContains(t, err, "file exists")
	require.Empty(t, e.protectedPriorityStepCh)
	payload, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, "other owner", string(payload))
}
