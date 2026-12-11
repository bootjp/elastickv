package etcd

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Legacy byte-stream tests exercise the reader without a server transport.
func (t *GRPCTransport) receiveSnapshotStream(stream pb.EtcdRaft_SendSnapshotServer) (raftpb.Message, error) {
	r := t.snapshotReceive()
	return r.read(stream)
}

func receivedChunk(t *testing.T, index uint64, data []byte) *pb.EtcdRaftSnapshotChunk {
	t.Helper()
	m := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2),
		Snapshot: &raftpb.Snapshot{Metadata: testSnapshotMetadata(index, 2, []uint64{1, 2, 3})}}
	m.Snapshot.Metadata.ConfState.AutoLeave = proto.Bool(false)
	raw, err := proto.Marshal(m)
	require.NoError(t, err)
	return &pb.EtcdRaftSnapshotChunk{Metadata: raw, Chunk: data, Final: true}
}

func readLeasedChunk(t *testing.T, e *Engine, chunk *pb.EtcdRaftSnapshotChunk) (*snapshotReceive, raftpb.Message, error) {
	t.Helper()
	r := &snapshotReceive{engine: e, placement: e.fsmSnapDir, fsmSnapDir: e.fsmSnapDir, prepare: e.prepareFSMSnapshotWriteLocked}
	m, err := r.read(&testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{chunk}})
	return r, m, err
}

func receivedLocalSnapshotEngine(t *testing.T, applied uint64) *Engine {
	t.Helper()
	e := localSnapshotEngine(t, nil, &recordingAppliedIndexFSM{}, applied)
	// Match disk startup: a readable empty directory proves no retained refs.
	require.NoError(t, os.MkdirAll(filepath.Join(e.dataDir, snapDirName), defaultDirPerm))
	return e
}

func TestReceivedLeaseFloors(t *testing.T) {
	e := receivedLocalSnapshotEngine(t, 12)
	r, _, err := readLeasedChunk(t, e, receivedChunk(t, 5, []byte("received")))
	require.NoError(t, err)
	require.True(t, e.protectReceivedFSMSnapshot(4))
	require.True(t, e.protectReceivedFSMSnapshot(7))
	e.releaseProtectedReceivedFSMSnapshotsUpTo(5)
	require.Equal(t, map[uint64]int{5: 1, 7: 1}, e.protectedReceivedFSMSnaps)
	e.snapshotMu.Lock()
	e.releaseProtectedReceivedFSMSnapshotsUpTo(7)
	e.releaseProtectedReceivedFSMSnapshotsUpTo(12)
	late := e.newReceivedLeaseLocked(9)
	require.NotNil(t, late)
	require.True(t, e.protectReceivedFSMSnapshotLocked(11))
	e.snapshotMu.Unlock()
	require.Eventually(t, func() bool { return receivePinCount(e, 11) == 0 }, time.Second, time.Millisecond)
	require.Zero(t, receivePinCount(e, 7))
	require.Equal(t, 1, receivePinCount(e, 9))
	e.finishReceivedLease(late, false)
	require.Equal(t, 1, receivePinCount(e, 5))
	r.discard()
	require.Zero(t, receivePinCount(e, 5))
}

func TestReceivedLeaseWriter(t *testing.T) {
	const index = 5
	e := receivedLocalSnapshotEngine(t, index)
	r, msg, err := readLeasedChunk(t, e, receivedChunk(t, index, []byte("received")))
	require.NoError(t, err)
	write := func() error {
		return e.persistLocalSnapshot(snapshotRequest{index: index, snapshot: &testSnapshot{data: []byte("local")}})
	}
	require.NoError(t, write())
	path := fsmSnapPath(e.fsmSnapDir, index)
	assertPayload := func(want string) {
		data, readErr := readFSMSnapshotPayload(path)
		require.NoError(t, readErr)
		require.Equal(t, want, string(data))
	}
	assertPayload("received")
	require.True(t, receivedFSMSnapshotCommitted(msg, index))
	e.steppedLease = r.lease
	e.snapshotMu.Lock()
	done := make(chan struct{})
	go func() { e.discardSnapshotStep(msg); close(done) }()
	writer := make(chan error, 1)
	go func() { writer <- write() }()
	e.snapshotMu.Unlock()
	<-done
	require.NoError(t, <-writer)
	require.NoError(t, write()) // publish if the writer first observed the live pin
	r.discard()                 // a stale copy cannot remove the replacement
	assertPayload("local")
	current, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.EqualValues(t, index, snapshotIndex(current))
	require.NotEqual(t, msg.Snapshot.Data, current.Data)
}

func TestReceivedLeaseProtectedPurge(t *testing.T) {
	for _, phase := range []string{"prewrite", "published", "created"} {
		t.Run(phase, func(t *testing.T) {
			e := receivedLocalSnapshotEngine(t, 10)
			dir := filepath.Join(e.dataDir, snapDirName)
			require.NoError(t, os.MkdirAll(dir, defaultDirPerm))
			r, msg, err := readLeasedChunk(t, e, receivedChunk(t, 2, []byte("received")))
			require.NoError(t, err)
			token, err := decodeSnapshotToken(msg.Snapshot.Data)
			require.NoError(t, err)
			createTokenSnapFileWithTerm(t, dir, 1, 2, token.CRC32C)
			for i := uint64(3); i < 9; i++ {
				crc, _ := writeFSMFileForTest(t, e.fsmSnapDir, i, []byte("local"))
				createTokenSnapFileWithTerm(t, dir, 1, i, crc)
			}
			switch phase {
			case "prewrite":
				require.NoError(t, e.persistLocalSnapshot(snapshotRequest{index: 10, snapshot: &testSnapshot{data: []byte("higher")}}))
			case "published":
				require.NoError(t, e.persistLocalSnapshotPayload(10, []byte("higher")))
			case "created":
				e.snapshotMu.Lock()
				err = e.snapshotDiskPhase().persistCreated(appliedIndexTestSnapshot(10, []byte("higher")), e.protectedReceivedFSMSnapshotIndexesLocked())
				e.snapshotMu.Unlock()
				require.NoError(t, err)
			}
			require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, 3))
			require.FileExists(t, filepath.Join(dir, "0000000000000001-0000000000000002.snap"))
			r.discard() // the durable pair now references the published path
			data, err := readFSMSnapshotPayload(fsmSnapPath(e.fsmSnapDir, 2))
			require.NoError(t, err)
			require.Equal(t, "received", string(data))
			require.Zero(t, receivePinCount(e, 2))
		})
	}
}

func TestReceivedLeasePublicationFailures(t *testing.T) {
	e := receivedLocalSnapshotEngine(t, 10)
	chunk := receivedChunk(t, 3, []byte("new"))
	var metadata raftpb.Message
	require.NoError(t, proto.Unmarshal(chunk.Metadata, &metadata))
	r := &snapshotReceive{engine: e}
	require.NoError(t, r.acquire(metadata))
	// The competing destination appears after orphan preparation, so this
	// receive has no right to remove it, even when publication fails.
	_, path := writeFSMFileForTest(t, e.fsmSnapDir, 3, []byte("existing"))
	spool, err := newSnapshotSpool(e.fsmSnapDir)
	require.NoError(t, err)
	spool.lease = r.lease
	_, err = spool.Write(chunk.Chunk)
	require.NoError(t, err)
	err = spool.FinalizeAsFSMFile(e.fsmSnapDir, 3, 0)
	require.ErrorIs(t, err, os.ErrExist)
	require.NoError(t, spool.Close())
	require.False(t, r.lease.published)
	r.discard()
	data, err := readFSMSnapshotPayload(path)
	require.NoError(t, err)
	require.Equal(t, "existing", string(data))

	original := snapshotSyncDir
	t.Cleanup(func() { snapshotSyncDir = original })
	snapshotSyncDir = func(string) error { return io.ErrClosedPipe }
	r, _, err = readLeasedChunk(t, e, receivedChunk(t, 4, []byte("linked")))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.True(t, r.lease.published)
	require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 4))
	r.discard()
	require.NoFileExists(t, fsmSnapPath(e.fsmSnapDir, 4))
	require.Empty(t, e.protectedReceivedFSMSnaps)
}

func TestReceivedLeaseRejectsMalformedMetadata(t *testing.T) {
	for _, msg := range []*raftpb.Message{
		{Type: raftpb.MsgApp.Enum(), Snapshot: &raftpb.Snapshot{Metadata: testSnapshotMetadata(7, 1, nil)}},
		{Type: raftpb.MsgSnap.Enum(), Snapshot: &raftpb.Snapshot{}},
	} {
		raw, err := proto.Marshal(msg)
		require.NoError(t, err)
		r := snapshotReceive{engine: &Engine{}, fsmSnapDir: t.TempDir(), prepare: func(uint64) error { t.Fatal("prepared malformed metadata"); return nil }}
		_, err = r.read(&testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{{Metadata: raw, Chunk: []byte("bad"), Final: true}}})
		require.ErrorIs(t, err, errSnapshotMetadataNil)
		require.Empty(t, r.engine.receivedLeases)
	}
}

func TestReceivedLeaseUnlinkFailureAndRetry(t *testing.T) {
	e := receivedLocalSnapshotEngine(t, 3)
	spool, err := newSnapshotSpool(e.fsmSnapDir)
	require.NoError(t, err)
	e.snapshotMu.Lock()
	l := e.newReceivedLeaseLocked(3)
	e.snapshotMu.Unlock()
	path := fsmSnapPath(e.fsmSnapDir, 3)
	spool.lease = l
	err = spool.publishLink(path, l.index, func(string) error { return io.ErrClosedPipe })
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.True(t, l.published)
	require.FileExists(t, path)
	require.NoError(t, spool.Close())
	e.finishReceivedLease(l, false)
	require.NoFileExists(t, path)
	retry, msg, err := readLeasedChunk(t, e, receivedChunk(t, 3, []byte("retry")))
	require.NoError(t, err)
	e.finishReceivedLease(l, false)
	require.Equal(t, 1, receivePinCount(e, 3))
	require.FileExists(t, path)
	require.True(t, retry.lease.matches(msg.Snapshot))
	msg.Snapshot.Data = encodeSnapshotToken(3, 0)
	require.False(t, retry.lease.matches(msg.Snapshot))
	retry.discard()
}

func TestReceivedLeaseUnrelatedReady(t *testing.T) {
	for _, format := range []string{"inline", "token"} {
		t.Run(format, func(t *testing.T) {
			e := receivedOrderEngine(t, &recordingAppliedIndexFSM{}, &recordingPersistStorage{})
			r, msg, err := readLeasedChunk(t, e, receivedChunk(t, 7, []byte("received")))
			require.NoError(t, err)
			snap := appliedIndexTestSnapshot(7, msg.Snapshot.Data)
			if format == "inline" {
				snap.Data = []byte("inline")
			}
			require.NoError(t, e.persistReady(isolatedReceivedReady(&snap)))
			e.discardSnapshotStep(msg) // lease-free token cleanup
			e.unprotectReceivedFSMSnapshotTokenIfApplied(msg)
			require.Same(t, r.lease, e.receivedLeases[7])
			require.Equal(t, 1, receivePinCount(e, 7))
			r.discard()
			require.FileExists(t, fsmSnapPath(e.fsmSnapDir, 7))
		})
	}
}
