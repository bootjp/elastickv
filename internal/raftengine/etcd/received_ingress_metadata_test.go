package etcd

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var receivedFieldCases = []struct {
	name    string
	message func(*raftpb.Snapshot) proto.Message
}{
	{"snapshot", func(s *raftpb.Snapshot) proto.Message { return s }},
	{"metadata", func(s *raftpb.Snapshot) proto.Message { return s.Metadata }},
	{"conf-state", func(s *raftpb.Snapshot) proto.Message { return s.Metadata.ConfState }},
}

func TestReceivedCandidateUnknownMetadata(t *testing.T) {
	smallReceivedWAL(t)
	for _, tc := range receivedFieldCases {
		t.Run(tc.name, func(t *testing.T) {
			checkReceivedCandidateUnknown(t, tc.message, 1)
		})
	}
	t.Run("oversized", func(t *testing.T) {
		checkReceivedCandidateUnknown(t, func(s *raftpb.Snapshot) proto.Message { return s.Metadata }, pipelineControlBytes)
	})
}

func checkReceivedCandidateUnknown(t *testing.T, message func(*raftpb.Snapshot) proto.Message, size int) {
	t.Helper()
	f := newReceivedCutFixture(t)
	e := f.e
	e.rawNode = mustRawNode(t, e.storage, 1)
	before := e.rawNode.BasicStatus()
	unknown := protowire.AppendBytes(protowire.AppendTag(nil, 15, protowire.BytesType), make([]byte, size))
	message(f.snapshot).ProtoReflect().SetUnknown(unknown)
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Snapshot: f.snapshot}
	e.handleStep(msg)
	require.NoError(t, e.Err())
	require.Equal(t, before.GetTerm(), e.rawNode.BasicStatus().GetTerm())
	require.True(t, e.lastLeaderContactAt.IsZero())
	require.NoFileExists(t, filepath.Join(e.dataDir, snapDirName, formatSnapName(2, 10)))
	require.Error(t, e.persistReady(isolatedReceivedReady(f.snapshot)))
	require.NoFileExists(t, filepath.Join(e.dataDir, snapDirName, formatSnapName(2, 10)))
	require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
	require.Equal(t, unknown, []byte(message(f.snapshot).ProtoReflect().GetUnknown()))
	msg.Snapshot = proto.CloneOf(f.snapshot)
	message(msg.Snapshot).ProtoReflect().SetUnknown(nil)
	e.handleStep(msg)
	require.NoError(t, e.Err())
	require.EqualValues(t, 10, e.applied)
}

func TestReceivedUnknownMetadataTransport(t *testing.T) {
	for _, tc := range receivedFieldCases {
		t.Run(tc.name, func(t *testing.T) {
			e, _, client := leaseQueueFixture(t)
			chunk := receivedChunk(t, 10, receivedValuePayload(t))
			var msg raftpb.Message
			require.NoError(t, proto.Unmarshal(chunk.Metadata, &msg))
			tc.message(msg.Snapshot).ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 15, protowire.VarintType), 1))
			wire, err := proto.Marshal(&msg)
			require.NoError(t, err)
			chunk.Metadata = wire
			stream, err := client.SendSnapshot(t.Context())
			require.NoError(t, err)
			require.ErrorIs(t, stream.Send(chunk), peersession.ErrFormat)
			require.NoError(t, stream.CloseSend())
			require.Empty(t, e.protectedPriorityStepCh)
			requireLeaseDirectoryEmpty(t, e)

			async := newPipelineAdmissionFixture(t)
			async.startedCh = make(chan struct{})
			close(async.startedCh)
			msg.Snapshot.Data = chunk.Chunk
			require.ErrorContains(t, async.handleTransportMessage(t.Context(), msg), "unsupported received snapshot metadata")
			require.Empty(t, async.storagePipeline.priority)
			appendMsg := &raftpb.Message{Type: raftpb.MsgStorageAppend.Enum(), To: proto.Uint64(etcdraft.LocalAppendThread), Snapshot: msg.Snapshot}
			require.ErrorContains(t, persistAsyncStorageAppend(async.storagePipeline.persist, appendMsg), "unsupported received snapshot metadata")
		})
	}
}

func TestReceivedUnknownFieldHeaderBeforeBody(t *testing.T) {
	for _, tc := range receivedFieldCases {
		t.Run(tc.name, func(t *testing.T) {
			header := receivedChunk(t, 10, nil)
			header.Final = false
			var msg raftpb.Message
			require.NoError(t, proto.Unmarshal(header.Metadata, &msg))
			tc.message(msg.Snapshot).ProtoReflect().SetUnknown([]byte{0x78, 1})
			wire, err := proto.Marshal(&msg)
			require.NoError(t, err)
			header.Metadata = wire
			stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{header, {Chunk: []byte("body"), Final: true}}}
			transport := &GRPCTransport{fsmSnapDir: t.TempDir(), snapshotReceiveSem: make(chan struct{}, 1)}
			prepared, protected := false, false
			transport.prepareFSMWrite = func(uint64) error { prepared = true; return nil }
			transport.protectFSMWrite = func(uint64) bool { protected = true; return true }
			require.ErrorContains(t, transport.SendSnapshot(stream), "unsupported received snapshot metadata")
			require.Equal(t, 1, stream.index)
			require.False(t, prepared)
			require.False(t, protected)
			require.Empty(t, transport.snapshotReceiveSem)
			files, err := os.ReadDir(transport.fsmSnapDir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestReceivedUpgradeRejectsSelectedUnknownFields(t *testing.T) {
	smallReceivedWAL(t)
	for _, tc := range receivedFieldCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			tc.message(f.snapshot).ProtoReflect().SetUnknown([]byte{0x78, 1})
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			require.NoError(t, f.e.persist.Save(f.state, nil))
			f.stop(t)
			path := filepath.Join(f.cfg.DataDir, snapDirName, formatSnapName(2, 10))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			for range 2 {
				engine, err := Open(t.Context(), f.cfg)
				require.ErrorContains(t, err, "unsupported received snapshot metadata")
				require.Nil(t, engine)
			}
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
		})
	}
}

func TestLocalCaptureWaitsForSameIndexLease(t *testing.T) {
	f := newOwnershipFixture(t, false)
	e := f.e
	index := e.applied + 1
	lease := e.newReceivedLeaseLocked(index)
	require.NotNil(t, lease)
	entry := testEntry(index, 1, nil)
	require.NoError(t, e.storage.Append([]*raftpb.Entry{&entry}))
	e.setApplied(index)
	e.snapshotReqCh = make(chan snapshotRequest)
	e.startSnapshotWorker()
	t.Cleanup(func() { require.NoError(t, e.stopSnapshotWorker()) })
	req, err := e.captureLocalSnapshotRequest(e.applied)
	require.NoError(t, err)
	e.snapshotReqCh <- req
	testutil.NoRecv(t, e.snapshotResCh, 50*time.Millisecond, "capture discarded while receive owns path")
	require.Zero(t, f.fsm.probe.closes.Load())
	e.finishReceivedLease(lease, false)
	result := testutil.Recv(t, e.snapshotResCh, time.Second, "publication after lease release")
	require.NoError(t, result.err)
	require.EqualValues(t, 1, f.fsm.probe.writes.Load())
	require.EqualValues(t, 1, f.fsm.probe.closes.Load())
	require.FileExists(t, fsmSnapPath(e.fsmSnapDir, req.index))
}

func TestReceivedDuplicateConfStateBeforeStep(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.e.rawNode = mustRawNode(t, f.e.storage, 1)
	before := f.e.rawNode.BasicStatus()
	state := f.snapshot.Metadata.ConfState
	state.Voters = append(state.Voters, state.Voters[0])
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(2), Snapshot: f.snapshot}
	require.Error(t, validateReceivedMetadata(f.snapshot))
	f.e.handleStep(msg)
	require.NoError(t, f.e.Err())
	require.Equal(t, before.GetTerm(), f.e.rawNode.BasicStatus().GetTerm())
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}

func TestReceivedZeroIndexHeaderBeforeBody(t *testing.T) {
	header := receivedChunk(t, 0, nil)
	header.Final = false
	stream := &testSendSnapshotServer{chunks: []*pb.EtcdRaftSnapshotChunk{header, {Chunk: []byte("x"), Final: true}}}
	transport := &GRPCTransport{fsmSnapDir: t.TempDir(), snapshotReceiveSem: make(chan struct{}, 1)}
	require.ErrorIs(t, transport.SendSnapshot(stream), errSnapshotMetadataNil)
	require.Equal(t, 1, stream.index)
}

func TestReceivedUnsupportedPendingPredecessor(t *testing.T) {
	smallReceivedWAL(t)
	for _, tc := range receivedFieldCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			s := raftTestSnapshot(2, 1, []uint64{1, 2, 3}, []byte("before"))
			tc.message(&s).ProtoReflect().SetUnknown([]byte{0x78, 7})
			require.NoError(t, f.e.persist.SaveSnap(&s))
			require.NoError(t, f.e.storage.ApplySnapshot(&s))
			require.NoError(t, f.e.persist.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(2)}, nil))
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			paths := []string{filepath.Join(f.cfg.DataDir, receivedPendingName), filepath.Join(f.cfg.DataDir, snapDirName, r.Descriptor), filepath.Join(f.cfg.DataDir, snapDirName, r.Before.name())}
			// Exercise an interrupted normalization as well as canonical descriptors.
			if tc.name == "metadata" {
				backup := paths[2] + pipelineSnapshotBackupSuffix
				require.NoError(t, os.Rename(paths[2], backup))
				paths[2] = backup
			}
			contents := make([][]byte, len(paths))
			for i, path := range paths {
				b, err := os.ReadFile(path)
				require.NoError(t, err)
				contents[i] = b
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				require.ErrorContains(t, err, "unsupported received snapshot metadata")
				require.Nil(t, p)
				for i, path := range paths {
					b, err := os.ReadFile(path)
					require.NoError(t, err)
					require.Equal(t, contents[i], b)
				}
			}
		})
	}
}

func TestReceivedJointConfigurationBeforeStep(t *testing.T) {
	smallReceivedWAL(t)
	f := newReceivedCutFixture(t)
	f.e.rawNode = mustRawNode(t, f.e.storage, 1)
	before := f.e.rawNode.BasicStatus()
	state := f.snapshot.Metadata.ConfState
	state.VotersOutgoing, state.Voters = state.Voters, []uint64{1, 2}
	require.NoError(t, validateReceivedMetadata(f.snapshot))
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(before.GetTerm() + 1), Snapshot: f.snapshot}
	f.e.handleStep(msg)
	require.NoError(t, f.e.Err())
	require.Equal(t, before.GetTerm(), f.e.rawNode.BasicStatus().GetTerm())
	require.True(t, f.e.lastLeaderContactAt.IsZero())
	require.NoFileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
}
