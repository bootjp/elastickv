package etcd

import (
	"bytes"
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

const snapshotControlHeader = "x-test-snapshot-control"

type snapshotControl struct {
	a, b, target                                uint64
	address                                     string
	appendGate, body, step, reply, laterAppends *inflightGate
	stop                                        chan struct{}
	sentTarget                                  atomic.Bool
	dispatches, responses                       atomic.Uint64
	admittedResponse                            atomic.Bool
	finished                                    chan snapshotTurn
	replyResult                                 chan error
}

type snapshotTurn struct {
	commit                                  uint64
	readyBefore, readyAfter, contactChanged bool
}

func (s *snapshotControl) intercept(srv any, stream grpc.ServerStream, handler grpc.StreamHandler) error {
	p, ok := peer.FromContext(stream.Context())
	if !ok || p.LocalAddr == nil || p.LocalAddr.String() != s.address {
		return handler(srv, stream)
	}
	if len(metadata.ValueFromIncomingContext(stream.Context(), snapshotControlHeader)) == 0 {
		// Compaction may cause another real transfer of the same S. Keep it
		// outside B's receive slot until the schedule ends.
		select {
		case <-s.stop:
			return handler(srv, stream)
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	return handler(srv, &snapshotControlStream{ServerStream: stream, control: s})
}

type snapshotControlStream struct {
	grpc.ServerStream
	control *snapshotControl
}

func (s *snapshotControlStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if chunk, ok := m.(*pb.EtcdRaftSnapshotChunk); ok && chunk.Final {
		s.control.body.hold()
	}
	return nil
}

func (s *snapshotControlStream) SendMsg(m any) error {
	// SendAndClose follows enqueue. Hold the original RPC's result until
	// after the independent suspension, then run real reply validation.
	s.control.reply.hold()
	err := s.ServerStream.SendMsg(m)
	s.control.replyResult <- err
	return err
}

func (s *snapshotControl) dispatch(ctx context.Context, e *Engine, m raftpb.Message) error {
	if e.nodeID == s.a && m.GetTo() == s.b && m.GetType() == raftpb.MsgApp {
		s.holdAppend(&m)
	}
	if e.nodeID == s.b && m.GetTo() == s.a && m.GetType() == raftpb.MsgAppResp && !m.GetReject() && m.GetIndex() == s.target {
		s.dispatches.Add(1)
	}
	return e.transport.Dispatch(ctx, m)
}

func (s *snapshotControl) holdAppend(m *raftpb.Message) {
	// A single FIFO worker sends Appends to B. Park later Appends so an
	// ordinary duplicate ACK cannot masquerade as the snapshot response.
	if s.sentTarget.Load() {
		s.laterAppends.hold()
		return
	}
	if n := len(m.Entries); n > 0 {
		s.appendGate.hold()
		if m.Entries[n-1].GetIndex() == s.target {
			s.sentTarget.Store(true)
		}
	}
}

func (s *snapshotControl) beforeStep(e *Engine, from uint64, kind raftpb.MessageType, index uint64, reject bool) func() {
	if e.nodeID == s.b && from == s.a && kind == raftpb.MsgSnap {
		contact := e.lastLeaderContactAt
		turn := snapshotTurn{commit: e.rawNode.BasicStatus().GetCommit(), readyBefore: e.rawNode.HasReady()}
		s.step.hold()
		return func() {
			turn.contactChanged = !contact.Equal(e.lastLeaderContactAt)
			turn.readyAfter = e.rawNode.HasReady()
			s.finished <- turn
		}
	}
	if e.nodeID == s.a && from == s.b && kind == raftpb.MsgAppResp && index == s.target && !reject {
		// In this three-voter cluster a single peer response refreshes the
		// quorum clock. Only B's selected input runs between these two reads.
		before := e.ackTracker.load().Nanos()
		return func() {
			s.admittedResponse.Store(e.ackTracker.load().Nanos() > before)
			s.responses.Add(1)
		}
	}
	return nil
}

func snapshotControlCluster(t *testing.T, active *atomic.Pointer[snapshotControl], streams *sync.RWMutex) *inflightCluster {
	t.Helper()
	return newInflightCluster(t, 0, func(e *Engine) {
		if e.nodeID == 1 {
			e.snapshotEvery = 1
		}
		e.syncObserver = &syncRaftObserver{
			beforeStep: func(from uint64, kind raftpb.MessageType, index uint64, reject bool) func() {
				if s := active.Load(); s != nil {
					return s.beforeStep(e, from, kind, index, reject)
				}
				return nil
			},
			appendBytes: func(uint64, uint64, uint64, int, bool) {},
		}
		e.dispatchFn = func(ctx context.Context, r dispatchRequest) error {
			if s := active.Load(); s != nil {
				return s.dispatch(ctx, e, r.msg)
			}
			return e.transport.Dispatch(ctx, r.msg)
		}
	}, grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod != pb.EtcdRaft_SendSnapshot_FullMethodName {
			return handler(srv, stream)
		}
		streams.RLock()
		if s := active.Load(); s != nil {
			defer streams.RUnlock()
			return s.intercept(srv, stream, handler)
		}
		streams.RUnlock()
		return handler(srv, stream)
	}))
}

func persistedControlMessage(t *testing.T, a, b *inflightMember, index uint64) raftpb.Message {
	t.Helper()
	require.Eventually(t, func() bool {
		return a.engine.Status().LastSnapshotIndex == index
	}, 5*time.Second, time.Millisecond)
	source, exists, err := OpenPersistedSnapshotExport(a.dir)
	require.NoError(t, err)
	require.True(t, exists)
	defer func() { require.NoError(t, source.Close()) }()
	meta := source.Metadata()
	require.Equal(t, index, meta.Index)
	var data bytes.Buffer
	_, err = source.WriteTo(&data)
	require.NoError(t, err)
	return raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(a.peer.NodeID), To: proto.Uint64(b.peer.NodeID),
		Term: proto.Uint64(a.engine.Status().Term), Snapshot: &raftpb.Snapshot{Data: data.Bytes(),
			Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(meta.Term), ConfState: meta.ConfState}}}
}

func receivePinCount(e *Engine, index uint64) int {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return e.protectedReceivedFSMSnaps[index]
}

// Native ownership and response control. The fixture publishes recovered
// stages inline after checking the committed catalog.
func TestSyncIgnoredSnapshotQueuedReceipt(t *testing.T) {
	for _, name := range []string{"current", "revoked"} {
		t.Run(name, func(t *testing.T) { testQueuedSnapshotReceipt(t, name == "revoked") })
	}
}

func testQueuedSnapshotReceipt(t *testing.T, revoke bool) {
	var active atomic.Pointer[snapshotControl]
	var streams sync.RWMutex
	cluster := snapshotControlCluster(t, &active, &streams)
	a, b, c := cluster.voters(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if a != cluster.members[0] {
		transferInflightLeadership(t, ctx, a, cluster.members[0])
		require.Eventually(t, func() bool {
			return cluster.members[0].engine.isLeader.Load() && cluster.members[0].arbiter.Stage(1) == peersession.DataReady
		}, 5*time.Second, time.Millisecond)
		a, b, c = cluster.voters(t)
	}
	require.Same(t, cluster.members[0], a)
	write := cluster.writer(t, a)
	require.NoError(t, write(ctx, 0, []byte("warm")))
	base := a.engine.AppliedIndex()
	requireInflightReplicated(t, a, b, c, base)
	s := &snapshotControl{a: a.peer.NodeID, b: b.peer.NodeID, target: base + 2, address: b.peer.Address, stop: make(chan struct{}),
		appendGate: newInflightGate(t), body: newInflightGate(t), step: newInflightGate(t), reply: newInflightGate(t), laterAppends: newInflightGate(t),
		finished: make(chan snapshotTurn, 1), replyResult: make(chan error, 1)}
	active.Store(s)
	var sender sync.WaitGroup
	t.Cleanup(func() {
		active.Store(nil)
		cancel()
		close(s.stop)
		for _, gate := range []*inflightGate{s.body, s.step, s.reply, s.appendGate, s.laterAppends} {
			gate.open()
		}
		sender.Wait()
		// Join the selected and competing stream handlers even when client
		// cancellation returned before the server finished unwinding.
		streams.Lock()
		require.Nil(t, active.Load(), "all old stream handlers joined after schedule retirement")
		streams.Unlock()
	})
	require.NoError(t, write(ctx, 1, []byte("checkpoint")))
	s.appendGate.wait(t)
	index := a.engine.AppliedIndex()
	require.Equal(t, base+1, index)
	msg := persistedControlMessage(t, a, b, index)
	done := make(chan error, 1)
	sender.Go(func() {
		done <- a.transport.sendSnapshot(metadata.AppendToOutgoingContext(ctx, snapshotControlHeader, "1"), msg)
	})
	s.body.wait(t)
	require.Less(t, b.engine.AppliedIndex(), index)
	require.Equal(t, 1, receivePinCount(b.engine, index))
	s.appendGate.open()
	requireInflightReplicated(t, a, b, c, index)
	require.NoError(t, write(ctx, 2, []byte("past checkpoint")))
	requireInflightReplicated(t, a, b, c, s.target)
	require.Eventually(t, func() bool { return s.responses.Load() == 1 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, s.dispatches.Load())
	ticket, err := b.arbiter.Ticket(1)
	require.NoError(t, err)
	s.body.open()
	s.step.wait(t)
	s.reply.wait(t)
	path := fsmSnapPath(b.engine.fsmSnapDir, index)
	require.FileExists(t, path)
	assert.Equal(t, 1, receivePinCount(b.engine, index), "queued snapshot lost its receive pin before Step")
	if revoke {
		b.transport.peerSession.owner.SuspendGroup(1)
	}
	s.step.open()
	turn := testutil.Recv(t, s.finished, 5*time.Second, "selected snapshot owner completion")
	require.Equal(t, s.target, turn.commit)
	require.False(t, turn.readyBefore)
	require.Equal(t, !revoke, turn.contactChanged)
	require.Equal(t, !revoke, turn.readyAfter, "selected Step generated native Ready")
	require.Zero(t, receivePinCount(b.engine, index))
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	s.reply.open()
	replyErr := testutil.Recv(t, s.replyResult, 5*time.Second, "selected server reply validation")
	callErr := testutil.Recv(t, done, 5*time.Second, "selected transfer completion")
	require.NoError(t, ctx.Err(), "the schedule must finish within the caller's original deadline")
	if revoke {
		require.Error(t, replyErr)
		require.Error(t, callErr)
		require.EqualValues(t, 1, s.dispatches.Load())
		require.EqualValues(t, 1, s.responses.Load())
	} else {
		require.NoError(t, replyErr)
		require.NoError(t, callErr)
		require.Eventually(t, func() bool { return s.responses.Load() == 2 }, 5*time.Second, time.Millisecond)
		require.EqualValues(t, 2, s.dispatches.Load())
		require.True(t, s.admittedResponse.Load(), "snapshot AppResp did not enter A's receipt guard")
	}
	status := a.engine.Status()
	require.Equal(t, s.target, status.PerPeer[s.b].Match)
	require.Equal(t, s.target, status.CommitIndex)
	require.Equal(t, msg.GetTerm(), status.Term)
	after, err := b.arbiter.Ticket(1)
	require.NoError(t, err)
	require.Equal(t, ticket, after)
	got, err := b.store.GetAt(ctx, []byte("key"), 9999)
	require.NoError(t, err)
	require.Equal(t, "past checkpoint", string(got))
	t.Logf("checkpoint=%d B commit=%d contact changed=%t Ready=%t B response dispatches=%d A completed responses=%d B Match=%d A commit=%d",
		index, turn.commit, turn.contactChanged, turn.readyAfter, s.dispatches.Load(), s.responses.Load(), status.PerPeer[s.b].Match, status.CommitIndex)
}
