package etcd

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The first MsgApp leaves the entry stable and uncommitted. A later empty
// MsgApp at its index yields a real commit-only Ready with a peer response.
func commitTestAppend(from, to, prev, prevTerm, commit uint64, entries ...*raftpb.Entry) *raftpb.Message {
	return &raftpb.Message{Type: raftpb.MsgApp.Enum(), From: uint64Ptr(from), To: uint64Ptr(to),
		Term: uint64Ptr(2), Index: uint64Ptr(prev), LogTerm: uint64Ptr(prevTerm), Commit: uint64Ptr(commit), Entries: entries}
}

type commitTestStorage struct {
	etcdstorage.Storage
	sync func() error
}

func (s *commitTestStorage) Sync() error { return s.sync() }

func TestReceivedReadyRejectsStaleIndexOrTermBeforeRestore(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		index, term, applied, hardTerm uint64
	}{
		{"zero index", 0, 1, 0, 1},
		{"already applied", 2, 1, 2, 1},
		{"older than applied", 1, 1, 2, 1},
		{"zero snapshot term", 2, 0, 1, 1},
		{"hard state behind snapshot term", 2, 2, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := raftTestSnapshot(tc.index, tc.term, []uint64{1}, []byte("payload"))
			rd := isolatedReceivedReady(&s)
			rd.Term = uint64Ptr(tc.hardTerm)
			e := &Engine{applied: tc.applied}
			require.ErrorContains(t, e.persistReadyWithSnapshotLocked(rd), "isolate")
			require.False(t, e.snapshotRestoring.Load())
		})
	}
}

func TestCommitOnlyReadySingleSync(t *testing.T) {
	rd := etcdraft.Ready{HardState: &raftpb.HardState{Term: uint64Ptr(1), Commit: uint64Ptr(2)}}
	for _, native := range []bool{false, true} {
		rec := &asyncAppendRecordingStorage{}
		var target etcdstorage.Storage = rec
		if native {
			target = &nativeRaftStorage{Storage: rec}
		}
		require.NoError(t, persistReadyToWAL(target, rd))
		require.Equal(t, []string{"save", "sync"}, rec.operations)
	}
}

func TestCommitOnlyReadySyncBeforeAdvance(t *testing.T) {
	for _, mode := range []string{"success", "sync-error"} {
		t.Run(mode, func(t *testing.T) {
			e := identityElectionEngine(t, 1)
			fsm, ok := e.fsm.(*testStateMachine)
			require.True(t, ok)
			e.recoveredIdentity = nil
			e.raftCutoverIndex = orInertCutover(nil)
			rec := &asyncAppendRecordingStorage{}
			e.persist = rec
			entry := nativeReceivedEntries(2, 2, 2)[0]
			entry.Data = encodeProposalEnvelope(0, []byte("tail"))
			require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 1, 1, 1, entry)))
			require.NoError(t, e.drainReady())
			require.Equal(t, []string{"save"}, rec.operations, "entry-bearing Ready uses durable Save")
			replies := e.peerDispatchers[2].normal
			require.Len(t, replies, 1)
			require.NoError(t, (<-replies).Close())
			rec.operations = nil
			before := e.rawNode.BasicStatus().Applied
			e.persist = &commitTestStorage{rec, func() error {
				require.Equal(t, []string{"save"}, rec.operations)
				require.EqualValues(t, 2, rec.hardState.GetCommit())
				require.Empty(t, rec.entries)
				require.Empty(t, fsm.Applied())
				require.Empty(t, replies)
				require.Equal(t, before, e.rawNode.BasicStatus().Applied)
				if mode == "sync-error" {
					rec.fail, rec.err = "sync", io.ErrClosedPipe
				}
				return rec.Sync()
			}}
			require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 2, 2, 2)))
			err := e.drainReady()
			require.Equal(t, []string{"save", "sync"}, rec.operations)
			if mode == "sync-error" {
				require.ErrorIs(t, err, io.ErrClosedPipe)
				require.Equal(t, before, e.rawNode.BasicStatus().Applied)
				require.Empty(t, replies)
				require.Empty(t, fsm.Applied())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 2, e.rawNode.BasicStatus().Applied)
			require.Equal(t, [][]byte{[]byte("tail")}, fsm.Applied())
			require.Len(t, replies, 1)
			reply := <-replies
			require.Equal(t, raftpb.MsgAppResp, reply.msg.GetType())
			require.EqualValues(t, 2, reply.msg.GetIndex())
			require.NoError(t, reply.Close())
		})
	}
}

type commitResponseGate struct {
	*asyncAppendRecordingStorage
	saveEntered, saveRelease, syncEntered, syncRelease chan struct{}
}

func (g *commitResponseGate) Save(hs *raftpb.HardState, entries []*raftpb.Entry) error {
	close(g.saveEntered)
	<-g.saveRelease
	return g.asyncAppendRecordingStorage.Save(hs, entries)
}

func (g *commitResponseGate) Sync() error {
	close(g.syncEntered)
	<-g.syncRelease
	return g.asyncAppendRecordingStorage.Sync()
}

type commitResponseFSM struct {
	asyncStorageFSM
	fail bool
}

func (f *commitResponseFSM) Apply(data []byte) any {
	if f.fail {
		return &haltResponse{io.ErrClosedPipe}
	}
	return f.asyncStorageFSM.Apply(data)
}

func commitResponseQueues() *peerQueues {
	lane := func() chan dispatchRequest { return make(chan dispatchRequest, 8) }
	return &peerQueues{normal: lane(), heartbeat: lane(), heartbeatResp: lane(), readIndexResp: lane(), election: lane(), replication: lane(), snapshot: lane(), other: lane()}
}

func checkCommitResponseQueues(t *testing.T, q *peerQueues) {
	t.Helper()
	for _, ch := range []chan dispatchRequest{q.normal, q.heartbeat, q.heartbeatResp, q.readIndexResp, q.election, q.replication, q.snapshot, q.other} {
		require.Empty(t, ch)
	}
}

func nativeCommitResponse(t *testing.T, e *Engine, message *raftpb.Message) *raftpb.Message {
	t.Helper()
	require.NoError(t, e.stepPipelineOwner(message))
	rd := e.rawNode.Ready()
	var replies []*raftpb.Message
	for _, msg := range rd.Messages {
		for _, m := range append([]*raftpb.Message{msg}, msg.Responses...) {
			if isFollowerResponse(m.GetType()) {
				replies = append(replies, proto.CloneOf(m))
			}
		}
	}
	require.Len(t, replies, 1)
	require.NoError(t, e.routePipelineReady(rd))
	return replies[0]
}

func TestCommitOnlyReadyAsyncDiskFence(t *testing.T) {
	for _, kind := range []string{"append", "heartbeat", "read-context", "combined"} {
		for _, fail := range []string{"save", "sync", "apply", "success"} {
			t.Run(kind+"/"+fail, func(t *testing.T) { exerciseCommitResponse(t, kind, fail) })
		}
	}
}

func exerciseCommitResponse(t *testing.T, kind, fail string) {
	t.Helper()
	fsm := &commitResponseFSM{fail: fail == "apply", asyncStorageFSM: asyncStorageFSM{payload: []byte("tail"), applyEntered: make(chan uint64, 1), applyRelease: make(chan struct{}), applyReturned: make(chan struct{})}}
	defer fsm.unblock()
	e := newOwnedPipelineApplyWitness(t, fsm)
	p := e.storagePipeline
	message := prepareCommitMessage(t, e, kind)
	gate := &commitResponseGate{&asyncAppendRecordingStorage{fail: fail, err: io.ErrClosedPipe}, make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})}
	releaseSave, releaseSync := sync.OnceFunc(func() { close(gate.saveRelease) }), sync.OnceFunc(func() { close(gate.syncRelease) })
	defer releaseSave()
	defer releaseSync()
	p.persist = gate
	e.transport = NewGRPCTransport(nil)
	defer e.transport.Close()
	q := commitResponseQueues()
	e.peerDispatchers = map[uint64]*peerQueues{1: q}
	e.dispatcherLanesEnabled = true
	want := nativeCommitResponse(t, e, message)
	if kind != "combined" {
		require.Len(t, p.applyDeferred, 1)
		require.Equal(t, p.diskIssued, p.applyDeferred[0].diskFence)
	}
	require.NoError(t, p.flush())
	testutil.Closed(t, gate.saveEntered, time.Second, "commit Save")
	checkCommitResponseQueues(t, q)
	releaseSave()
	if fail != "save" {
		testutil.Closed(t, gate.syncEntered, time.Second, "commit Sync")
		require.Equal(t, []string{"save"}, gate.operations)
		checkCommitResponseQueues(t, q)
		require.Empty(t, fsm.Applied())
		releaseSync()
	}
	err := e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk))
	if fail == "save" || fail == "sync" {
		assertCommitResponseFailure(t, e, q, err)
		return
	}
	require.NoError(t, err)
	require.Equal(t, []string{"save", "sync"}, gate.operations)
	checkCommitResponseQueues(t, q)
	require.NoError(t, p.flush())
	if fail == "apply" {
		err = e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply))
		assertCommitResponseFailure(t, e, q, err)
		return
	}
	exerciseLaterCommitResponse(t, e, fsm, q, want, kind == "combined")
}

func exerciseLaterCommitResponse(t *testing.T, e *Engine, fsm *commitResponseFSM, q *peerQueues, want *raftpb.Message, pressure bool) {
	t.Helper()
	p := e.storagePipeline
	testutil.Recv(t, fsm.applyEntered, time.Second, "FSM Apply")
	checkCommitResponseQueues(t, q)
	// A second heartbeat in a separate Ready still observes the unapplied commit.
	later := &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(1), To: uint64Ptr(2), Term: uint64Ptr(2), Commit: uint64Ptr(2), Context: []byte("later-round")}
	next := nativeCommitResponse(t, e, later)
	checkCommitResponseQueues(t, q)
	if pressure {
		exerciseBlockedHeartbeatBurst(t, e, later)
		require.LessOrEqual(t, len(p.commitReplies), pipelineControlItems)
		require.ErrorIs(t, e.enqueuePipelineStep(t.Context(), *commitTestAppend(1, 2, 2, 2, 2)), errStepQueueFull)
		require.Empty(t, p.bulk)
		checkCommitResponseQueues(t, q)
		lane := e.selectDispatchLaneForMessage(q, *want)
		for len(lane) < cap(lane) {
			lane <- dispatchRequest{}
		}
	}
	fsm.unblock()
	require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	require.Equal(t, [][]byte{[]byte("tail")}, fsm.Applied())
	require.EqualValues(t, 2, e.rawNode.BasicStatus().Applied)
	if pressure {
		lane := e.selectDispatchLaneForMessage(q, *next)
		// The full append lane cannot hold the independent ReadIndex heartbeat.
		require.NotEmpty(t, lane)
		appLane := e.selectDispatchLaneForMessage(q, *want)
		for len(appLane) > 0 {
			<-appLane
		}
		require.NoError(t, e.releasePipelineCommitReplies())
		reply := testutil.Recv(t, appLane, time.Second, "original append")
		require.True(t, proto.Equal(want, &reply.msg))
		require.NoError(t, reply.Close())
		for len(lane) > 0 {
			reply := <-lane
			require.True(t, proto.Equal(next, &reply.msg))
			require.NoError(t, reply.Close())
			require.NoError(t, e.releasePipelineCommitReplies())
		}
		require.Empty(t, p.commitReplies)
		return
	}
	for _, m := range []*raftpb.Message{want, next} {
		reply := testutil.Recv(t, e.selectDispatchLaneForMessage(q, *m), time.Second, "native reply")
		require.True(t, proto.Equal(m, &reply.msg))
		require.NoError(t, reply.Close())
	}
	checkCommitResponseQueues(t, q)
}

// Fill ingress before pumping an owner turn, then fill the outbound budget
// while the FSM stays blocked. Each rejection precedes native Step.
func exerciseBlockedHeartbeatBurst(t *testing.T, e *Engine, later *raftpb.Message) {
	t.Helper()
	p := e.storagePipeline
	for round := 0; round < 3; round++ {
		for range pipelineControlItems + 1 {
			err := e.enqueuePipelineStep(t.Context(), *later)
			if err != nil {
				require.ErrorIs(t, err, errStepQueueFull)
				break
			}
		}
		for len(p.priority) > 0 {
			require.NoError(t, e.consumePipelineIngress(<-p.priority))
		}
	}
	require.ErrorIs(t, e.enqueuePipelineStep(t.Context(), *later), errStepQueueFull)
	require.Equal(t, pipelineControlItems, len(p.commitReplies))
}

func prepareCommitMessage(t *testing.T, e *Engine, kind string) *raftpb.Message {
	t.Helper()
	p := e.storagePipeline
	entry := nativeReceivedEntries(2, 2, 2)[0]
	entry.Data = encodeProposalEnvelope(0, []byte("tail"))
	if kind != "combined" {
		require.NoError(t, e.rawNode.Step(commitTestAppend(1, 2, 1, 1, 1, entry)))
		require.NoError(t, e.foldPipelineReady())
		require.NoError(t, p.flush())
		require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	}
	message := commitTestAppend(1, 2, 2, 2, 2)
	if kind == "combined" {
		message = commitTestAppend(1, 2, 1, 1, 12, entry)
	} else if kind != "append" {
		message.Type = raftpb.MsgHeartbeat.Enum()
	}
	if kind == "read-context" {
		message.Context = []byte("read-round")
	}
	return message
}

func assertCommitResponseFailure(t *testing.T, e *Engine, q *peerQueues, err error) {
	t.Helper()
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.ErrorIs(t, e.storagePipeline.firstFailure(nil), io.ErrClosedPipe)
	require.False(t, e.ReadinessState().Started)
	require.EqualValues(t, 1, e.rawNode.BasicStatus().Applied)
	checkCommitResponseQueues(t, q)
	e.closeCh = make(chan struct{})
	_, err = e.preparePipelineTurn()
	require.NoError(t, err)
	require.True(t, e.storagePipeline.actorsQuiesced)
	checkCommitResponseQueues(t, q)
}
