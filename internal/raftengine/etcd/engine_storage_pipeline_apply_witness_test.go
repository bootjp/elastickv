package etcd

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

// This fixture deliberately leaves the test goroutine as the sole RawNode
// owner. It complements the full run-loop fault tests with direct observation
// of the actual native task range and applied cursor, without production hooks.
func newOwnedPipelineApplyWitness(t *testing.T, fsm StateMachine) *Engine {
	t.Helper()
	prepared, err := prepareOpenState(OpenConfig{
		NodeID: 2, LocalID: "n2", DataDir: t.TempDir(), Bootstrap: true, StateMachine: fsm,
		Peers: []Peer{
			{NodeID: 1, ID: "n1", Address: "127.0.0.1:7011"},
			{NodeID: 2, ID: "n2", Address: "127.0.0.1:7012"},
		},
	})
	require.NoError(t, err)
	e := &Engine{persist: prepared.disk.Persist}
	t.Cleanup(func() {
		if p := e.storagePipeline; p != nil {
			p.stopActorsOnFailure()
			for _, actor := range []*storageWorker{p.apply, p.disk} {
				for completion := range actor.completions {
					completion.Release()
					task, ok := completion.token.(*pipelineTask)
					if ok && task != nil {
						task.retire()
					} else {
						t.Error("pipeline actor completion lost its task")
					}
				}
				<-actor.done
			}
			e.rawNode = nil
			p.failedReady = nil
			p.failedReadyPermit.Release()
			p.ledger.discard()
		}
		require.NoError(t, closePersist(e.persist))
	})
	e.nodeID, e.fsm, e.storage = 2, fsm, prepared.disk.Storage
	e.dataDir = prepared.cfg.DataDir
	e.fsmSnapDir = filepath.Join(e.dataDir, fsmSnapDirName)
	e.applied = coldStartApplied(prepared.disk)
	e.raftCutoverIndex = orInertCutover(nil)
	e.pendingProposals = map[uint64]proposalRequest{}
	e.rawNode, err = newStorageRawNode(prepared.cfg, e.storage, e.applied)
	require.NoError(t, err)
	e.storagePipeline, err = newEngineStoragePipeline(e.persist)
	require.NoError(t, err)
	e.storagePipeline.applyCursor = e.applied
	return e
}

func awaitOwnedPipelineCompletion(t *testing.T, worker *storageWorker) storageWorkCompletion {
	t.Helper()
	// This is a deadlock guard, not a storage latency assertion. Native
	// snapshot tasks checksum, write and sync a maximum-size value; a fixed
	// one-second deadline spuriously fails under race instrumentation/CI load.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	select {
	case completion, ok := <-worker.completions:
		require.True(t, ok, "actor exited without its actual completion")
		return completion
	case <-ctx.Done():
		t.Fatalf("actual pipeline actor did not complete: %v", ctx.Err())
		return storageWorkCompletion{}
	}
}

func TestEngineStoragePipelineFailedNativeApplyDoesNotAcknowledgeWholeTask(t *testing.T) {
	for _, panicApply := range []bool{false, true} {
		name := "HaltApply"
		if panicApply {
			name = "panic"
		}
		t.Run(name, func(t *testing.T) {
			runOwnedPipelineApplyFailureWitness(t, panicApply)
		})
	}
}

func runOwnedPipelineApplyFailureWitness(t *testing.T, panicApply bool) {
	t.Helper()
	failure := errors.New("native middle-entry failure")
	fsm := newPipelineFailureFSM(nil)
	fsm.failPayload, fsm.failError, fsm.panicApply = []byte("bad"), failure, panicApply
	e := newOwnedPipelineApplyWitness(t, fsm)
	p := e.storagePipeline
	done := make([]chan proposalResult, 3)
	entries := make([]*raftpb.Entry, 3)
	for i, payload := range []string{"good", "bad", "never"} {
		id, index := uint64(i+1), uint64(i+2)
		done[i] = make(chan proposalResult, 1)
		e.storePendingProposal(proposalRequest{id: id, done: done[i]})
		entries[i] = &raftpb.Entry{
			Type: entryTypePtr(raftpb.EntryNormal), Index: uint64Ptr(index), Term: uint64Ptr(2),
			Data: encodeProposalEnvelope(id, []byte(payload)),
		}
	}
	require.NoError(t, e.rawNode.Step(&raftpb.Message{
		Type: messageTypePtr(raftpb.MsgApp), From: uint64Ptr(1), To: uint64Ptr(2),
		Term: uint64Ptr(2), Index: uint64Ptr(1), LogTerm: uint64Ptr(1), Commit: uint64Ptr(4), Entries: entries,
	}))
	require.NoError(t, e.foldPipelineReady())
	require.NoError(t, p.flush())
	require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	// The owner has folded the authentic append response, but has not yet
	// submitted the apply work. Inspect the exact native task, not a counter.
	require.Len(t, p.applyDeferred, 1)
	task := p.applyDeferred[0]
	require.Len(t, task.message.Entries, 3)
	for i, entry := range task.message.Entries {
		require.Equal(t, uint64(i+2), entry.GetIndex())
	}
	require.Len(t, task.message.Responses, 1)
	response := task.message.Responses[0]
	require.Equal(t, raftpb.MsgStorageApplyResp, response.GetType())
	// v3.7 apply responses carry the acknowledged range in Entries, not Index.
	require.Len(t, response.Entries, 3)
	require.Equal(t, uint64(4), response.Entries[2].GetIndex())
	require.Equal(t, uint64(1), e.rawNode.BasicStatus().Applied)
	require.NoError(t, p.flush())
	err := e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply))
	want := failure
	if panicApply {
		want = errStorageWorkerPanic
	}
	require.ErrorIs(t, err, want)
	good := awaitPipelineFailureProposal(t, done[0])
	require.NoError(t, good.err)
	require.Equal(t, uint64(2), good.result.CommitIndex)
	require.Equal(t, "good", good.result.Response)
	requireAsyncStorageProposalPending(t, done[1])
	requireAsyncStorageProposalPending(t, done[2])
	require.Equal(t, []string{"good", "bad"}, fsm.attempted())
	require.Equal(t, uint64(2), e.AppliedIndex())
	require.Equal(t, uint64(1), e.rawNode.BasicStatus().Applied, "failed whole-task response must not reach RawNode")
	requireStorageWorkUsage(t, p.applyBudget, 0, 0)
	requireStorageWorkUsage(t, p.applyQueueBudget, 0, 0)
	// Negative control on this disposable, test-owned RawNode: deliberately
	// Step the ORIGINAL forbidden response to prove the native cursor witness
	// would detect an early whole-task acknowledgment. This is not a runtime
	// durability receipt or fabricated quorum ACK, and no more work is run.
	require.NoError(t, e.rawNode.Step(response))
	require.Equal(t, uint64(4), e.rawNode.BasicStatus().Applied)
}

func TestPipelineCommitAdvancingHeartbeatPressure(t *testing.T) {
	const count = pipelineBulkItems + 1
	fsm := &asyncStorageFSM{payload: []byte("hold"), applyEntered: make(chan uint64, 1), applyRelease: make(chan struct{}), applyReturned: make(chan struct{})}
	defer fsm.unblock()
	e := newOwnedPipelineApplyWitness(t, fsm)
	p := e.storagePipeline
	entries := nativeReceivedEntries(2, count+1, 2)
	for _, entry := range entries {
		entry.Data = encodeProposalEnvelope(0, []byte("tail"))
	}
	entries[0].Data = encodeProposalEnvelope(0, fsm.payload)
	require.NoError(t, e.rawNode.Step(commitTestAppend(1, 2, 1, 1, 1, entries...)))
	require.NoError(t, e.foldPipelineReady())
	drainHeartbeatDisk(t, e)
	p.started = true
	q := commitResponseQueues()
	e.transport = NewGRPCTransport(nil)
	defer e.transport.Close()
	e.peerDispatchers = map[uint64]*peerQueues{1: q}
	q.readIndexResp = make(chan dispatchRequest, count)
	var accepted []uint64
	send := func(index uint64) bool {
		p.updateAdmission()
		message := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), Term: uint64Ptr(2), From: uint64Ptr(1), To: uint64Ptr(2), Commit: uint64Ptr(index), Context: encodeReadContext(index)}
		err := e.enqueuePipelineStep(t.Context(), message)
		if errors.Is(err, errStepQueueFull) {
			return false
		}
		require.NoError(t, err)
		select {
		case input := <-p.priority:
			require.NoError(t, e.consumePipelineIngress(input))
		case input := <-p.bulk:
			require.NoError(t, e.consumePipelineIngress(input))
		default:
			t.Fatal("accepted heartbeat missing from ingress")
		}
		accepted = append(accepted, index)
		drainHeartbeatDisk(t, e)
		require.NoError(t, p.flush())
		return true
	}
	require.True(t, send(2))
	require.EqualValues(t, 2, testutil.Recv(t, fsm.applyEntered, 5*time.Second, "first FSM apply"))
	for index := uint64(3); index <= count+1; index++ {
		send(index)
	}
	checkCommitResponseQueues(t, q)
	require.NoError(t, p.firstFailure(nil))
	fsm.unblock()
	drainHeartbeatApply(t, e)
	if e.rawNode.BasicStatus().GetCommit() < count+1 {
		require.True(t, send(count+1), "retry after apply drains")
		drainHeartbeatApply(t, e)
	}
	require.EqualValues(t, count+1, e.applied)
	require.Len(t, fsm.Applied(), count)
	var replied []uint64
	for len(q.readIndexResp) > 0 {
		req := <-q.readIndexResp
		require.Equal(t, raftpb.MsgHeartbeatResp, req.msg.GetType())
		index, ok := decodeReadContext(req.msg.Context)
		replied = append(replied, index)
		require.True(t, ok)
		require.NoError(t, req.Close())
	}
	require.Equal(t, accepted, replied)
	require.EqualValues(t, count+1, replied[len(replied)-1])
	requireStorageWorkUsage(t, p.applyBudget, 0, 0)
}

func drainHeartbeatDisk(t *testing.T, e *Engine) {
	t.Helper()
	p := e.storagePipeline
	for p.diskOutstanding > 0 {
		require.NoError(t, p.flush())
		require.NoError(t, e.completePipelineDisk(awaitOwnedPipelineCompletion(t, p.disk)))
	}
}

func drainHeartbeatApply(t *testing.T, e *Engine) {
	t.Helper()
	p := e.storagePipeline
	for p.applyOutstanding > 0 {
		require.NoError(t, p.flush())
		require.NoError(t, e.completePipelineApply(awaitOwnedPipelineCompletion(t, p.apply)))
	}
}
