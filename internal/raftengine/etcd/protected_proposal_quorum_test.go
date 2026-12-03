package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestProtectedProposalTurnUsesDurableFollowerResponse(t *testing.T) {
	e, admission := newProposalTurnEngine(t)
	for _, queues := range e.peerDispatchers {
		for _, lane := range []chan dispatchRequest{queues.normal, queues.heartbeat, queues.election, queues.heartbeatResp, queues.readIndexResp} {
			for len(lane) != 0 {
				closeDispatchRequest(<-lane)
			}
		}
	}
	_, configuration, err := e.storage.InitialState()
	require.NoError(t, err)
	term, err := e.storage.Term(e.applied)
	require.NoError(t, err)
	followerStorage := etcdraft.NewMemoryStorage()
	snapshot := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: uint64Ptr(e.applied), Term: &term, ConfState: configuration,
	}}
	require.NoError(t, followerStorage.ApplySnapshot(snapshot))
	require.NoError(t, followerStorage.SetHardState(&raftpb.HardState{
		Term: uint64Ptr(e.nativeState().Term), Commit: uint64Ptr(e.applied),
	}))
	follower := mustRawNode(t, followerStorage, 2)
	followerDisk := proposalTurnWAL(t)
	require.NoError(t, followerDisk.SaveSnap(snapshot))
	first, _ := turnProposal(t, e, admission, "data-first")
	second, _ := turnProposal(t, e, admission, "data-second")
	e.proposeCh <- first
	e.proposeCh <- second
	turnOwnerEvent(t, e)
	require.NoError(t, e.drainReady())
	queue := e.peerDispatchers[2].normal
	require.NotEmpty(t, queue)
	for len(queue) != 0 {
		request := <-queue
		require.NoError(t, follower.Step(&request.msg))
		closeDispatchRequest(request)
	}
	ready := follower.Ready()
	require.Len(t, ready.Entries, 2)
	durable := make(chan error, 1)
	go func() { durable <- followerDisk.Save(ready.HardState, ready.Entries) }()
	release := false
	defer func() {
		if !release {
			close(followerDisk.release)
		}
	}()
	require.Equal(t, []uint64{3, 4}, <-followerDisk.entered)
	require.Empty(t, first.done)
	require.Empty(t, second.done)
	require.Equal(t, uint64(2), e.rawNode.BasicStatus().GetCommit())
	close(followerDisk.release)
	release = true
	require.NoError(t, <-durable)
	require.NoError(t, followerStorage.Append(ready.Entries))
	if !etcdraft.IsEmptyHardState(ready.HardState) {
		require.NoError(t, followerStorage.SetHardState(ready.HardState))
	}
	var responses []uint64
	for _, message := range ready.Messages {
		if message.GetType() == raftpb.MsgAppResp {
			require.False(t, message.GetReject())
			responses = append(responses, message.GetIndex())
		}
		require.NoError(t, e.rawNode.Step(message))
	}
	require.Equal(t, []uint64{3, 4}, responses, "use the real follower's responses, not constructed ACKs")
	follower.Advance(ready)
	require.NoError(t, e.drainReady())
	for i, request := range []proposalRequest{first, second} {
		result, resultErr := e.nativeProposalResult(request.ctx, <-request.done)
		require.NoError(t, resultErr)
		require.Equal(t, uint64(i+3), result.CommitIndex)
		require.Equal(t, string(request.payload), result.Response)
	}
}

func TestProtectedProposalTurnStepdownDistinguishesUnsubmitted(t *testing.T) {
	e, admission := newProposalTurnEngine(t)
	first, _ := turnProposal(t, e, admission, "data-first")
	deferred, _ := turnProposal(t, e, admission, "data-"+string(make([]byte, maxProposalTurnBytes)))
	e.proposeCh <- first
	e.proposeCh <- deferred
	turnOwnerEvent(t, e)
	require.NotNil(t, e.pendingProtectedBatchEvent)
	require.Equal(t, deferred.id, e.pendingProtectedBatchEvent.proposal.id)
	require.NoError(t, e.drainReady())
	require.Empty(t, first.done)
	require.Empty(t, deferred.done)
	require.NoError(t, e.rawNode.Step(&raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: uint64Ptr(2), To: uint64Ptr(1), Term: uint64Ptr(3),
	}))
	require.NoError(t, e.drainReady())
	require.Nil(t, e.pendingProtectedBatchEvent)
	require.ErrorIs(t, (<-first.done).err, raftengine.ErrLeadershipLost)
	result := <-deferred.done
	require.ErrorIs(t, result.err, raftengine.ErrNotLeader)
	require.NotErrorIs(t, result.err, raftengine.ErrLeadershipLost)
	require.Nil(t, result.result)
}

func TestProtectedProposalTurnFailedSaveDoesNotComplete(t *testing.T) {
	for _, afterWrite := range []bool{false, true} {
		name := "before-write"
		if afterWrite {
			name = "after-write"
		}
		t.Run(name, func(t *testing.T) {
			e, admission := newProposalTurnEngine(t)
			first, _ := turnProposal(t, e, admission, "data-first")
			second, _ := turnProposal(t, e, admission, "data-second")
			failure := errors.New("injected proposal-turn Save failure")
			gate := proposalTurnWAL(t)
			gate.failure, gate.afterWrite = failure, afterWrite
			close(gate.release)
			e.persist = gate
			e.proposeCh <- first
			e.proposeCh <- second
			turnOwnerEvent(t, e)
			require.ErrorIs(t, e.drainReady(), failure)
			require.Empty(t, first.done)
			require.Empty(t, second.done)
			e.failPending(failure)
			for _, request := range []proposalRequest{first, second} {
				result := <-request.done
				require.ErrorIs(t, result.err, failure)
				require.Nil(t, result.result)
			}
		})
	}
}
