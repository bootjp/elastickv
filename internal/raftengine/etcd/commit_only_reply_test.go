package etcd

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type commitReplyFSM struct {
	testStateMachine
	onApply func() any
}

func (f *commitReplyFSM) Apply([]byte) any { return f.onApply() }

func TestCommitOnlyReplyWaitsForApply(t *testing.T) {
	for _, halt := range []bool{false, true} {
		e := identityElectionEngine(t, 1)
		e.recoveredIdentity = nil
		e.raftCutoverIndex = orInertCutover(nil)
		rec := &asyncAppendRecordingStorage{}
		e.persist = rec
		entry := nativeReceivedEntries(2, 2, 2)[0]
		entry.Data = encodeProposalEnvelope(0, []byte("tail"))
		require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 1, 1, 1, entry)))
		require.NoError(t, e.drainReady())
		queue := e.peerDispatchers[2].normal
		require.Len(t, queue, 1)
		require.NoError(t, (<-queue).Close())
		rec.operations = nil
		e.fsm = &commitReplyFSM{onApply: func() any {
			require.Equal(t, []string{"save", "sync"}, rec.operations)
			require.Empty(t, queue, "commit reply escaped before FSM application")
			if halt {
				return &haltResponse{io.ErrClosedPipe}
			}
			return nil
		}}
		// A successful append and a rejected log probe share one native Ready.
		require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 2, 2, 2)))
		require.NoError(t, e.rawNode.Step(commitTestAppend(2, 1, 3, 2, 2)))
		rd := e.rawNode.Ready()
		require.Len(t, rd.Messages, 2)
		require.NotEqual(t, rd.Messages[0].GetReject(), rd.Messages[1].GetReject())
		require.Empty(t, rd.Entries)
		dispatch := e.holdSyncCommitReplies(rd)
		require.NoError(t, e.persistReady(rd))
		err := e.applyAndDispatchReady(dispatch)
		if halt {
			require.ErrorIs(t, err, io.ErrClosedPipe)
			require.EqualValues(t, 1, e.applied)
			require.Empty(t, queue)
			continue
		}
		require.NoError(t, err)
		require.EqualValues(t, 2, e.applied)
		require.Len(t, queue, len(rd.Messages))
		for _, want := range rd.Messages {
			reply := <-queue
			require.Equal(t, raftpb.MsgAppResp, want.GetType())
			require.True(t, proto.Equal(want, &reply.msg))
			require.NoError(t, reply.Close())
		}
	}
}
