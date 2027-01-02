package etcd

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type committedQuorumWrite struct {
	engine *Engine
	data   []byte
	first  quorumWriteReceipt
	second quorumWriteReceipt
	result chan proposalResult
}

func newCommittedQuorumWrite(t *testing.T) committedQuorumWrite {
	t.Helper()
	const leader, first, second, proposalID, configuration = 1, 2, 3, 1, 7
	storage := etcdraft.NewMemoryStorage()
	require.NoError(t, storage.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(1), Term: proto.Uint64(1),
		ConfState: &raftpb.ConfState{Voters: []uint64{leader, first, second}},
	}}))
	require.NoError(t, storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}))
	raw, err := etcdraft.NewRawNode(&etcdraft.Config{
		ID: leader, ElectionTick: defaultElectionTick, HeartbeatTick: defaultHeartbeatTick,
		Storage: storage, MaxInflightMsgs: defaultMaxInflightMsg, MaxSizePerMsg: defaultMaxSizePerMsg,
	})
	require.NoError(t, err)
	persistReady := func() {
		ready := raw.Ready()
		require.NoError(t, storage.Append(ready.Entries))
		if !etcdraft.IsEmptyHardState(ready.HardState) {
			require.NoError(t, storage.SetHardState(ready.HardState))
		}
		raw.Advance(ready)
	}
	require.NoError(t, raw.Campaign())
	persistReady()
	term := raw.BasicStatus().GetTerm()
	require.NoError(t, raw.Step(&raftpb.Message{
		Type: raftpb.MsgVoteResp.Enum(), From: proto.Uint64(first), To: proto.Uint64(leader), Term: proto.Uint64(term),
	}))
	require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)
	persistReady()
	applied, err := storage.LastIndex()
	require.NoError(t, err)
	require.NoError(t, raw.Step(&raftpb.Message{
		Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(first), To: proto.Uint64(leader),
		Term: proto.Uint64(term), Index: proto.Uint64(applied),
	}))
	require.Equal(t, applied, raw.BasicStatus().GetCommit())
	persistReady()

	payload := []byte("acknowledged payload")
	data := encodeProposalEnvelope(proposalID, payload)
	require.NoError(t, raw.Propose(data))
	index := applied + 1
	for _, peer := range []uint64{first, second} {
		require.NoError(t, raw.Step(&raftpb.Message{
			Type: raftpb.MsgAppResp.Enum(), From: proto.Uint64(peer), To: proto.Uint64(leader),
			Term: proto.Uint64(term), Index: proto.Uint64(index),
		}))
	}
	require.Equal(t, index, raw.BasicStatus().GetCommit())

	voters := make(map[uint64]mvccWALRecoveryBinding)
	for _, peer := range []uint64{leader, first, second} {
		voters[peer] = mvccWALRecoveryBinding{Group: 1, Replica: peer, Lineage: [16]byte{1}, Generation: [16]byte{byte(peer)}}
	}
	result := make(chan proposalResult, 1)
	e := &Engine{
		nodeID: leader, rawNode: raw, storage: storage,
		pendingProposals: map[uint64]proposalRequest{
			proposalID: {ctx: t.Context(), id: proposalID, payloadDigest: sha256.Sum256(payload), done: result},
		},
		storagePipeline: &engineStoragePipeline{
			started: true,
			quorumWrites: quorumWriteState{
				link: &quorumWriteLink{voters: voters},
				candidates: map[uint64]quorumWriteCandidate{
					index: {id: proposalID, term: term, configuration: configuration, digest: sha256.Sum256(data), payload: sha256.Sum256(payload)},
				},
				published: make(map[uint64][sha256.Size]byte),
			},
		},
	}
	e.setApplied(applied)
	e.configIndex.Store(configuration)
	receipt := func(peer uint64) quorumWriteReceipt {
		return quorumWriteReceipt{
			Peer: peer, Leader: leader, Index: index, Term: term, Configuration: configuration,
			Binding: voters[peer], Digest: sha256.Sum256(data),
		}
	}
	return committedQuorumWrite{engine: e, data: data, first: receipt(first), second: receipt(second), result: result}
}

func (f committedQuorumWrite) requireSuccess(t *testing.T) {
	t.Helper()
	require.Len(t, f.result, 1)
	result := <-f.result
	require.NoError(t, result.err)
	require.NotNil(t, result.result)
	require.Equal(t, f.first.Index, result.result.CommitIndex)
	require.Nil(t, result.result.Response)
}

func TestQuorumWriteReceiptMatchesExactEntry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*quorumWriteReceipt)
	}{
		{"entry digest", func(r *quorumWriteReceipt) { r.Digest[0] ^= 1 }},
		{"WAL generation", func(r *quorumWriteReceipt) { r.Binding.Generation[0] ^= 1 }},
		{"configuration", func(r *quorumWriteReceipt) { r.Configuration++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("invalid receipt first", func(t *testing.T) {
				f := newCommittedQuorumWrite(t)
				bad := f.first
				tc.change(&bad)
				f.engine.receiveQuorumWrite(bad)
				require.Zero(t, f.engine.storagePipeline.quorumWrites.candidates[bad.Index].witness)
				f.engine.receiveQuorumWrite(f.second)
				require.Len(t, f.result, 0, "only the second sender has matched the entry")
				f.engine.receiveQuorumWrite(f.first)
				f.requireSuccess(t)
			})
			t.Run("valid receipt first", func(t *testing.T) {
				f := newCommittedQuorumWrite(t)
				bad := f.first
				tc.change(&bad)
				f.engine.receiveQuorumWrite(f.second)
				f.engine.receiveQuorumWrite(bad)
				require.Len(t, f.result, 0, "an invalid receipt cannot complete the quorum")
				require.Equal(t, f.second.Peer, f.engine.storagePipeline.quorumWrites.candidates[bad.Index].witness)
				f.engine.receiveQuorumWrite(f.first)
				f.requireSuccess(t)
			})
		})
	}
}

func TestQuorumWriteDivergenceBlocksAppliedPublication(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*normalApplyReceipt)
		wantErr bool
	}{
		{"matching result advances", func(*normalApplyReceipt) {}, false},
		{"different result", func(r *normalApplyReceipt) { r.response = errors.New("local apply rejected the write") }, true},
		{"different entry", func(r *normalApplyReceipt) { r.data = encodeProposalEnvelope(1, []byte("different payload")) }, true},
		{"uncertified success", func(r *normalApplyReceipt) { r.shareQuorumSuccess = false }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCommittedQuorumWrite(t)
			before := f.engine.AppliedIndex()
			acknowledgements := 0
			f.engine.phases.QuorumWriteAcknowledged = func() { acknowledgements++ }
			f.engine.receiveQuorumWrite(f.first)
			f.engine.receiveQuorumWrite(f.first)
			require.Zero(t, acknowledgements)
			f.engine.receiveQuorumWrite(f.second)
			f.requireSuccess(t)
			f.engine.receiveQuorumWrite(f.second)
			require.Equal(t, 1, acknowledgements)
			receipt := normalApplyReceipt{index: f.first.Index, data: f.data, shareQuorumSuccess: true}
			tc.change(&receipt)
			err := f.engine.publishPipelineReceipts([]normalApplyReceipt{receipt})
			if tc.wantErr {
				require.ErrorContains(t, err, "local MVCC result differs from quorum write receipt")
				require.Equal(t, before, f.engine.AppliedIndex())
				return
			}
			require.NoError(t, err)
			require.Equal(t, f.first.Index, f.engine.AppliedIndex())
		})
	}
}
