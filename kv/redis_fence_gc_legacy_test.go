package kv

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestLegacyRedisFenceGCWireVersion(t *testing.T) {
	cmd := store.RedisFenceGCBatch{Legacy: &store.LegacyRedisFenceBatch{ProtectionIndex: 42, EligibleMask: 1}}
	wire, err := marshalRedisFenceGC(cmd)
	require.NoError(t, err)
	require.Equal(t, []byte{raftEncodeLegacyRedisFenceGC, legacyRedisFenceGCProtectionWireVersion}, wire[:2])
	require.False(t, json.Valid(wire[1:]))
	var decoded store.RedisFenceGCBatch
	require.NoError(t, json.Unmarshal(wire[2:], &decoded))
	require.Equal(t, cmd, decoded)

	fsm := &kvFSM{}
	for _, body := range [][]byte{nil, wire[2:], prependByte(legacyRedisFenceGCProtectionWireVersion+1, wire[2:])} {
		response := fsm.applyInternalRecordGC(t.Context(), prependByte(raftEncodeLegacyRedisFenceGC, body))
		halt, ok := response.(*haltApplyResponse)
		require.True(t, ok)
		require.ErrorIs(t, halt.HaltApply(), store.ErrInvalidRedisFenceGCBatch)
	}
}

func TestLegacyRedisFenceGCRaftResumeAndConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	base := leader.group.Store.LastCommitTS()
	captureTS := base + 2
	oldKey := []byte("!redis|txn-wide-list|tenant:old")
	recreated := []byte("!redis|txn-wide-set|recreated")
	liveKeyFence := []byte("!redis|txn-wide-list|tenant:live")
	resumed := []byte("!redis|txn-wide-zset|resumed")
	require.NoError(t, redisFenceGCTestWrite(t, ctx, leader, base, captureTS, nil, []*pb.Mutation{
		{Op: pb.Op_PUT, Key: oldKey}, {Op: pb.Op_PUT, Key: recreated},
		{Op: pb.Op_PUT, Key: liveKeyFence}, {Op: pb.Op_PUT, Key: resumed},
		{Op: pb.Op_PUT, Key: []byte("!redis|str|tenant:live"), Value: []byte("live value")},
	}))
	captureIndex := leader.group.Engine.Status().AppliedIndex
	for _, node := range nodes {
		storeForNode, ok := node.group.Store.(legacyRedisFenceStore)
		require.True(t, ok)
		require.Eventually(t, func() bool { return node.group.Store.LastCommitTS() >= captureTS }, 5*time.Second, time.Millisecond)
		storeForNode.SetMinRetainedTS(captureTS)
	}
	maintenance := NewLegacyRedisFenceMaintenance(leader.fsm, leader.group)
	require.NotNil(t, maintenance)
	candidates := []store.RedisFenceRetirement{
		{Key: oldKey, CommitTS: captureTS}, {Key: recreated, CommitTS: captureTS},
		{Key: liveKeyFence, CommitTS: captureTS}, {Key: resumed, CommitTS: captureTS},
	}
	observations, err := maintenance.Inspect(ctx, captureIndex, captureTS, candidates)
	require.NoError(t, err)
	require.Equal(t, []store.LegacyRedisFenceObservation{
		{Verdict: store.LegacyRedisFenceEligible, CommitTS: captureTS},
		{Verdict: store.LegacyRedisFenceEligible, CommitTS: captureTS},
		{Verdict: store.LegacyRedisFenceProtected, CommitTS: captureTS},
		{Verdict: store.LegacyRedisFenceEligible, CommitTS: captureTS},
	}, observations)
	batch := store.LegacyRedisFenceBatch{
		PlanID: [32]byte{1}, Digest: [32]byte{2}, End: 3,
		CaptureThrough: captureTS, Candidates: candidates[:3],
	}
	requireLegacyFenceStaleProofRetries(t, ctx, leader, maintenance, captureIndex, captureTS, batch)
	requireLegacyFencePinBlocksApply(t, ctx, leader, maintenance, captureIndex, captureTS+1, batch)

	receipt, err := maintenance.Apply(ctx, captureIndex, batch)
	require.NoError(t, err)
	require.Equal(t, store.LegacyRedisFenceReceipt{Next: 3, Digest: batch.Digest, Retired: 1, Skipped: 2}, receipt)
	target := nodes[0]
	if target == leader {
		target = nodes[1]
	}
	transfer, ok := leader.group.Engine.(interface {
		TransferLeadershipToServer(context.Context, string, string) error
	})
	require.True(t, ok)
	require.NoError(t, transfer.TransferLeadershipToServer(ctx, target.peer.ID, target.peer.Address))
	target = waitRedisFenceGCLeader(t, nodes, target.peer.ID)
	newMaintenance := NewLegacyRedisFenceMaintenance(target.fsm, target.group)
	recovered, err := newMaintenance.Progress(ctx, batch.PlanID)
	require.NoError(t, err)
	require.Equal(t, receipt, recovered)
	retried, err := newMaintenance.Apply(ctx, captureIndex, batch)
	require.NoError(t, err)
	require.Equal(t, receipt, retried)
	batch.Start, batch.End, batch.Digest, batch.Candidates = 3, 4, [32]byte{3}, candidates[3:]
	recovered, err = newMaintenance.Apply(ctx, captureIndex, batch)
	require.NoError(t, err)
	require.Equal(t, store.LegacyRedisFenceReceipt{Next: 4, Digest: batch.Digest, Retired: 2, Skipped: 2}, recovered)
	requireLegacyFenceReclamation(t, ctx, target, oldKey, captureTS)
	for _, key := range [][]byte{liveKeyFence, recreated} {
		_, err := target.group.Store.GetAt(ctx, key, captureTS)
		require.NoError(t, err)
	}
}

func requireLegacyFenceStaleProofRetries(t *testing.T, ctx context.Context, leader *redisFenceGCTestNode,
	maintenance *LegacyRedisFenceMaintenance, captureIndex, captureTS uint64, batch store.LegacyRedisFenceBatch,
) {
	t.Helper()
	view, err := maintenance.settledLeader(ctx)
	require.NoError(t, err)
	prepared, _, err := maintenance.prepareLegacyRedisFenceBatch(ctx, view, captureIndex, batch)
	require.NoError(t, err)
	prepared, err = maintenance.observeLegacyRedisFenceProtection(ctx, view, prepared)
	require.NoError(t, err)
	require.EqualValues(t, 0b011, prepared.EligibleMask)

	// A logical key can appear without any change to the candidate's fence.
	require.NoError(t, redisFenceGCTestWrite(t, ctx, leader, captureTS, captureTS+1, nil, []*pb.Mutation{
		{Op: pb.Op_PUT, Key: store.SetMemberKey([]byte("recreated"), []byte("member")), Value: []byte("member")},
	}))
	_, err = submitRedisFenceGCResult(ctx, leader.group, view.Term, store.RedisFenceGCBatch{
		ConfigurationIndex: view.ConfigurationIndex, Legacy: &prepared,
	})
	require.ErrorIs(t, err, ErrRedisFenceGCUnsafe)
	receipt, err := maintenance.Progress(ctx, batch.PlanID)
	require.NoError(t, err)
	require.Zero(t, receipt.Next)
	for _, candidate := range batch.Candidates {
		present, err := leader.group.Store.CommittedVersionAt(ctx, candidate.Key, candidate.CommitTS)
		require.NoError(t, err)
		require.True(t, present)
	}
}

func requireLegacyFencePinBlocksApply(t *testing.T, ctx context.Context, leader *redisFenceGCTestNode,
	maintenance *LegacyRedisFenceMaintenance, captureIndex, pinTS uint64, batch store.LegacyRedisFenceBatch,
) {
	t.Helper()
	pin := BackupPinEntry{PinID: BackupPinID{2}, ReadTS: pinTS, Deadline: time.Now().Add(time.Minute)}
	result, err := leader.group.Engine.Propose(ctx, EncodeBackupPinEntry(pin))
	require.NoError(t, err)
	require.Nil(t, result.Response)
	observations, err := maintenance.Inspect(ctx, captureIndex, batch.CaptureThrough, batch.Candidates)
	require.NoError(t, err)
	require.Equal(t, store.LegacyRedisFenceUnknown, observations[0].Verdict)
	_, err = maintenance.Apply(ctx, captureIndex, batch)
	require.ErrorIs(t, err, ErrRedisFenceGCUnsafe)
	receipt, err := maintenance.Progress(ctx, batch.PlanID)
	require.NoError(t, err)
	require.Zero(t, receipt.Next)
	result, err = leader.group.Engine.Propose(ctx, EncodeBackupReleaseEntry(BackupReleaseEntry{PinID: pin.PinID}))
	require.NoError(t, err)
	require.Nil(t, result.Response)
}

func requireLegacyFenceReclamation(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, key []byte, ts uint64) {
	t.Helper()
	require.Equal(t, raftengine.StateLeader, node.group.Engine.Status().State)
	state := requireRedisFenceGCWorkerStore(t, node)
	page, err := state.PlanRedisFenceGC(ctx, nil, true)
	require.NoError(t, err)
	require.Contains(t, page.Candidates, store.RedisFenceRetirement{Key: key, CommitTS: ts})
	require.NoError(t, reclaimRedisFenceGCPage(ctx, node.group, state, page))
	present, err := node.group.Store.CommittedVersionAt(ctx, key, ts)
	require.NoError(t, err)
	require.False(t, present)
	require.ErrorIs(t, redisFenceGCTestWrite(t, ctx, node, ts-1, ts+2, [][]byte{key}, []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte("stale"), Value: []byte("no")},
	}), store.ErrWriteConflict)
	require.NoError(t, redisFenceGCTestWrite(t, ctx, node, ts, ts+3, [][]byte{key}, []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte("fresh"), Value: []byte("yes")},
	}))
}
