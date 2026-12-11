package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Owner-boundary cases, including shapes normally rejected at ingress.
// Sample the explicit invalidation inside the mutation, before the deferred
// Observe can independently retire the generation on a term/role change.
func TestSyncIgnoredSnapshotConservativeGuards(t *testing.T) {
	cluster := newInflightCluster(t, 0, func(e *Engine) { e.snapshotEvery = 1 })
	leader, follower, other := cluster.voters(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, cluster.writer(t, leader)(ctx, 0, []byte("checkpoint")))
	cut := leader.engine.AppliedIndex()
	var checkpoint *raftpb.Snapshot
	require.Eventually(t, func() bool {
		var err error
		checkpoint, err = leader.engine.storage.Snapshot()
		return err == nil && checkpoint.GetMetadata().GetIndex() >= cut && isSnapshotToken(checkpoint.Data)
	}, 5*time.Second, time.Millisecond)
	for _, name := range []string{
		"higher-message-term", "zero-message-term", "other-sender", "wrong-destination",
		"no-leader", "campaigning", "no-snapshot", "no-metadata", "missing-index",
		"zero-index", "zero-metadata-term", "no-conf-state", "empty-voters",
		"duplicate-voter", "pending-configuration", "snapshot-transition", "accepted-restore",
		"covered-at-commit", "receipt-denied", "pending-ready",
	} {
		t.Run(name, func(t *testing.T) {
			checkIgnoredSnapshotGuard(t, name, checkpoint, leader, follower, other)
		})
	}
}

func checkIgnoredSnapshotGuard(t *testing.T, name string, checkpoint *raftpb.Snapshot, leader, follower, other *inflightMember) {
	t.Helper()
	index, term := checkpoint.Metadata.GetIndex(), checkpoint.Metadata.GetTerm()
	eligible := name == "covered-at-commit" || name == "receipt-denied"
	e := identityElectionEngine(t, follower.peer.NodeID)
	e.nativeConfigurationIndex = e.currentConfigIndex()
	if name != "accepted-restore" {
		require.NoError(t, e.storage.ApplySnapshot(checkpoint))
		e.storage.SetHardState(&raftpb.HardState{Term: proto.Uint64(term), Commit: proto.Uint64(index)})
		e.applied = index
		e.appliedIndex.Store(index)
		e.rawNode = mustRawNode(t, e.storage, e.nodeID)
	}
	m := raftpb.Message{Type: raftpb.MsgSnap.Enum(), To: proto.Uint64(e.nodeID), From: proto.Uint64(leader.peer.NodeID),
		Term: proto.Uint64(term), Snapshot: proto.CloneOf(checkpoint)}
	if eligible {
		m.Term = proto.Uint64(term + 1) // The current leader can send an older checkpoint.
	}
	if name != "no-leader" {
		require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), To: m.To, From: m.From, Term: m.Term}))
	}
	if name != "pending-ready" {
		require.NoError(t, e.drainReady())
		require.False(t, e.rawNode.HasReady())
	}
	mutateIgnoredSnapshotEnvelope(name, &m, term, other.peer.NodeID)
	mutateIgnoredSnapshotMetadata(name, &m)
	mutateIgnoredSnapshotAuthority(t, name, e)
	a := &recordingAdmission{}
	e.nativeAdmission = a
	require.Equal(t, eligible, e.coveredSyncSnapshot(&m))
	request := &raftengine.NativeRequest{Operation: raftengine.NativePeerStep, SessionGeneration: 1}
	called := false
	// Inspect the actual Step before the owner consumes and advances its Ready.
	stepped := e.stepSelectedMessage(m, request, func(step func() error) error {
		called = true
		if name == "receipt-denied" {
			return peersession.ErrDenied
		}
		err := step()
		require.Equal(t, !eligible, a.suspended, "forced invalidation must match the owner predicate")
		return err
	}, e.rawNode.HasReady())
	require.True(t, called)
	require.Equal(t, []raftengine.NativeRequest{*request}, a.checks)
	if name == "accepted-restore" {
		require.True(t, proto.Equal(checkpoint, e.rawNode.Ready().Snapshot))
	}
	if eligible {
		require.Equal(t, name == "covered-at-commit", stepped)
		requireIgnoredSnapshotResponse(t, e.rawNode.Ready(), &m, index, stepped)
	}
}

func requireIgnoredSnapshotResponse(t *testing.T, rd etcdraft.Ready, input *raftpb.Message, index uint64, stepped bool) {
	t.Helper()
	require.True(t, etcdraft.IsEmptySnap(rd.Snapshot))
	found := false
	for _, msg := range rd.Messages {
		if msg.GetType() != raftpb.MsgAppResp {
			continue
		}
		require.Equal(t, input.GetFrom(), msg.GetTo())
		require.Equal(t, input.GetTerm(), msg.GetTerm())
		require.Equal(t, index, msg.GetIndex())
		require.False(t, msg.GetReject())
		found = true
	}
	require.Equal(t, stepped, found, "covered Step owes the current-commit MsgAppResp")
}

func mutateIgnoredSnapshotEnvelope(name string, m *raftpb.Message, term, other uint64) {
	switch name {
	case "higher-message-term":
		m.Term = proto.Uint64(term + 1)
	case "zero-message-term":
		m.Term = proto.Uint64(0)
	case "other-sender":
		m.From = proto.Uint64(other)
	case "wrong-destination":
		m.To = proto.Uint64(other)
	case "no-snapshot":
		m.Snapshot = nil
	case "no-metadata":
		m.Snapshot.Metadata = nil
	}
}

func mutateIgnoredSnapshotMetadata(name string, m *raftpb.Message) {
	switch name {
	case "missing-index":
		m.Snapshot.Metadata.Index = nil
	case "zero-index":
		m.Snapshot.Metadata.Index = proto.Uint64(0)
	case "zero-metadata-term":
		m.Snapshot.Metadata.Term = proto.Uint64(0)
	case "no-conf-state":
		m.Snapshot.Metadata.ConfState = nil
	case "empty-voters":
		m.Snapshot.Metadata.ConfState.Voters = nil
	case "duplicate-voter":
		m.Snapshot.Metadata.ConfState.Voters = []uint64{1, 2, 2}
	}
}

func mutateIgnoredSnapshotAuthority(t *testing.T, name string, e *Engine) {
	t.Helper()
	switch name {
	case "no-leader":
		require.Zero(t, e.rawNode.BasicStatus().Lead)
	case "campaigning":
		require.NoError(t, e.rawNode.Campaign())
		require.NotEqual(t, etcdraft.StateFollower, e.rawNode.BasicStatus().RaftState)
	case "pending-configuration":
		e.pendingConfChangeIndex.Store(2)
	case "snapshot-transition":
		e.snapshotTransition.Store(true)
	}
}
