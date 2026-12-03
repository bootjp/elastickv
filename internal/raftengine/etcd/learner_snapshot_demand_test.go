package etcd

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCatchUpSnapshotDemandAfterLearnerRemoval(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		otherNeedsSync bool
	}{
		{name: "removed learner was the only recipient"},
		{name: "another learner still needs a snapshot", otherNeedsSync: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const snapshotIndex, firstAddIndex, secondAddIndex, removeIndex = 100, 101, 102, 103
			storage := etcdraft.NewMemoryStorage()
			snapshot := raftTestSnapshot(snapshotIndex, 1, []uint64{1}, nil)
			require.NoError(t, storage.ApplySnapshot(&snapshot))
			hardState := testHardState(1, snapshotIndex)
			require.NoError(t, storage.SetHardState(&hardState))
			raw := mustRawNode(t, storage, 1)
			require.NoError(t, raw.Campaign())
			for raw.HasReady() {
				ready := raw.Ready()
				require.NoError(t, storage.Append(ready.Entries))
				raw.Advance(ready)
			}
			require.Equal(t, etcdraft.StateLeader, raw.BasicStatus().RaftState)

			engine := &Engine{
				storage: storage, rawNode: raw, applied: removeIndex,
				peers:         map[uint64]Peer{1: {NodeID: 1}, 2: {NodeID: 2}, 3: {NodeID: 3}},
				snapshotReqCh: make(chan snapshotRequest, 1),
			}
			require.NoError(t, engine.ensureSnapshotConfigurationHistory())
			for offset, index := range []uint64{firstAddIndex, secondAddIndex} {
				learners := []uint64{2, 3}[:offset+1]
				require.NoError(t, engine.recordSnapshotConfiguration(configApplyPlan{
					index: index, confState: raftpb.ConfState{Voters: []uint64{1}, Learners: learners},
				}))
				engine.setConfigIndex(index)
				if offset == 0 || tc.otherNeedsSync {
					require.True(t, engine.deferSnapshotForNewMember(raftpb.Message{
						Type: messageTypePtr(raftpb.MsgSnap), To: uint64Ptr(learners[offset]), Snapshot: &snapshot,
					}))
				}
			}

			engine.snapshotRetryAt = time.Now().Add(time.Hour)
			catchUp, due := engine.localSnapshotDue(snapshotIndex)
			require.True(t, catchUp)
			require.False(t, due, "generation must wait for the retry delay")

			require.NoError(t, engine.recordSnapshotConfiguration(configApplyPlan{
				index: removeIndex, confState: raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{3}},
			}))
			catchUp, due = engine.localSnapshotDue(snapshotIndex)
			require.Equal(t, tc.otherNeedsSync, catchUp)
			require.False(t, due, "a remaining recipient must retain the retry delay")

			engine.snapshotRetryAt = time.Time{}
			catchUp, due = engine.localSnapshotDue(snapshotIndex)
			require.Equal(t, tc.otherNeedsSync, catchUp)
			require.Equal(t, tc.otherNeedsSync, due)
			catchUp, due = engine.localSnapshotDue(secondAddIndex)
			require.False(t, catchUp, "the published snapshot covers existing demand")
			require.False(t, due)
		})
	}
}
