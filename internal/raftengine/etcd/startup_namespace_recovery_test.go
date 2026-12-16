package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestCommittedNamespaceConfigurationRequiresConfirmedConfChange(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		commit     uint64
		lastChange bool
		wantError  bool
	}{
		{name: "confirmed change", commit: 3, lastChange: true},
		{name: "unconfirmed change", commit: 2, lastChange: true, wantError: true},
		{name: "data entry at configuration index", commit: 3, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			snapshot := raftTestSnapshot(1, 1, []uint64{1}, []byte("base"))
			storage := etcdraft.NewMemoryStorage()
			require.NoError(t, storage.ApplySnapshot(&snapshot))
			last := &raftpb.Entry{Index: proto.Uint64(3), Term: proto.Uint64(1)}
			if tc.lastChange {
				change := &raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(2)}
				data, err := proto.Marshal(change)
				require.NoError(t, err)
				last.Type, last.Data = raftpb.EntryConfChange.Enum(), data
			}
			require.NoError(t, storage.Append([]*raftpb.Entry{
				{Index: proto.Uint64(2), Term: proto.Uint64(1)}, last,
			}))
			storage.SetHardState(&raftpb.HardState{Commit: proto.Uint64(tc.commit)})
			disk := &diskState{Storage: storage, EffectiveApplied: 3}
			state, err := committedNamespaceConfiguration(disk, &snapshot, 3)
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []uint64{1}, state.GetVoters())
			require.Equal(t, []uint64{2}, state.GetLearners())
		})
	}
}

func TestUnprotectedWaitingLearnerAppliesReceivedConfigurationTail(t *testing.T) {
	t.Parallel()
	entry := raftpb.Entry{Index: proto.Uint64(11), Term: proto.Uint64(2),
		Type: raftpb.EntryConfChange.Enum()}
	after := raftengine.NativeConfiguration{Index: 11, Voters: []uint64{1, 2}}
	candidate := &recoveryProofFSM{}
	e := &Engine{recoveredIdentity: &WALIdentity{}}
	e.awaitingMVCCLearner.Store(&mvccWaitingLearner{})
	require.NoError(t, e.applyReceivedCandidateConfiguration(candidate, entry, raftengine.NativeConfiguration{}, after))
	require.Equal(t, uint64(11), candidate.AppliedConfigurationIndex())
	e.awaitingMVCCLearner.Store(nil)
	require.ErrorIs(t, e.applyReceivedCandidateConfiguration(candidate, entry, raftengine.NativeConfiguration{}, after),
		raftengine.ErrNativeAdmissionDenied)
}
