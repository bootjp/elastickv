package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestAppliedConfigurationUsesSelectedMachine(t *testing.T) {
	t.Parallel()
	first := &configPhaseFSM{configurationIndex: 11, visit: func(string) error { return nil }}
	second := &configPhaseFSM{visit: func(string) error { return nil }}
	candidate := &configPhaseFSM{configurationIndex: 23}
	e := &Engine{fsm: first}
	index, ok := e.AppliedConfigurationIndex()
	require.True(t, ok)
	require.Equal(t, uint64(11), index)
	e.fsm = second
	index, ok = e.AppliedConfigurationIndex()
	require.False(t, ok)
	require.Zero(t, index)
	require.NoError(t, e.recordFSMConfiguration(17, raftpb.ConfState{}))
	index, ok = e.AppliedConfigurationIndex()
	require.True(t, ok)
	require.Equal(t, uint64(17), index)
	require.Equal(t, uint64(11), first.AppliedConfigurationIndex())
	require.Equal(t, uint64(23), candidateNativeConfiguration(candidate, &raftpb.ConfState{}, nil).Index)

	e.fsm = &testStateMachine{}
	require.NoError(t, e.recordFSMConfiguration(31, raftpb.ConfState{}))
	index, ok = e.AppliedConfigurationIndex()
	require.False(t, ok)
	require.Zero(t, index)
	require.Equal(t, uint64(17), second.AppliedConfigurationIndex())
}

type namespaceProofOnly struct {
	StateMachine
	raftengine.NamespaceConfigurationAware
}

func TestAppliedConfigurationProofDistinguishesMissingAndZero(t *testing.T) {
	t.Parallel()
	proof := &recoveryProofFSM{}
	e := &Engine{fsm: namespaceProofOnly{StateMachine: proof, NamespaceConfigurationAware: proof}}
	_, err := e.provenSnapshotConfigurationIndex(12)
	require.ErrorContains(t, err, "lacks applied configuration proof")
	e.fsm = proof
	_, err = e.provenSnapshotConfigurationIndex(12)
	require.ErrorContains(t, err, "configuration index is inconsistent")
	require.NoError(t, e.recordFSMConfiguration(9, raftpb.ConfState{Voters: []uint64{1, 2}}))
	index, err := e.provenSnapshotConfigurationIndex(12)
	require.NoError(t, err)
	require.Equal(t, uint64(9), index)
}
