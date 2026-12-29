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
	e := &Engine{fsm: first, nativeConfigurationIndex: 12}
	e.configIndex.Store(12)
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
	conf := &raftpb.ConfState{Voters: []uint64{1}}
	require.Equal(t, uint64(23), candidateNativeConfiguration(candidate, conf, nil).Index)
	require.Zero(t, candidateNativeConfiguration(&configPhaseFSM{}, conf, nil).Index)
	require.Zero(t, candidateNativeConfiguration(&testStateMachine{}, conf, nil).Index)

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
	for _, tc := range []struct {
		name   string
		fsm    StateMachine
		reason string
	}{
		{"neither", &testStateMachine{}, "lacks namespace configuration proof"},
		{"index only", &configPhaseFSM{configurationIndex: 9}, "lacks namespace configuration proof"},
		{"namespace only", namespaceProofOnly{proof, proof}, "lacks applied configuration proof"},
		{"zero", proof, "configuration index is inconsistent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Engine{fsm: tc.fsm}
			index, err := e.provenSnapshotConfigurationIndex(12)
			require.ErrorContains(t, err, tc.reason)
			require.Zero(t, index)
		})
	}
	e := &Engine{fsm: proof}
	require.NoError(t, e.recordFSMConfiguration(9, raftpb.ConfState{Voters: []uint64{1, 2}}))
	index, err := e.provenSnapshotConfigurationIndex(12)
	require.NoError(t, err)
	require.Equal(t, uint64(9), index)
	index, err = e.provenSnapshotConfigurationIndex(9)
	require.NoError(t, err)
	require.Equal(t, uint64(9), index)
}

func TestAppliedConfigurationAtStartup(t *testing.T) {
	t.Parallel()
	proof := &recoveryProofFSM{}
	missing := namespaceProofOnly{proof, proof}
	peers := []Peer{{NodeID: 1, Address: "127.0.0.1:7001", Suffrage: SuffrageVoter}}
	disk := &diskState{LocalSnap: raftTestSnapshot(10, 2, []uint64{1}, []byte("base")), EffectiveApplied: 11}
	cfg := OpenConfig{
		StateMachine:          missing,
		RecoveredAdmission:    func(RecoveredState) error { return nil },
		receivedConfiguration: &receivedSnapshotConfiguration{Index: 11, Peers: peers, State: &raftpb.ConfState{Voters: []uint64{1}}},
		receivedCommit:        11,
	}
	persisted, ok := persistedPeers{Index: 11, Peers: peers}, true
	got, err := recoverOpenSnapshotPeers(&cfg, disk, peers, &persisted, &ok)
	require.ErrorContains(t, err, "protected received configuration lacks an FSM index")
	require.Nil(t, got)

	prepared := preparedOpenState{cfg: cfg, disk: disk}
	e := &Engine{fsm: missing}
	require.False(t, e.hasPostSnapshotProtectedAdd(prepared))
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "differs from authenticated suffix")
	require.Zero(t, e.currentConfigIndex())

	e.fsm = proof
	e.configIndex.Store(8)
	for _, index := range []uint64{0, 9, 10} {
		require.NoError(t, proof.RecordAppliedNamespaceConfiguration(index, []uint64{1}))
		require.False(t, e.hasPostSnapshotProtectedAdd(prepared))
		require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "differs from authenticated suffix")
		require.Equal(t, uint64(8), e.currentConfigIndex())
	}
	require.NoError(t, proof.RecordAppliedNamespaceConfiguration(11, []uint64{1}))
	cfg.StateMachine = proof
	got, err = recoverOpenSnapshotPeers(&cfg, disk, peers, &persisted, &ok)
	require.NoError(t, err)
	require.Equal(t, peers, got)
	// After startup, the engine must inspect the live FSM even when the
	// captured configuration still holds the old wrapper.
	require.False(t, e.hasPostSnapshotProtectedAdd(prepared))
	require.NoError(t, e.recoverProtectedConfigurationIndex(prepared))
	require.Equal(t, uint64(11), e.currentConfigIndex())
	require.NoError(t, proof.RecordAppliedNamespaceConfiguration(12, []uint64{1, 2}))
	require.True(t, e.hasPostSnapshotProtectedAdd(prepared))
}

func TestAppliedConfigurationMissingDuringRecovery(t *testing.T) {
	t.Parallel()
	proof := &recoveryProofFSM{}
	missing := namespaceProofOnly{proof, proof}
	snapshot := raftTestSnapshot(10, 2, []uint64{1}, []byte("base"))
	prepared := preparedOpenState{disk: &diskState{EffectiveApplied: 10}}
	for _, fsm := range []StateMachine{missing, &configPhaseFSM{}, &configPhaseFSM{configurationIndex: 10}} {
		got, err := recoverableNamespaceSnapshot(prepared, fsm, &snapshot)
		require.NoError(t, err)
		require.Equal(t, snapshot.GetMetadata().GetIndex(), got.GetMetadata().GetIndex())
		require.Equal(t, snapshot.GetData(), got.GetData())
	}
	_, err := recoverableNamespaceSnapshot(prepared, &configPhaseFSM{configurationIndex: 11}, &snapshot)
	require.ErrorContains(t, err, "exceeds recovered applied index")
}

func TestAppliedConfigurationPromotionPredecessor(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	// Ordinary entries can advance the applied index beyond the last configuration.
	e := f.node(t, 1, 20, f.before, nil)
	e.nativeConfigurationIndex = 12

	for _, tc := range []struct {
		name string
		fsm  StateMachine
		want uint64
	}{
		{"earlier", &configPhaseFSM{configurationIndex: 9}, 9},
		{"later", &configPhaseFSM{configurationIndex: 15}, 12},
		{"zero", &configPhaseFSM{}, 12},
		{"unsupported", &testStateMachine{}, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.fsm = tc.fsm
			before := e.captureMVCCPromotionPredecessor()
			require.NotNil(t, before)
			require.Equal(t, tc.want, before.Index)
		})
	}
}

type indexedParticipationFSM struct {
	*promotionReceiptTestFSM
	raftengine.AppliedConfigurationAware
}

func TestAppliedConfigurationParticipationPredecessor(t *testing.T) {
	t.Parallel()
	f := newMVCCPromotionTestFixture(t)
	e := &Engine{fsm: &configPhaseFSM{configurationIndex: 7}, peerMVCCAuth: f.auth[1]}
	member := &promotionReceiptTestFSM{request: f.request}
	for _, tc := range []struct {
		name      string
		candidate StateMachine
		want      uint64
	}{
		{"earlier", indexedParticipationFSM{member, &configPhaseFSM{configurationIndex: 9}}, 9},
		{"later", indexedParticipationFSM{member, &configPhaseFSM{configurationIndex: 15}}, 15},
		{"zero", indexedParticipationFSM{member, &configPhaseFSM{}}, 12},
		{"unsupported", member, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view, err := e.loadMVCCParticipationView(t.Context(), 12, f.before, tc.candidate)
			require.NoError(t, err)
			require.Equal(t, uint64(12), view.configuration)
			require.Equal(t, tc.want, view.predecessor)
			require.Equal(t, f.request, view.members[f.request.Peer])
		})
	}
}
