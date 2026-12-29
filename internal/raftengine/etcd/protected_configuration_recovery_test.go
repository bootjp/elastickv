package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type postReceiveLearnerProofFSM struct {
	*protectedCandidateReplayRecorder
	receipts             map[uint64]raftengine.ProtectedLearnerAdd
	snapshotReservations []uint64
}

type protectedCandidateReplayRecorder struct{ *recoveryProofFSM }

func (*protectedCandidateReplayRecorder) ProtectedLearnerPolicy(context.Context, uint64) (raftbootstrap.PolicyRecord, error) {
	return raftbootstrap.PolicyRecord{}, nil
}

func (*protectedCandidateReplayRecorder) CheckProtectedLearnerCandidate(context.Context, raftbootstrap.PolicyRecord, uint64) error {
	return nil
}

func (*protectedCandidateReplayRecorder) ReadProtectedLearnerAdd(context.Context, uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	return raftengine.ProtectedLearnerAdd{}, false, nil
}

func (*protectedCandidateReplayRecorder) ReadProtectedLearnerAddForMember(context.Context, uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	return raftengine.ProtectedLearnerAdd{}, false, nil
}

func (*protectedCandidateReplayRecorder) ApplyProtectedLearnerAdd(context.Context, raftengine.AppliedEntryIdentity,
	raftbootstrap.MembershipChangeContext, raftengine.NativeConfiguration, raftengine.NativeConfiguration,
) error {
	return nil
}

func (f *postReceiveLearnerProofFSM) ReadProtectedLearnerAdd(_ context.Context, index uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	r, ok := f.receipts[index]
	return r, ok, nil
}

func (*postReceiveLearnerProofFSM) VerifyProtectedLearnerReservation(_ context.Context,
	applied raftengine.AppliedEntryIdentity, change raftbootstrap.MembershipChangeContext,
) error {
	if applied.Index != change.ID.ReserveIndex || applied.Term == 0 {
		return raftbootstrap.ErrInconsistent
	}
	return nil
}

func (f *postReceiveLearnerProofFSM) VerifyProtectedLearnerSnapshotReservation(_ context.Context,
	snapshotIndex uint64, change raftbootstrap.MembershipChangeContext,
) error {
	if change.ID.ReserveIndex > snapshotIndex {
		return raftbootstrap.ErrInconsistent
	}
	f.snapshotReservations = append(f.snapshotReservations, change.ID.ReserveIndex)
	return nil
}

func TestProtectedReceivedConfigurationAllowsLaterCommittedLearnerAdd(t *testing.T) {
	const received, reserved, added = uint64(11), uint64(12), uint64(13)
	peerID := "new-learner"
	member := DeriveNodeID(peerID)
	baseState := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	basePeers := []Peer{{NodeID: 1, Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, Address: "127.0.0.1:7002", Suffrage: SuffrageLearner}}
	finalPeers := append(append([]Peer(nil), basePeers...), Peer{ID: peerID, NodeID: member,
		Address: "127.0.0.1:7003", Suffrage: SuffrageLearner})
	before := raftbootstrap.Configuration{Index: received,
		State: raftbootstrap.ConfState{Voters: []uint64{1}, Learners: []uint64{2}},
		Members: []raftbootstrap.Member{{ID: 1, Address: basePeers[0].Address, PublicKeyDigest: raftbootstrap.Digest{1}},
			{ID: 2, Address: basePeers[1].Address, PublicKeyDigest: raftbootstrap.Digest{2}}}}
	after := before
	after.Index = added
	after.State.Learners = []uint64{2, member}
	after.Members = append(append([]raftbootstrap.Member(nil), before.Members...),
		raftbootstrap.Member{ID: member, Address: finalPeers[2].Address, PublicKeyDigest: raftbootstrap.Digest{9}})
	candidate := raftbootstrap.Member{ID: member, Address: finalPeers[2].Address, PublicKeyDigest: raftbootstrap.Digest{9}}
	witness := raftbootstrap.Witness{Cluster: raftbootstrap.UUID{1}, Group: 3, ActivationIndex: 4,
		Generation: 5, ConfigurationIndex: received, ConfigurationDigest: raftbootstrap.Digest{7}}
	intent := raftbootstrap.ProtectedLearnerIntent{PeerID: peerID, Candidate: candidate}
	operation, err := intent.Operation(raftbootstrap.Identity{Cluster: witness.Cluster, Group: witness.Group})
	require.NoError(t, err)
	change := raftbootstrap.MembershipChangeContext{ID: raftbootstrap.ReservationID{ReserveIndex: reserved, OperationID: operation},
		Expected: witness, Transition: raftbootstrap.TransitionAddLearner, Candidate: candidate, PeerID: peerID}
	change.TargetDigest, err = raftbootstrap.ConfigurationDigest(after)
	require.NoError(t, err)
	changeContext, err := raftbootstrap.EncodeMembershipChangeContext(change)
	require.NoError(t, err)
	changeBytes, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(member), Context: changeContext})
	require.NoError(t, err)
	entry := &raftpb.Entry{Index: proto.Uint64(added), Term: proto.Uint64(2),
		Type: raftpb.EntryConfChange.Enum(), Data: changeBytes}
	identity := raftengine.NewAppliedEntryIdentity(added, 2, int32(raftpb.EntryConfChange), entry.Data)
	reservePayload, err := raftbootstrap.EncodeProtectedLearnerReserve(witness, operation, intent)
	require.NoError(t, err)
	receipt := raftengine.ProtectedLearnerAdd{
		Entry:  raftbootstrap.EntryIdentity{Index: added, Term: 2, Digest: identity.Digest},
		Change: change,
		Before: before, After: after, BeforePolicy: raftbootstrap.Digest{1}, AfterPolicy: raftbootstrap.Digest{2},
	}
	storage := etcdraft.NewMemoryStorage()
	baseSnapshot := raftTestSnapshot(10, 2, []uint64{1, 2}, []byte("base"))
	require.NoError(t, storage.ApplySnapshot(&baseSnapshot))
	require.NoError(t, storage.Append([]*raftpb.Entry{{Index: proto.Uint64(received), Term: proto.Uint64(2)},
		{Index: proto.Uint64(reserved), Term: proto.Uint64(2), Data: encodeProposalEnvelope(1, reservePayload)}, entry}))
	storage.SetHardState(&raftpb.HardState{Commit: proto.Uint64(added)})
	fsm := &postReceiveLearnerProofFSM{protectedCandidateReplayRecorder: &protectedCandidateReplayRecorder{recoveryProofFSM: &recoveryProofFSM{}},
		receipts: map[uint64]raftengine.ProtectedLearnerAdd{added: receipt}}
	require.NoError(t, fsm.RecordAppliedNamespaceConfiguration(added, []uint64{1, 2, member}))
	prepared := preparedOpenState{cfg: OpenConfig{
		RecoveredAdmission:    func(RecoveredState) error { return nil },
		receivedConfiguration: &receivedSnapshotConfiguration{Index: received, State: baseState, Peers: basePeers},
		receivedCommit:        received,
	}, disk: &diskState{Storage: storage, LocalSnap: raftTestSnapshot(10, 2, []uint64{1, 2}, []byte("base")),
		EffectiveApplied: added}, peers: finalPeers, peersIndex: added}
	e := &Engine{fsm: fsm}
	require.NoError(t, e.recoverProtectedConfigurationIndex(prepared))
	require.Equal(t, added, e.currentConfigIndex())
	cfg := prepared.cfg
	cfg.StateMachine = fsm
	persisted := persistedPeers{Index: received, Peers: basePeers}
	persistedOK := true
	recoveredPeers, err := recoverOpenSnapshotPeers(&cfg, prepared.disk, basePeers, &persisted, &persistedOK)
	require.NoError(t, err)
	require.Equal(t, finalPeers, recoveredPeers)
	require.Equal(t, added, persisted.Index)
	require.Equal(t, finalPeers, persisted.Peers)
	// Compaction may remove the reserve entry after a snapshot covers it.
	// The persisted FSM receipt still proves that committed reservation.
	compacted := etcdraft.NewMemoryStorage()
	compactedSnapshot := raftTestSnapshot(reserved, 2, []uint64{1, 2}, []byte("base"))
	compactedSnapshot.Metadata.ConfState = baseState
	require.NoError(t, compacted.ApplySnapshot(&compactedSnapshot))
	require.NoError(t, compacted.Append([]*raftpb.Entry{entry}))
	compacted.SetHardState(&raftpb.HardState{Commit: proto.Uint64(added)})
	prepared.disk.Storage = compacted
	prepared.disk.LocalSnap = compactedSnapshot
	require.True(t, e.hasPostSnapshotProtectedAdd(prepared))
	require.NoError(t, e.recoverProtectedConfigurationIndex(prepared))
	require.Equal(t, []uint64{reserved}, fsm.snapshotReservations)
	// A later local checkpoint no longer has the received-generation receipt.
	// The committed add and its FSM receipt still prove the base configuration.
	receivedConfiguration := prepared.cfg.receivedConfiguration
	prepared.cfg.receivedConfiguration = nil
	e.storage = compacted
	require.True(t, e.hasPostSnapshotProtectedAdd(prepared))
	require.NoError(t, e.recoverProtectedConfigurationIndex(prepared))
	require.Equal(t, received, e.currentConfigIndex())

	// The same committed add and receipt cannot replace the applied index.
	baseProof := &recoveryProofFSM{}
	require.NoError(t, baseProof.RecordAppliedNamespaceConfiguration(received, []uint64{1, 2}))
	type learnerProof struct {
		namespaceProofOnly
		raftengine.ProtectedLearnerMembershipFSM
	}
	missing := learnerProof{namespaceProofOnly{baseProof, baseProof}, fsm}
	zero := struct {
		learnerProof
		raftengine.AppliedConfigurationAware
	}{missing, &configPhaseFSM{}}
	for _, tc := range []struct {
		name    string
		machine StateMachine
		reason  string
	}{
		{"missing index", missing, "lacks applied configuration proof"},
		{"zero index", zero, "configuration index is inconsistent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unproven := &Engine{fsm: tc.machine, storage: compacted}
			unproven.configIndex.Store(added)
			require.NoError(t, unproven.recoverOpenNamespaceConfiguration(prepared, &compactedSnapshot))
			require.ErrorContains(t, unproven.recoverProtectedConfigurationIndex(prepared), tc.reason)
			require.Equal(t, added, unproven.currentConfigIndex())
		})
	}

	prepared.cfg.receivedConfiguration = receivedConfiguration
	prepared.disk.Storage = storage
	prepared.disk.LocalSnap = baseSnapshot
	persisted = persistedPeers{Index: added, Peers: append([]Peer(nil), finalPeers...)}
	recoveredPeers, err = recoverOpenSnapshotPeers(&cfg, prepared.disk, finalPeers, &persisted, &persistedOK)
	require.NoError(t, err)
	require.Equal(t, finalPeers, recoveredPeers)
	persisted.Peers[2].Address = "127.0.0.1:7999"
	_, err = recoverOpenSnapshotPeers(&cfg, prepared.disk, persisted.Peers, &persisted, &persistedOK)
	require.ErrorContains(t, err, "peers differ")

	delete(fsm.receipts, added)
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "authenticated suffix")
	fsm.receipts[added] = receipt
	prepared.peersIndex = received
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "authenticated suffix")
	prepared.peersIndex = added
	prepared.cfg.receivedConfiguration.Peers[0].Address = "wrong"
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "authenticated suffix")
	prepared.cfg.receivedConfiguration.Peers[0].Address = basePeers[0].Address
	badChange := change
	badChange.Candidate.Address = "127.0.0.1:7999"
	badContext, err := raftbootstrap.EncodeMembershipChangeContext(badChange)
	require.NoError(t, err)
	badData, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(member), Context: badContext})
	require.NoError(t, err)
	badEntry := &raftpb.Entry{Index: proto.Uint64(added), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: badData}
	require.NoError(t, storage.Append([]*raftpb.Entry{badEntry}))
	badIdentity := raftengine.NewAppliedEntryIdentity(added, 2, int32(raftpb.EntryConfChange), badData)
	receipt.Entry.Digest = badIdentity.Digest
	fsm.receipts[added] = receipt
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "authenticated suffix")
}

func TestProtectedReceivedSnapshotRetainsConfigurationProof(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		index   uint64
		members []uint64
		valid   bool
	}{
		{"data snapshot", 4, []uint64{1, 2, 3}, true},
		{"missing epoch", 0, []uint64{1, 2, 3}, false},
		{"future epoch", 11, []uint64{1, 2, 3}, false},
		{"wrong membership", 4, []uint64{1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &recoveryProofFSM{}
			require.NoError(t, source.RecordAppliedNamespaceConfiguration(tc.index, tc.members))
			source.Apply([]byte("received data"))
			s, err := source.Snapshot()
			require.NoError(t, err)
			defer s.Close()
			e := identityElectionEngine(t, 1)
			e.dataDir = t.TempDir()
			e.fsmSnapDir = t.TempDir()
			crc, err := writeFSMSnapshotFile(s, e.fsmSnapDir, 10)
			require.NoError(t, err)
			restored := &recoveryProofFSM{}
			e.fsm = restored
			ready, calls := false, 0
			e.admissionChanged = func() { ready = false }
			e.recoveredAdmission = func(state RecoveredState) error {
				calls++
				require.Equal(t, uint64(4), state.ConfigurationIndex())
				require.Equal(t, uint64(10), state.AppliedIndex())
				ready = true
				return nil
			}
			snapshot := raftTestSnapshot(10, 3, []uint64{1, 2, 3}, encodeSnapshotToken(10, crc))
			require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgSnap.Enum(),
				From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(3), Snapshot: &snapshot}))
			err = e.drainReady()
			if !tc.valid {
				require.Error(t, err)
				require.False(t, ready)
				require.Zero(t, calls)
				require.Equal(t, uint64(1), e.currentConfigIndex())
				return
			}
			require.NoError(t, err)
			require.True(t, ready)
			require.Positive(t, calls)
			require.Equal(t, uint64(4), restored.AppliedConfigurationIndex())
			require.Equal(t, uint64(4), e.currentConfigIndex())
			require.Equal(t, [][]byte{[]byte("received data")}, restored.Applied())
		})
	}
}

func TestReceivedCandidateRejectsConfigurationBelowCurrentBeforeExchange(t *testing.T) {
	t.Parallel()
	candidate := &recoveryProofFSM{}
	require.NoError(t, candidate.RecordAppliedNamespaceConfiguration(9, []uint64{1}))
	e := &Engine{recoveredIdentity: identityFixture(), peers: map[uint64]Peer{
		1: {NodeID: 1, Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
	}}
	e.configIndex.Store(10)
	snapshot := raftTestSnapshot(20, 2, []uint64{1}, []byte("candidate"))
	var base uint64
	err := e.applyReceivedCandidateTail(candidate, etcdraft.Ready{Snapshot: &snapshot}, nil, &base, e.peers)
	require.ErrorContains(t, err, "protected base configuration proof")
}

func TestProtectedReceivedSuffixConfigurationRestartsFromAuthenticatedFinalIndex(t *testing.T) {
	fsm := &recoveryProofFSM{}
	require.NoError(t, fsm.RecordAppliedNamespaceConfiguration(11, []uint64{1, 2}))
	final := &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	prepared := preparedOpenState{}
	prepared.disk = &diskState{}
	prepared.cfg.RecoveredAdmission = func(RecoveredState) error { return nil }
	prepared.cfg.receivedConfiguration = &receivedSnapshotConfiguration{Index: 11, State: final}
	prepared.cfg.receivedCommit = 11
	prepared.disk.LocalSnap = raftTestSnapshot(10, 2, []uint64{1}, []byte("snapshot"))
	e := &Engine{fsm: fsm}
	require.NoError(t, recoverNamespaceConfiguration(fsm, raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(11), ConfState: final,
	}}))
	require.NoError(t, e.recoverProtectedConfigurationIndex(prepared))
	require.Equal(t, uint64(11), e.currentConfigIndex())

	prepared.cfg.receivedCommit = 10
	require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "authenticated suffix")
}

func TestProtectedReceivedSnapshotReinstallsTTLInlineProof(t *testing.T) {
	t.Parallel()
	sourceStore := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, sourceStore.Close()) })
	source := kv.NewKvFSMWithHLC(sourceStore, nil)
	configuration, ok := source.(raftengine.NamespaceConfigurationAware)
	require.True(t, ok)
	require.NoError(t, configuration.RecordAppliedNamespaceConfiguration(4, []uint64{1, 2, 3}))
	writer, ok := sourceStore.(store.ReplicatedControlStore)
	require.True(t, ok)
	_, err := writer.ApplyReplicatedControlState(t.Context(),
		[]byte(store.ReplicatedControlPrefix+"absence-capability"),
		[]byte(`{"version":1,"index":4,"voters":[1,2,3]}`), 5)
	require.NoError(t, err)
	snapshotData, err := source.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, snapshotData.Close()) })

	e := identityElectionEngine(t, 1)
	e.dataDir = t.TempDir()
	e.fsmSnapDir = t.TempDir()
	crc, err := writeFSMSnapshotFile(snapshotData, e.fsmSnapDir, 10)
	require.NoError(t, err)
	targetStore := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, targetStore.Close()) })
	target := kv.NewKvFSMWithHLC(targetStore, nil)
	proof, ok := target.(interface {
		TTLInlineCapabilityActive() bool
		TTLInlineCapabilityRecorded() bool
		InstallTTLInlineRecoveryProof(context.Context, bool, raftengine.NativeConfiguration) error
	})
	require.True(t, ok)
	e.fsm = target
	e.admissionChanged = func() { require.False(t, proof.TTLInlineCapabilityActive()) }
	e.recoveredAdmission = func(state RecoveredState) error {
		require.Equal(t, uint64(10), state.AppliedIndex())
		require.Equal(t, uint64(4), state.ConfigurationIndex())
		require.True(t, proof.TTLInlineCapabilityRecorded())
		return proof.InstallTTLInlineRecoveryProof(t.Context(), true,
			raftengine.NativeConfiguration{Index: state.ConfigurationIndex(), Voters: state.ConfState().GetVoters()})
	}
	snapshot := raftTestSnapshot(10, 3, []uint64{1, 2, 3}, encodeSnapshotToken(10, crc))
	require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgSnap.Enum(),
		From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(3), Snapshot: &snapshot}))
	require.NoError(t, e.drainReady())
	require.True(t, proof.TTLInlineCapabilityActive())
}

func TestProtectedDataSnapshotRetainsConfigurationIndex(t *testing.T) {
	t.Setenv(snapshotEveryEnvVar, "1")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	fsm := kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil)
	cfg := OpenConfig{NodeID: 7, LocalID: "n7", LocalAddress: "127.0.0.1:7007",
		GroupID: identityFixture().Identity.Group, NativeAdmission: fixtureNativeAdmission{},
		DataDir: t.TempDir(), Bootstrap: true, NativeIdentity: identityFixture(), StateMachine: fsm,
		TickInterval: 10 * time.Millisecond, ElectionTick: 5, HeartbeatTick: 1}
	e, err := Open(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	aware, ok := fsm.(raftengine.AppliedConfigurationAware)
	require.True(t, ok)
	n := aware.AppliedConfigurationIndex()
	require.NotZero(t, n)
	require.Eventually(t, func() bool { return e.Status().LastSnapshotIndex > n }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, e.Close())
	cfg.Bootstrap = false
	cfg.StateMachine = kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil)
	cfg.AdmissionChanged = func() {}
	cfg.RecoveredAdmission = func(s RecoveredState) error {
		require.Equal(t, n, s.ConfigurationIndex())
		return nil
	}
	reopened, err := Open(ctx, cfg)
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
	peers, present, err := loadPersistedPeersState(cfg.DataDir)
	require.NoError(t, err)
	require.True(t, present)
	require.NoError(t, savePersistedPeersWithBootstrapSeed(cfg.DataDir, peers.Index+100, peers.Peers, nil))
	_, err = Open(ctx, cfg)
	require.ErrorContains(t, err, "peers metadata is ahead")
}

func TestProtectedSnapshotRejectsUnprovenConfigurationIndex(t *testing.T) {
	t.Parallel()
	for _, index := range []uint64{0, 11} {
		fsm := kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil)
		aware, ok := fsm.(raftengine.AppliedConfigurationAware)
		require.True(t, ok)
		require.NoError(t, aware.RecordAppliedConfiguration(index))
		e := &Engine{fsm: fsm}
		prepared := preparedOpenState{cfg: OpenConfig{RecoveredAdmission: func(RecoveredState) error { return nil }},
			disk: &diskState{LocalSnap: raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(10)}}}}
		require.ErrorContains(t, e.recoverProtectedConfigurationIndex(prepared), "configuration index is inconsistent")
	}
}
