package clusterbootstrap

import (
	"encoding/binary"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestSnapshotLearnerAdmission(t *testing.T) {
	cfg, intent, _ := bootstrapStartupFixture()
	leader, key := grantTestIdentity(t, cfg.Local.Member)
	leader.Address, leader.Cluster = cfg.Local.Address, cfg.Local.Cluster
	learner, otherKey := grantTestIdentity(t, etcd.DeriveNodeID("learner"))
	learner.Cluster = leader.Cluster
	cfg.Local = learner
	cfg.Provisions = []peersession.Provision{{Node: leader, Groups: []uint64{1}}, {Node: learner, Groups: []uint64{1}}}
	intent.Baseline.Members[0] = grantMember(leader)
	intent.Baseline.Index, intent.BaselineKind = 1, raftbootstrap.Accepted
	intent.Floor = raftbootstrap.Floor{ActivationIndex: 5, Generation: 1}
	dir := t.TempDir()
	spec := GroupBootstrapSpec{Dir: dir, Files: raftbootstrap.NewStore(dir), Config: cfg, Intent: intent}
	baseline := raftbootstrap.BaselineContext{Version: raftbootstrap.BaselineVersion, OperationID: raftbootstrap.OperationID{1}, CommitIndex: 2, CommitTerm: 1,
		DataDigest: raftbootstrap.Digest{3}, Identity: intent.Identity, Configuration: intent.Baseline, Minimum: intent.Minimum}
	initial, err := raftbootstrap.InitialActivationPolicy(baseline, 5)
	require.NoError(t, err)
	projection := raftbootstrap.Policy{Identity: intent.Identity, BaselineDigest: initial.BaselineDigest, Minimum: intent.Minimum, Floor: intent.Floor}
	require.NoError(t, spec.Files.Publish(intent, raftbootstrap.Evidence{Identity: &intent.Identity, BaselineDigest: &initial.BaselineDigest, RaftState: raftbootstrap.Intact, Policy: &projection}))
	candidate := raftbootstrap.ProtectedLearnerIntent{PeerID: "learner", Candidate: grantMember(learner)}
	op, err := candidate.Operation(intent.Identity)
	require.NoError(t, err)
	w, err := initial.Witness()
	require.NoError(t, err)
	reserved, err := raftbootstrap.ReserveProtectedLearner(initial, raftbootstrap.GuardedCommand{Witness: w, OperationID: op}, 8, candidate)
	require.NoError(t, err)
	change, err := candidate.ChangeContext(*reserved.Reservation)
	require.NoError(t, err)
	current, err := raftbootstrap.CompleteProtectedLearner(reserved, change, 9)
	require.NoError(t, err)
	digest, err := raftbootstrap.PolicyDigest(current)
	require.NoError(t, err)
	before, err := raftbootstrap.PolicyDigest(reserved)
	require.NoError(t, err)
	request := raftengine.LearnerSnapshotRequest{Peer: learner.Member, Group: 1, Lineage: leader.Cluster, AddedIndex: 9, Minimum: 9, Participation: [32]byte{3}}
	probe, err := raftbootstrap.SignBaselineProbe(raftbootstrap.BaselineProbe{BaselineContext: baseline, Evidence: raftbootstrap.BaselineMemberEvidence{
		MemberID: leader.Member, CommitIndex: 2, CommitTerm: 1, AppliedIndex: 2, LastLogIndex: 2, ConfigurationDigest: initial.BaselineDigest,
		NativeStateDigest: raftbootstrap.Digest{4}, DataDigest: baseline.DataDigest}}, key)
	require.NoError(t, err)
	manifest := raftbootstrap.BaselineManifest{BaselineContext: baseline, Members: []raftbootstrap.BaselineMemberEvidence{probe.Evidence}}
	pin, err := raftbootstrap.BaselineManifestDigest(manifest)
	require.NoError(t, err)
	prepared := kv.PreparedBootstrapActivation{Probe: probe, ManifestDigest: pin}
	id := etcd.WALIdentity{Identity: intent.Identity, BaselineDigest: initial.BaselineDigest, PreparationDigest: pin, NodeID: learner.Member}
	require.Error(t, ValidatePreparedBootstrapIdentity(prepared, id))
	require.NoError(t, validateImageSourceManifest(prepared, id, manifest))
	wrong := id
	wrong.PreparationDigest[0]++
	require.Error(t, validateImageSourceManifest(prepared, wrong, manifest))
	g := learnerGrantRecord{Route: learnerGrantRoute{Group: 1, Leader: leader, Candidate: learner}, Term: 2, Barrier: 10,
		Configuration: current.Configuration, Preparation: prepared.ManifestDigest, Floor: raftbootstrap.Floor{ActivationIndex: 5, Generation: 3}, Policy: digest,
		Add: raftengine.ProtectedLearnerAdd{Request: request, Change: change, Before: initial.Configuration, After: current.Configuration, BeforePolicy: before, AfterPolicy: digest,
			Entry: raftbootstrap.EntryIdentity{Group: 1, Cluster: leader.Cluster, Index: 9, Term: 2, Digest: raftbootstrap.Digest{8}}}}
	raw, err := json.Marshal(g.Add)
	require.NoError(t, err)
	receiptKey, err := raftbootstrap.ReceiptKeyAt(intent.Identity, 9)
	require.NoError(t, err)
	rows := snapshotMetadata(func(k []byte) ([]byte, error) { require.Equal(t, receiptKey, k); return raw, nil })
	cut := etcd.SnapshotCut{Index: 10, Term: 2}
	check := func() error { return spec.validatePolicyAtCut(rows, prepared, current, cut) }
	require.Error(t, check(), "missing grant")
	forged, err := encodeLearnerRecord(g, otherKey, learner.Key)
	require.NoError(t, err)
	require.NoError(t, storeSnapshotGrant(dir, forged))
	require.Error(t, check(), "wrong signer")
	signed, err := encodeLearnerRecord(g, key, leader.Key)
	require.NoError(t, err)
	require.NoError(t, storeSnapshotGrant(dir, signed))
	require.NoError(t, check())
	publication := checkpointPublication(t, manifest, key, initial)
	fsm := &boundLearnerCheckpoint{checkpointParticipations: checkpointParticipations{requests: []raftengine.LearnerSnapshotRequest{request}}}
	grants := &mvccLearnerGrantOwner{}
	require.NoError(t, spec.bindCheckpoint(fsm, id, grants))
	checkpointRows := withCheckpointPublication(rows, publication)
	require.ErrorIs(t, fsm.validate(checkpointRows, prepared, current, cut.Index), raftengine.ErrSnapshotDeferred)
	grants.enrollment.Store(&request)
	require.NoError(t, fsm.validate(checkpointRows, prepared, current, cut.Index))
	prior := request
	prior.Participation[0]++
	grants.enrollment.Store(&prior)
	require.ErrorIs(t, fsm.validate(checkpointRows, prepared, current, cut.Index), raftbootstrap.ErrInconsistent)
	wrongSource := prepared
	wrongSource.Probe.Evidence.MemberID = learner.Member
	grants.enrollment.Store(&request)
	require.Error(t, fsm.validate(checkpointRows, wrongSource, current, cut.Index))
	peers := []etcd.Peer{{ID: "n1", NodeID: leader.Member, Address: leader.Address, Suffrage: etcd.SuffrageVoter},
		{ID: "learner", NodeID: learner.Member, Address: learner.Address, Suffrage: etcd.SuffrageLearner}}
	require.NoError(t, spec.validateReceivedPeers(peers))
	require.NoError(t, validateSnapshotConfiguration(current.Configuration, peers))
	require.Error(t, validateSnapshotConfiguration(intent.Baseline, peers))
	peers[1].Suffrage = etcd.SuffrageVoter
	require.Error(t, validateSnapshotConfiguration(current.Configuration, peers))
	require.NoError(t, spec.validateLearnerGrantPolicy(rows, prepared, current, cut, &request))
	stale := request
	stale.Participation[0]++
	require.Error(t, spec.validateLearnerGrantPolicy(rows, prepared, current, cut, &stale))
	cut.Term--
	require.Error(t, check(), "add from a future term")
	cut.Term++
	raw = nil
	require.Error(t, check(), "missing signed add receipt")
	raw, err = json.Marshal(g.Add)
	require.NoError(t, err)
	intent.Floor.Generation = current.Generation + 1
	projection.Floor = intent.Floor
	require.NoError(t, spec.Files.RepairRequired(intent, raftbootstrap.Evidence{Identity: &intent.Identity, BaselineDigest: &initial.BaselineDigest, RaftState: raftbootstrap.Intact, Policy: &projection}))
	require.Error(t, check(), "signed policy predates the durable floor")
	t.Run("original voter checks committed reserve and add", func(t *testing.T) {
		spec.Dir = t.TempDir()
		cfg.Local = leader
		log, err := wal.Create(zap.NewNop(), filepath.Join(spec.Dir, "wal"), nil)
		require.NoError(t, err)
		defer log.Close()
		payload, err := raftbootstrap.EncodeProtectedLearnerReserve(w, op, candidate)
		require.NoError(t, err)
		contextBytes, err := raftbootstrap.EncodeMembershipChangeContext(change)
		require.NoError(t, err)
		data, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(learner.Member), Context: contextBytes})
		require.NoError(t, err)
		add := g.Add
		add.Entry.Digest = raftengine.NewAppliedEntryIdentity(9, 2, int32(raftpb.EntryConfChange), data).Digest
		addBytes, err := json.Marshal(add)
		require.NoError(t, err)
		reserve := raftbootstrap.EntryIdentity{Cluster: leader.Cluster, Group: 1, Index: 8, Term: 2, Digest: raftengine.NewAppliedEntryIdentity(8, 2, 0, payload).Digest}
		reserveBytes, err := raftbootstrap.EncodeGuardedReceipt(raftbootstrap.GuardedReceipt{Entry: reserve, Witness: w, OperationID: op, Kind: raftbootstrap.ControlReserve, Verdict: raftbootstrap.GuardedReceiptApplied})
		require.NoError(t, err)
		reserveKey, err := raftbootstrap.ReceiptKey(reserve)
		require.NoError(t, err)
		records := map[string][]byte{string(receiptKey): addBytes, string(reserveKey): reserveBytes}
		rows := snapshotMetadata(func(k []byte) ([]byte, error) { return records[string(k)], nil })
		require.NoError(t, log.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(9)}, []*raftpb.Entry{
			{Index: proto.Uint64(8), Term: proto.Uint64(2), Type: raftpb.EntryNormal.Enum(), Data: append(binary.BigEndian.AppendUint64([]byte{1}, 42), payload...)},
			{Index: proto.Uint64(9), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: data},
		}))
		require.NoError(t, log.Sync())
		require.NoError(t, spec.validatePolicyAtCut(rows, prepared, current, cut))
		id.NodeID = leader.Member
		require.NoError(t, spec.bindCheckpoint(fsm, id, nil))
		checkpointRows := withCheckpointPublication(rows, publication)
		require.NoError(t, fsm.validate(checkpointRows, prepared, current, cut.Index))
		delete(records, string(reserveKey))
		require.Error(t, fsm.validate(checkpointRows, prepared, current, cut.Index))
		require.Error(t, spec.validatePolicyAtCut(rows, prepared, current, cut))
	})
}
