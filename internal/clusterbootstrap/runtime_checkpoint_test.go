package clusterbootstrap

import (
	"bytes"
	"context"
	"crypto"
	"encoding/json"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type checkpointParticipations struct {
	raftengine.StateMachine
	requests []raftengine.LearnerSnapshotRequest
}

func (f checkpointParticipations) MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error) {
	return f.requests, nil
}

func TestCheckpointCurrentParticipation(t *testing.T) {
	_, intent, _ := bootstrapStartupFixture()
	policy := raftbootstrap.PolicyRecord{Identity: intent.Identity, LastConfigurationIndex: 9}
	current := raftengine.LearnerSnapshotRequest{Group: intent.Identity.Group, Lineage: intent.Identity.Cluster, Peer: 4, AddedIndex: 9, Minimum: 9, Participation: [32]byte{4}}
	stale := current
	stale.Participation[0]++
	add, err := json.Marshal(raftengine.ProtectedLearnerAdd{Request: current})
	require.NoError(t, err)
	key, err := raftbootstrap.ReceiptKeyAt(intent.Identity, 9)
	require.NoError(t, err)
	rows := snapshotMetadata(func(k []byte) ([]byte, error) { require.Equal(t, key, k); return add, nil })
	for _, tc := range []struct {
		name     string
		requests []raftengine.LearnerSnapshotRequest
		valid    bool
	}{
		{"current", []raftengine.LearnerSnapshotRequest{current}, true},
		{"absent", nil, false},
		{"stale", []raftengine.LearnerSnapshotRequest{stale}, false},
		{"conflicting", []raftengine.LearnerSnapshotRequest{current, stale}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateCurrentCheckpointParticipation(t.Context(), checkpointParticipations{requests: tc.requests}, rows, policy)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
			}
		})
	}
}

func TestStartupCheckpointOwners(t *testing.T) {
	config, intent, _ := bootstrapStartupFixture()
	spec := &GroupBootstrapSpec{Dir: t.TempDir(), Config: config, Intent: intent}
	id := etcd.WALIdentity{Identity: intent.Identity, PreparationDigest: raftbootstrap.Digest{1}}
	require.ErrorIs(t, spec.bindCheckpoint(checkpointParticipations{}, id, nil), raftbootstrap.ErrInconsistent)
	st := store.NewMVCCStore()
	defer st.Close()
	data := kv.NewBootstrapCheckpointFSM(st, nil, nil, nil, kv.WithRaftBootstrapIdentity(id.Identity.Cluster, id.Identity.Group))
	require.NoError(t, spec.bindCheckpoint(data, id, nil))
	id.Identity.Group = 0
	backing, ok := st.(kv.TSODurableBacking)
	require.True(t, ok)
	durable, err := kv.NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	guard, err := kv.NewGuardedTSOStateMachine(durable, id.Identity, nil)
	require.NoError(t, err)
	tso := &protectedTSOStateMachine{GuardedTSOStateMachine: guard, identity: id.Identity}
	require.NoError(t, spec.bindCheckpoint(tso, id, nil))
	require.Equal(t, id.PreparationDigest, tso.preparation)
	require.Equal(t, spec.Dir, tso.groupDir)
	require.NotNil(t, tso.validateCheckpoint)
	rows := snapshotMetadata(func([]byte) ([]byte, error) { return nil, store.ErrKeyNotFound })
	require.ErrorIs(t, tso.validateCheckpoint(rows, kv.PreparedBootstrapActivation{}, raftbootstrap.PolicyRecord{}, 9), store.ErrKeyNotFound)
}

type boundLearnerCheckpoint struct {
	checkpointParticipations
	validate checkpointValidator
}

func (*boundLearnerCheckpoint) BindPreparation(raftbootstrap.Digest, string) {}
func (f *boundLearnerCheckpoint) BindCheckpointPolicyValidator(validate checkpointValidator) {
	f.validate = validate
}

func checkpointPublication(t *testing.T, manifest raftbootstrap.BaselineManifest, key crypto.Signer, initial raftbootstrap.PolicyRecord) []byte {
	t.Helper()
	pin, err := raftbootstrap.BaselineManifestDigest(manifest)
	require.NoError(t, err)
	member := manifest.Members[0].MemberID
	ack, err := raftbootstrap.SignPreparedMemberAck(raftbootstrap.PreparedMemberAck{
		MemberID: member, ManifestDigest: pin, Minimum: manifest.Minimum, PreparedStateDigest: raftbootstrap.Digest{1},
	}, manifest, key)
	require.NoError(t, err)
	cmd := raftbootstrap.ActivationCommand{
		Witness:  raftbootstrap.Witness{Cluster: initial.Identity.Cluster, Group: initial.Identity.Group, ConfigurationIndex: manifest.Configuration.Index, ConfigurationDigest: initial.BaselineDigest},
		Manifest: manifest, Readiness: raftbootstrap.PreparedCertificate{ManifestDigest: pin, Members: []raftbootstrap.PreparedMemberAck{ack}},
	}
	original, err := raftbootstrap.EncodeActivationCommand(cmd)
	require.NoError(t, err)
	digest, err := raftbootstrap.PolicyDigest(initial)
	require.NoError(t, err)
	receipt := raftbootstrap.ActivationReceipt{
		Entry: raftbootstrap.EntryIdentity{Cluster: initial.Identity.Cluster, Group: initial.Identity.Group, Index: initial.ActivationIndex, Term: manifest.CommitTerm,
			Digest: raftengine.NewAppliedEntryIdentity(initial.ActivationIndex, manifest.CommitTerm, 0, original).Digest},
		ManifestDigest: pin, Witness: cmd.Witness, OperationID: manifest.OperationID, PolicyDigest: digest, Verdict: raftbootstrap.ActivationReceiptApplied,
	}
	vote, err := raftbootstrap.SignSlotVote(receipt, member, key)
	require.NoError(t, err)
	cmd.Proof = &raftbootstrap.SlotProof{Receipt: receipt, Votes: []raftbootstrap.SlotVote{vote}}
	raw, err := raftbootstrap.EncodeActivationCommand(cmd)
	require.NoError(t, err)
	return raw
}

func withCheckpointPublication(rows kv.BootstrapMetadataReader, publication []byte) kv.BootstrapMetadataReader {
	return snapshotMetadata(func(key []byte) ([]byte, error) {
		if bytes.HasPrefix(key, []byte("B/activation-slot/")) {
			return publication, nil
		}
		return rows.ReadRaftControlMetadata(context.Background(), key)
	})
}
