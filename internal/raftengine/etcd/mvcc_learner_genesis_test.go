package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestMVCCProtectedLearnerRetryAfterStaging(t *testing.T) {
	dir, provision := t.TempDir(), t.TempDir()
	owner, err := AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: 2, Lineage: [16]byte{1},
		AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}}
	a := raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}}
	baseline := MVCCProtectedLearnerBaseline{
		identity: WALIdentity{Identity: raftbootstrap.Identity{Group: request.Group, Cluster: request.Lineage},
			NodeID: request.Peer, BaselineDigest: [32]byte{4}, PreparationDigest: [32]byte{5}},
		floor:  raftbootstrap.Floor{ActivationIndex: 4, Generation: 2},
		member: raftbootstrap.Member{ID: request.Peer, Address: "learner:7002", PublicKeyDigest: [32]byte{9}},
	}
	// Stop at the crash boundary: the staged WAL is synced, but there is no
	// independent enrollment provision yet.
	receipt := mvccWALRecoveryReceipt{Binding: mvccWALRecoveryBinding{Group: request.Group, Replica: request.Peer, Lineage: request.Lineage},
		Enrollment: request, Activation: a, Protected: baseline.identity, LearnerFloor: baseline.floor, LearnerMember: baseline.member}
	initial, err := stageInitialLearnerWAL(t.Context(), dir, receipt)
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		change func(*raftengine.LearnerSnapshotRequest, *MVCCProtectedLearnerBaseline)
	}{
		{"addition index", func(r *raftengine.LearnerSnapshotRequest, _ *MVCCProtectedLearnerBaseline) {
			r.AddedIndex++
			r.Minimum++
		}},
		{"participation", func(r *raftengine.LearnerSnapshotRequest, _ *MVCCProtectedLearnerBaseline) { r.Participation[0]++ }},
		{"certificate pin", func(_ *raftengine.LearnerSnapshotRequest, b *MVCCProtectedLearnerBaseline) {
			b.member.PublicKeyDigest[0]++
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed, scope := request, baseline
			tc.change(&changed, &scope)
			require.Error(t, ProvisionProtectedMVCCLearner(t.Context(), dir, provision, owner, changed, a, nil, scope))
			require.NoFileExists(t, mvccProvisionFile(provision, request.Group))
		})
	}
	require.NoError(t, ProvisionProtectedMVCCLearner(t.Context(), dir, provision, owner, request, a, nil, baseline))
	recovery, err := OpenMVCCRecovery(dir, provision, request.Group, request.Peer, owner)
	require.NoError(t, err)
	require.Equal(t, initial, recovery.journal.certificate.receipt.Boundary)
}
