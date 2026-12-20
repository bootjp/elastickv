package clusterbootstrap

import (
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4CatalogPeerAddressesFollowCurrentVoters(t *testing.T) {
	t.Parallel()
	const group = 1
	versions := raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1}
	cluster := raftbootstrap.UUID{1}
	nodes := []peersession.Node{
		{Cluster: cluster, Member: 1, Address: "127.0.0.1:51001", Key: [32]byte{1}},
		{Cluster: cluster, Member: 2, Address: "127.0.0.1:51002", Key: [32]byte{2}},
		{Cluster: cluster, Member: 3, Address: "127.0.0.1:51003", Key: [32]byte{3}},
		{Cluster: cluster, Member: 4, Address: "127.0.0.1:51004", Key: [32]byte{4}},
	}
	provisions := make([]peersession.Provision, 0, len(nodes))
	members := make([]raftbootstrap.Member, 0, len(nodes))
	addresses := make(map[string]peersession.Node, len(nodes))
	for _, node := range nodes {
		provisions = append(provisions, peersession.Provision{Node: node, Groups: []uint64{group}})
		members = append(members, raftbootstrap.Member{ID: node.Member, Address: node.Address, PublicKeyDigest: node.Key})
		addresses[node.Address] = node
	}
	owner, err := peersession.NewOwner(peersession.Config{Local: nodes[0], Provisioned: provisions, Versions: versions})
	require.NoError(t, err)
	t.Cleanup(owner.Close)
	network := &BootstrapNetwork{Control: &bootstrapControlClient{
		groups: map[uint64]bootstrapControlClientGroup{group: {owner: owner, Local: nodes[0], peers: addresses}},
	}}
	projection := peersession.Group{ID: group, Generation: 1, Minimum: versions, State: peersession.Intact,
		Configuration: raftbootstrap.Configuration{
			Index: 1, State: raftbootstrap.ConfState{Voters: []uint64{1, 2, 4}, Learners: []uint64{3}}, Members: members,
		}}
	require.NoError(t, owner.UpdateGroup(projection))
	require.Equal(t, []string{nodes[1].Address, nodes[3].Address}, network.MigrationV4CatalogPeerAddresses(group))
	projection.Generation++
	projection.Configuration.Index++
	projection.Configuration.State.Voters = []uint64{1, 4}
	projection.Configuration.Members = []raftbootstrap.Member{members[0], members[2], members[3]}
	require.NoError(t, owner.UpdateGroup(projection))
	require.Equal(t, []string{nodes[3].Address}, network.MigrationV4CatalogPeerAddresses(group))
}

func TestMigrationV4PeerRejectsMismatchedRejectionEnvelope(t *testing.T) {
	const group = 1
	method := MigrationV4PeerMethod(group)
	binding := peersession.RequestBinding{Group: group, From: peersession.Node{Member: 2}, To: peersession.Node{Member: 3}}
	req := &pb.MigrationV4ParticipantStepRequest{
		Step:               pb.MigrationV4ParticipantStep_MIGRATION_V4_PARTICIPANT_STEP_PREPARE_TARGET,
		ParticipantGroupId: 2, JobId: 7, ReservationDigest: make([]byte, 32),
	}
	request, err := method.BoundRequest(binding, req)
	require.NoError(t, err)
	rejection := &pb.MigrationV4ParticipantStepResponse{
		RequestDigest: request.Declaration[:], Rejection: pb.MigrationV4ParticipantRejection_MIGRATION_V4_PARTICIPANT_REJECTION_CAPACITY,
	}
	_, err = method.Reply(request, rejection)
	require.NoError(t, err)
	rejection.Applied = []byte("null")
	_, err = method.Reply(request, rejection)
	require.ErrorIs(t, err, peersession.ErrFormat)
	rejection.Applied = nil
	req.JobId++
	other, err := method.BoundRequest(binding, req)
	require.NoError(t, err)
	_, err = method.Reply(other, rejection)
	require.ErrorIs(t, err, peersession.ErrFormat)
}
