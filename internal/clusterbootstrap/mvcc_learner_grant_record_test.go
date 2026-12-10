package clusterbootstrap

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestProtectedLearnerGrantBindsSessionAndParticipation(t *testing.T) {
	t.Parallel()
	leader, key := grantTestIdentity(t, 1)
	learner, _ := grantTestIdentity(t, 2)
	request := raftengine.LearnerSnapshotRequest{Group: 7, Peer: learner.Member, Lineage: learner.Cluster,
		AddedIndex: 15, Minimum: 15, Participation: [32]byte{4}}
	route := learnerGrantRoute{Group: request.Group, Session: raftbootstrap.Digest{1}, Leader: leader, Candidate: learner,
		LeaderBoot: peersession.Nonce{2}, CandidateBoot: peersession.Nonce{3}, Challenge: peersession.Nonce{4}}
	configuration := raftbootstrap.Configuration{Index: request.AddedIndex,
		State:   raftbootstrap.ConfState{Voters: []uint64{leader.Member}, Learners: []uint64{learner.Member}},
		Members: []raftbootstrap.Member{grantMember(leader), grantMember(learner)}}
	body := []byte("candidate signed request")
	record := learnerGrantRecord{Route: route, Nonce: peersession.Nonce{5}, SignedRequest: sha256.Sum256(body),
		Term: 6, Barrier: 16, Configuration: configuration, Policy: raftbootstrap.Digest{6},
		Preparation: raftbootstrap.Digest{7}, Floor: raftbootstrap.Floor{ActivationIndex: 6, Generation: 3},
		Add: raftengine.ProtectedLearnerAdd{
			Request: request, BeforePolicy: raftbootstrap.Digest{8}, AfterPolicy: raftbootstrap.Digest{9}, After: configuration,
			Entry: raftbootstrap.EntryIdentity{Cluster: learner.Cluster, Group: request.Group, Index: request.AddedIndex,
				Term: 5, Digest: raftbootstrap.Digest{10}},
			Change: raftbootstrap.MembershipChangeContext{Transition: raftbootstrap.TransitionAddLearner, Candidate: grantMember(learner)},
		},
	}
	signed, err := encodeLearnerRecord(record, key, leader.Key)
	require.NoError(t, err)
	parsed, err := decodeLearnerRecord[learnerGrantRecord](signed, leader.Key)
	require.NoError(t, err)
	require.True(t, parsed.matches(route, record.Nonce, body, request))
	_, err = decodeLearnerRecord[learnerGrantRecord](signed, learner.Key)
	require.Error(t, err)
	route.Session[0]++
	require.False(t, parsed.matches(route, record.Nonce, body, request))
	route.Session[0]--
	request.Participation[0]++
	require.False(t, parsed.matches(route, record.Nonce, body, request))
	request.Participation[0]--
	parsed.Configuration.State.Learners = nil
	require.False(t, parsed.matches(route, record.Nonce, body, request))
}

func grantTestIdentity(t *testing.T, id uint64) (peersession.Node, ed25519.PrivateKey) {
	t.Helper()
	pub, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)
	return peersession.Node{Cluster: raftbootstrap.UUID{3}, Member: id, Address: "node:1234", Key: sha256.Sum256(der)}, private
}
