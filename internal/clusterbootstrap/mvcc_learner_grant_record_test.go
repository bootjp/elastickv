package clusterbootstrap

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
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

func TestProtectedLearnerGrantChecksRecoveredCandidate(t *testing.T) {
	t.Parallel()
	local, _ := grantTestIdentity(t, 2)
	owner := &mvccLearnerGrantOwner{local: local}
	owner.engine.Store(new(etcd.Engine))
	attempt := peersession.GrantAttempt{Binding: peersession.Binding{Local: local, Group: 7}, Candidate: local}
	expected := raftengine.LearnerSnapshotRequest{Group: attempt.Group, Peer: local.Member, Lineage: local.Cluster}
	owner.enrollment.Store(&expected)
	got, err := owner.candidateRequest(attempt)
	require.NoError(t, err)
	require.Equal(t, expected, got)

	for _, name := range []string{"different replica", "different lineage"} {
		t.Run(name, func(t *testing.T) {
			other := expected
			if name == "different replica" {
				other.Peer++
			} else {
				other.Lineage[0]++
			}
			owner.enrollment.Store(&other)
			_, err := owner.candidateRequest(attempt)
			require.ErrorIs(t, err, peersession.ErrDenied)
		})
	}
}

func grantTestIdentity(t *testing.T, id uint64) (peersession.Node, ed25519.PrivateKey) {
	t.Helper()
	pub, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)
	return peersession.Node{Cluster: raftbootstrap.UUID{3}, Member: id, Address: "node:1234", Key: sha256.Sum256(der)}, private
}

func TestSignedLearnerGrantRecordCodecProperty(t *testing.T) {
	t.Parallel()
	leader, leaderKey := grantTestIdentity(t, 1)
	learner, learnerKey := grantTestIdentity(t, 2)
	rapid.Check(t, func(t *rapid.T) {
		group := rapid.Uint64().Draw(t, "group")
		position := rapid.Uint64().Draw(t, "index")
		route := learnerGrantRoute{
			Group: group, Leader: leader, Candidate: learner,
			Session: grantPropertyDigest(t, "session"), LeaderBoot: grantPropertyDigest(t, "leader boot"),
			CandidateBoot: grantPropertyDigest(t, "candidate boot"), Challenge: grantPropertyDigest(t, "challenge"),
		}
		request := raftengine.LearnerSnapshotRequest{
			Group: group, Peer: learner.Member, Lineage: learner.Cluster,
			AddedIndex: position, Minimum: position, Participation: grantPropertyDigest(t, "participation"),
		}
		signedRequest := checkSignedLearnerRecord(t, learnerGrantRequest{Route: route, Request: request}, learnerKey, learner.Key)
		term := rapid.Uint64().Draw(t, "term")
		configuration := raftbootstrap.Configuration{Index: position,
			State:   raftbootstrap.ConfState{Voters: []uint64{leader.Member}, Learners: []uint64{learner.Member}},
			Members: []raftbootstrap.Member{grantMember(leader), grantMember(learner)}}
		grant := learnerGrantRecord{
			Route: route, Nonce: grantPropertyDigest(t, "offer nonce"), SignedRequest: sha256.Sum256(signedRequest),
			Term: term, Barrier: position, Configuration: configuration,
			Policy: grantPropertyDigest(t, "policy"), Preparation: grantPropertyDigest(t, "preparation"),
			Floor: raftbootstrap.Floor{ActivationIndex: position, Generation: rapid.Uint64().Draw(t, "generation")},
			Add: raftengine.ProtectedLearnerAdd{
				Request: request, After: configuration, BeforePolicy: grantPropertyDigest(t, "prior policy"),
				AfterPolicy: grantPropertyDigest(t, "resulting policy"),
				Entry: raftbootstrap.EntryIdentity{Cluster: learner.Cluster, Group: group, Index: position,
					Term: term, Digest: grantPropertyDigest(t, "entry digest")},
				Change: raftbootstrap.MembershipChangeContext{Transition: raftbootstrap.TransitionAddLearner, Candidate: grantMember(learner)},
			},
		}
		checkSignedLearnerRecord(t, grant, leaderKey, leader.Key)
	})
}

func grantPropertyDigest(t *rapid.T, label string) [32]byte {
	t.Helper()
	var digest [32]byte
	copy(digest[:], rapid.SliceOfN(rapid.Byte(), len(digest), len(digest)).Draw(t, label))
	return digest
}

func checkSignedLearnerRecord[T learnerGrantRequest | learnerGrantRecord](t *rapid.T, record T, key ed25519.PrivateKey, pin raftbootstrap.Digest) []byte {
	t.Helper()
	encoded, err := encodeLearnerRecord(record, key, pin)
	require.NoError(t, err)
	decoded, err := decodeLearnerRecord[T](encoded, pin)
	require.NoError(t, err)
	require.Equal(t, record, decoded)
	_, err = decodeLearnerRecord[T](append([]byte{' '}, encoded...), pin)
	require.ErrorIs(t, err, peersession.ErrFormat)

	var envelope signedLearnerRecord
	require.NoError(t, json.Unmarshal(encoded, &envelope))
	envelope.Body = append(envelope.Body[:len(envelope.Body)-1], []byte(`,"Unknown":true}`)...)
	tampered, err := json.Marshal(envelope)
	require.NoError(t, err)
	_, err = decodeLearnerRecord[T](tampered, pin)
	require.ErrorIs(t, err, peersession.ErrDenied)

	envelope.Signature, err = raftbootstrap.SignLearnerCatchup(key, envelope.Body, pin)
	require.NoError(t, err)
	noncanonical, err := json.Marshal(envelope)
	require.NoError(t, err)
	_, err = decodeLearnerRecord[T](noncanonical, pin)
	require.ErrorIs(t, err, peersession.ErrFormat)
	return encoded
}
