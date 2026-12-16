package clusterbootstrap

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

type learnerGrantRoute struct {
	Group                     uint64
	Session                   raftbootstrap.Digest
	Leader, Candidate         peersession.Node
	LeaderBoot, CandidateBoot peersession.Nonce
	Challenge                 peersession.Nonce
}

func learnerGrantRouteFor(a peersession.GrantAttempt) learnerGrantRoute {
	leaderBoot, candidateBoot := a.LocalBoot, a.RemoteBoot
	if a.Candidate == a.Local {
		leaderBoot, candidateBoot = candidateBoot, leaderBoot
	}
	return learnerGrantRoute{Group: a.Group, Session: a.Session, Leader: a.Leader, Candidate: a.Candidate,
		LeaderBoot: leaderBoot, CandidateBoot: candidateBoot, Challenge: a.Challenge}
}

type learnerGrantRequest struct {
	Route   learnerGrantRoute
	Request raftengine.LearnerSnapshotRequest
}

type learnerGrantRecord struct {
	Route               learnerGrantRoute
	Nonce               peersession.Nonce
	SignedRequest       raftbootstrap.Digest
	Term, Barrier       uint64
	Add                 raftengine.ProtectedLearnerAdd
	Configuration       raftbootstrap.Configuration
	Policy, Preparation raftbootstrap.Digest
	Floor               raftbootstrap.Floor
}

type signedLearnerRecord struct {
	Body      json.RawMessage
	Signature raftbootstrap.LearnerCatchupSignature
}

func encodeLearnerRecord[T learnerGrantRequest | learnerGrantRecord](body T, signer crypto.Signer, pin raftbootstrap.Digest) ([]byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	sig, err := raftbootstrap.SignLearnerCatchup(signer, raw, pin)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	record, err := json.Marshal(signedLearnerRecord{Body: raw, Signature: sig})
	return record, errors.WithStack(err)
}

func decodeLearnerRecord[T learnerGrantRequest | learnerGrantRecord](raw []byte, pin raftbootstrap.Digest) (body T, err error) {
	var signed signedLearnerRecord
	if err := json.Unmarshal(raw, &signed); err != nil {
		return body, errors.Join(peersession.ErrFormat, err)
	}
	canonical, err := json.Marshal(signed)
	if err != nil || !bytes.Equal(canonical, raw) {
		return body, errors.Join(peersession.ErrFormat, err)
	}
	if err := signed.Signature.Verify(signed.Body, pin); err != nil {
		return body, errors.Join(peersession.ErrDenied, err)
	}
	if err := json.Unmarshal(signed.Body, &body); err != nil {
		return body, errors.Join(peersession.ErrFormat, err)
	}
	canonical, err = json.Marshal(body)
	if err != nil || !bytes.Equal(canonical, signed.Body) {
		return body, errors.Join(peersession.ErrFormat, err)
	}
	return body, nil
}

func (g learnerGrantRecord) claims() (peersession.GrantClaims, error) {
	raw, err := json.Marshal(g.Add)
	if err != nil {
		return peersession.GrantClaims{}, errors.WithStack(err)
	}
	return peersession.GrantClaims{LeaderTerm: g.Term, Barrier: g.Barrier, AppliedAdd: sha256.Sum256(raw),
		AddedIndex: g.Add.Entry.Index, Participation: g.Add.Request.Participation}, nil
}

func (g learnerGrantRecord) matches(route learnerGrantRoute, challenge peersession.Nonce, request []byte, learner raftengine.LearnerSnapshotRequest) bool {
	return g.Route == route && g.Nonce == challenge && g.SignedRequest == sha256.Sum256(request) &&
		g.Add.Request == learner && g.validPosition(learner.AddedIndex) && g.matchesAppliedAdd() &&
		grantLearner(g.Configuration, route.Candidate) && grantVoter(g.Configuration, route.Leader)
}

func (g learnerGrantRecord) validPosition(added uint64) bool {
	return g.Term != 0 && g.Barrier >= g.Configuration.Index && g.Configuration.Index >= added &&
		g.Policy != (raftbootstrap.Digest{}) && g.Preparation != (raftbootstrap.Digest{}) && g.Floor.ActivationIndex != 0
}

func (g learnerGrantRecord) matchesAppliedAdd() bool {
	add := g.Add
	return g.matchesAddEntry(add.Entry) && add.Change.Transition == raftbootstrap.TransitionAddLearner &&
		add.Change.Candidate == grantMember(g.Route.Candidate) && add.After.Index == g.Add.Request.AddedIndex &&
		add.BeforePolicy != (raftbootstrap.Digest{}) && add.AfterPolicy != (raftbootstrap.Digest{}) &&
		grantLearner(add.After, g.Route.Candidate)
}

func (g learnerGrantRecord) matchesAddEntry(entry raftbootstrap.EntryIdentity) bool {
	return entry.Cluster == g.Route.Leader.Cluster && entry.Group == g.Route.Group &&
		entry.Index == g.Add.Request.AddedIndex && entry.Term != 0 && entry.Term <= g.Term &&
		entry.Digest != (raftbootstrap.Digest{})
}

func grantMember(node peersession.Node) raftbootstrap.Member {
	return raftbootstrap.Member{ID: node.Member, Address: node.Address, PublicKeyDigest: node.Key}
}
