package clusterbootstrap

import (
	"context"
	"crypto"
	"crypto/sha256"
	"slices"
	"sync/atomic"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/metadata"
)

type mvccLearnerGrantOwner struct {
	admission  *raftadmission.Arbiter
	fsm        raftengine.ProtectedLearnerMembershipFSM
	local      peersession.Node
	token      string
	signer     crypto.Signer
	identity   etcd.WALIdentity
	engine     atomic.Pointer[etcd.Engine]
	enrollment atomic.Pointer[raftengine.LearnerSnapshotRequest]
	peers      *peersession.Owner
}

func (g *mvccLearnerGrantOwner) AuthenticateGrant(ctx context.Context, binding peersession.Binding) error {
	if !BootstrapStartupTokenMatches(ctx, g.token) || binding.Group != g.identity.Identity.Group || binding.Local != g.local {
		return errors.WithStack(peersession.ErrDenied)
	}
	return nil
}

func (g *mvccLearnerGrantOwner) RequestGrant(_ context.Context, attempt peersession.GrantAttempt) ([]byte, error) {
	request, err := g.candidateRequest(attempt)
	if err != nil {
		return nil, err
	}
	return encodeLearnerRecord(learnerGrantRequest{Route: learnerGrantRouteFor(attempt), Request: request}, g.signer, g.local.Key)
}

func (g *mvccLearnerGrantOwner) candidateRequest(attempt peersession.GrantAttempt) (raftengine.LearnerSnapshotRequest, error) {
	request := g.enrollment.Load()
	if attempt.Local != g.local || attempt.Candidate != g.local || g.engine.Load() == nil ||
		request == nil || request.Group != attempt.Group || request.Peer != attempt.Candidate.Member ||
		request.Lineage != attempt.Candidate.Cluster {
		return raftengine.LearnerSnapshotRequest{}, errors.WithStack(peersession.ErrDenied)
	}
	return *request, nil
}

func (g *mvccLearnerGrantOwner) IssueGrant(ctx context.Context, attempt peersession.GrantAttempt, nonce peersession.Nonce, raw []byte) ([]byte, peersession.GrantClaims, error) {
	request, err := decodeLearnerRecord[learnerGrantRequest](raw, attempt.Candidate.Key)
	route := learnerGrantRouteFor(attempt)
	if err != nil || request.Route != route || attempt.Local != g.local || attempt.Leader != g.local ||
		request.Request.Group != attempt.Group || request.Request.Lineage != g.local.Cluster ||
		request.Request.Peer != attempt.Candidate.Member {
		return nil, peersession.GrantClaims{}, errors.Join(peersession.ErrDenied, err)
	}
	record, err := g.buildLeaderGrant(ctx, attempt, request.Request, nonce, sha256.Sum256(raw))
	if err != nil {
		return nil, peersession.GrantClaims{}, err
	}
	claims, err := record.claims()
	if err != nil {
		return nil, peersession.GrantClaims{}, err
	}
	signed, err := encodeLearnerRecord(record, g.signer, g.local.Key)
	return signed, claims, err
}

func (g *mvccLearnerGrantOwner) buildLeaderGrant(ctx context.Context, attempt peersession.GrantAttempt,
	request raftengine.LearnerSnapshotRequest, nonce peersession.Nonce, signedRequest raftbootstrap.Digest,
) (learnerGrantRecord, error) {
	engine := g.engine.Load()
	if engine == nil {
		return learnerGrantRecord{}, errors.WithStack(peersession.ErrDenied)
	}
	before := engine.Status()
	if !validGrantLeader(before, request.AddedIndex, before.Term) {
		return learnerGrantRecord{}, errors.WithStack(peersession.ErrDenied)
	}
	barrier, err := g.grantBarrier(ctx, engine, attempt.Group)
	if err != nil {
		return learnerGrantRecord{}, err
	}
	policy, digest, add, err := g.readGrantEvidence(ctx, engine.AppliedIndex(), request, attempt.Candidate)
	if err != nil {
		return learnerGrantRecord{}, err
	}
	after := engine.Status()
	if !g.sameLeaderGrantView(attempt, before, after, policy, barrier, digest) {
		return learnerGrantRecord{}, errors.WithStack(peersession.ErrDenied)
	}
	return learnerGrantRecord{Route: learnerGrantRouteFor(attempt), Nonce: nonce, SignedRequest: signedRequest,
		Term: after.Term, Barrier: barrier, Add: add, Configuration: policy.Configuration, Policy: digest,
		Preparation: g.identity.PreparationDigest, Floor: raftbootstrap.Floor{ActivationIndex: policy.ActivationIndex, Generation: policy.Generation}}, nil
}

func (g *mvccLearnerGrantOwner) readGrantEvidence(ctx context.Context, applied uint64,
	request raftengine.LearnerSnapshotRequest, candidate peersession.Node,
) (raftbootstrap.PolicyRecord, raftbootstrap.Digest, raftengine.ProtectedLearnerAdd, error) {
	policy, err := g.fsm.ProtectedLearnerPolicy(ctx, applied)
	if err != nil {
		return policy, raftbootstrap.Digest{}, raftengine.ProtectedLearnerAdd{}, errors.WithStack(err)
	}
	add, ok, err := g.fsm.ReadProtectedLearnerAdd(ctx, request.AddedIndex)
	if err != nil || !ok || add.Request != request || add.Change.Candidate != grantMember(candidate) {
		return policy, raftbootstrap.Digest{}, add, errors.Join(peersession.ErrDenied, err)
	}
	digest, err := raftbootstrap.PolicyDigest(policy)
	return policy, digest, add, errors.WithStack(err)
}

func (g *mvccLearnerGrantOwner) sameLeaderGrantView(attempt peersession.GrantAttempt, before, after raftengine.Status,
	policy raftbootstrap.PolicyRecord, barrier uint64, digest raftbootstrap.Digest,
) bool {
	view, ok := g.peers.GroupProjection(attempt.Group)
	return ok && validGrantLeader(after, barrier, before.Term) && before.ConfigurationIndex == after.ConfigurationIndex &&
		policy.Reservation == nil && after.ConfigurationIndex == policy.Configuration.Index &&
		policy.Configuration.Index <= barrier && digest == attempt.Policy && view.Generation == attempt.Generation &&
		grantLearner(view.Configuration, attempt.Candidate) && grantVoter(view.Configuration, attempt.Leader)
}

func (g *mvccLearnerGrantOwner) grantBarrier(ctx context.Context, engine *etcd.Engine, group uint64) (uint64, error) {
	owned, finish, err := g.admission.Enter(ctx, raftadmission.Recovery, group)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	barrier, err := engine.RecoveryLinearizableRead(owned)
	if err := finish(err); err != nil {
		return 0, errors.WithStack(err)
	}
	return barrier, nil
}

func (g *mvccLearnerGrantOwner) AcceptGrant(_ context.Context, attempt peersession.GrantAttempt,
	nonce peersession.Nonce, rawRequest, rawGrant []byte,
) (peersession.GrantClaims, error) {
	record, err := decodeLearnerRecord[learnerGrantRecord](rawGrant, attempt.Leader.Key)
	if err != nil {
		return peersession.GrantClaims{}, err
	}
	request, err := g.candidateRequest(attempt)
	if err != nil {
		return peersession.GrantClaims{}, err
	}
	if !g.matchesRemoteGrant(attempt, record) || !record.matches(learnerGrantRouteFor(attempt), nonce, rawRequest, request) {
		return peersession.GrantClaims{}, errors.WithStack(peersession.ErrDenied)
	}
	return record.claims()
}

func (g *mvccLearnerGrantOwner) matchesRemoteGrant(attempt peersession.GrantAttempt, record learnerGrantRecord) bool {
	view, ok := g.peers.GroupProjection(attempt.Group)
	digest, err := raftbootstrap.ConfigurationDigest(record.Configuration)
	return ok && err == nil && digest == attempt.RemoteConfiguration && record.Policy == attempt.RemotePolicy &&
		view.Generation == attempt.Generation && record.Preparation == g.identity.PreparationDigest &&
		record.Floor.ActivationIndex == view.Floor.ActivationIndex && record.Floor.Generation >= view.Floor.Generation
}

func (g *mvccLearnerGrantOwner) RecheckGrant(ctx context.Context, grant peersession.OwnedGrant) error {
	engine := g.engine.Load()
	view, ok := g.peers.GroupProjection(grant.Group)
	if engine == nil || !ok || view.Generation != grant.Generation || ctx.Err() != nil {
		return errors.WithStack(peersession.ErrDenied)
	}
	status := engine.Status()
	if grant.Local == grant.Candidate {
		request, err := g.candidateRequest(grant.GrantAttempt)
		if err != nil || status.Term > grant.Claims.LeaderTerm || request.Participation != grant.Claims.Participation {
			return errors.Join(peersession.ErrDenied, err)
		}
		return nil
	}
	return recheckLeaderGrant(grant, view, status)
}

func recheckLeaderGrant(grant peersession.OwnedGrant, view peersession.Group, status raftengine.Status) error {
	// D is immutable for this participation. Any change in applied membership,
	// policy, or term retires its owning projection before the next message.
	if grant.Local != grant.Leader || !validGrantLeader(status, grant.Claims.Barrier, grant.Claims.LeaderTerm) ||
		view.Policy != grant.Policy || !grantLearner(view.Configuration, grant.Candidate) {
		return errors.WithStack(peersession.ErrDenied)
	}
	return nil
}

func validGrantLeader(status raftengine.Status, minimum, term uint64) bool {
	return term != 0 && status.Term == term && status.State == raftengine.StateLeader &&
		status.AppliedIndex >= minimum && !status.PendingConfChange && status.LeadTransferee == 0
}

func grantVoter(configuration raftbootstrap.Configuration, node peersession.Node) bool {
	return len(configuration.State.VotersOutgoing) == 0 && slices.Contains(configuration.State.Voters, node.Member) &&
		slices.Contains(configuration.Members, grantMember(node))
}

func grantLearner(configuration raftbootstrap.Configuration, node peersession.Node) bool {
	return len(configuration.State.VotersOutgoing) == 0 && slices.Contains(configuration.State.Learners, node.Member) &&
		!slices.Contains(configuration.State.Voters, node.Member) && !slices.Contains(configuration.State.LearnersNext, node.Member) &&
		slices.Contains(configuration.Members, grantMember(node))
}

func (g *mvccLearnerGrantOwner) leaderForDial(remote peersession.Node) (peersession.Node, bool) {
	engine := g.engine.Load()
	if engine == nil {
		return peersession.Node{}, false
	}
	projection, ok := g.peers.GroupProjection(g.identity.Identity.Group)
	if !ok {
		return peersession.Node{}, false
	}
	if projection.State == peersession.Prejoin && g.enrollment.Load() != nil {
		// A waiting learner has no applied roster. It must obtain the
		// leader's grant on its separate response connection as well.
		return remote, true
	}
	return appliedLearnerDialLeader(projection.Configuration, engine, g.local, remote)
}

func appliedLearnerDialLeader(configuration raftbootstrap.Configuration, engine *etcd.Engine, local, remote peersession.Node) (peersession.Node, bool) {
	if grantLearner(configuration, remote) && grantVoter(configuration, local) &&
		engine.State() == raftengine.StateLeader {
		return local, true
	}
	status := engine.Leader()
	if grantLearner(configuration, local) && grantVoter(configuration, remote) &&
		status.ID != "" && etcd.DeriveNodeID(status.ID) == remote.Member {
		return remote, true
	}
	return peersession.Node{}, false
}

func newMVCCLearnerGrantOwner(domain *BootstrapDomain, cfg raftengine.FactoryConfig, config *BootstrapPeerConfig,
	identity etcd.WALIdentity,
) *mvccLearnerGrantOwner {
	fsm, ok := cfg.StateMachine.(raftengine.ProtectedLearnerMembershipFSM)
	if !ok || identity.PreparationDigest == (raftbootstrap.Digest{}) || config.ServerTLS == nil || len(config.ServerTLS.Certificates) != 1 {
		return nil
	}
	signer, ok := config.ServerTLS.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		return nil
	}
	return &mvccLearnerGrantOwner{admission: domain.Admission, fsm: fsm, local: config.Local,
		token: config.StartupToken, signer: signer, identity: identity}
}

func (g *mvccLearnerGrantOwner) configurePeerTransport(owner *peersession.Owner, transport *etcd.GRPCTransport) error {
	g.peers = owner
	return errors.WithStack(transport.ConfigureLearnerGrants(g.leaderForDial, func(ctx context.Context) context.Context {
		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		md.Set(BootstrapControlHeader, g.token)
		return metadata.NewOutgoingContext(ctx, md)
	}))
}
