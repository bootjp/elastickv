package raftadmission

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

type membershipKey struct{}

type membershipSeal struct {
	ticket      RecoveryTicket
	policy      raftbootstrap.Digest
	reservation bool
	payload     [32]byte
}

// BindProtectedLearner is used by the owner loop after verifying the
// controller and every durable precondition. A second seal is required
// after Reserve because policy recovery revokes the first generation.
func (a *Arbiter) BindProtectedLearner(ctx context.Context, group uint64, policy raftbootstrap.Digest, reserved bool, payload [32]byte) (context.Context, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	g := a.groups[group]
	if !a.learnerMembershipReadyLocked(g, policy, reserved) || ctx.Err() != nil {
		return nil, errors.WithStack(ErrClosed)
	}
	ticket := RecoveryTicket{owner: a, group: group, generation: g.generation, native: g.native}
	return context.WithValue(ctx, membershipKey{}, membershipSeal{ticket: ticket, policy: policy, reservation: reserved, payload: payload}), nil
}

func (a *Arbiter) learnerMembershipReadyLocked(g *group, policy raftbootstrap.Digest, reserved bool) bool {
	if a.closed || a.fatal != nil || a.config.EncryptionConfigured || g == nil {
		return false
	}
	return g.learnerMembershipReady(policy, reserved)
}

func (g *group) learnerMembershipReady(policy raftbootstrap.Digest, reserved bool) bool {
	return g.reconciled && g.joined && g.activation != 0 && g.native.Role == raftengine.StateLeader &&
		g.registration == RegistrationNotConfigured && g.reservation == reserved && g.policy == policy
}

func (s nativeScope) checkProtectedLearner(ctx context.Context, request raftengine.NativeRequest) error {
	seal, ok := ctx.Value(membershipKey{}).(membershipSeal)
	a := s.owner
	if !ok || ctx.Err() != nil || seal.ticket.group != s.group || !a.currentTicketLocked(seal.ticket) ||
		seal.reservation != (request.Operation == raftengine.NativeMembership) || seal.payload != request.PayloadDigest ||
		!a.learnerMembershipReadyLocked(a.groups[s.group], seal.policy, seal.reservation) {
		return errors.WithStack(ErrStale)
	}
	return nil
}
