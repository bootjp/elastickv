package raftadmission

import (
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// PublishWaitingLearnerWith publishes a prejoin transport view after the owner
// has verified and synchronized the empty FSM and enrollment WAL. It enables
// only the grant-bound native step and leaves the group unreconciled for all
// proposal, election, and user traffic.
func (a *Arbiter) PublishWaitingLearnerWith(ticket RecoveryTicket, publish Publisher) error {
	retire, err := a.publishWaitingLearner(ticket, publish)
	if retire != nil {
		retire()
	}
	return err
}

func (a *Arbiter) publishWaitingLearner(ticket RecoveryTicket, publish Publisher) (func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.currentTicketLocked(ticket) || publish == nil {
		return nil, errors.WithStack(ErrStale)
	}
	g := a.groups[ticket.group]
	if g.joined || g.native.Role != raftengine.StateFollower || g.native.ConfigurationIndex != 0 {
		return nil, errors.WithStack(ErrClosed)
	}
	next := g.sessionGeneration + 1
	if next == 0 {
		a.latchFatalLocked(ErrClosed)
		return nil, errors.WithStack(ErrClosed)
	}
	retire, err := publish(peersession.IdentityReady, next)
	a.invalidateLocked(ticket.group)
	if err != nil {
		return retire, errors.WithStack(err)
	}
	g.sessionGeneration, g.waitingLearner = next, true
	return retire, nil
}
