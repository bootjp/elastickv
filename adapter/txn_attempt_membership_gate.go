package adapter

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftmembership"
	"github.com/cockroachdb/errors"
)

// TxnAttemptMembershipGate keeps every Raft member able to decode V4 after
// receipt-enabled writes begin. Protected learners join via a fresh snapshot and
// invalidate admission until the new native configuration is certified.
type TxnAttemptMembershipGate struct {
	probe func(context.Context, string) error

	Next raftmembership.AddHook
}

func NewTxnAttemptMembershipGate(probe func(context.Context, string) error, next raftmembership.AddHook) *TxnAttemptMembershipGate {
	return &TxnAttemptMembershipGate{probe: probe, Next: next}
}

func (g *TxnAttemptMembershipGate) check(ctx context.Context, _ string, address string) error {
	if g == nil || g.probe == nil || address == "" {
		return errors.New("transaction attempt membership capability probe is unavailable")
	}
	return errors.WithStack(g.probe(ctx, address))
}

func (g *TxnAttemptMembershipGate) gate() raftmembership.Gate {
	gate := raftmembership.Gate{Check: g.check}
	if g != nil {
		gate.Next = g.Next
	}
	return gate
}

func (g *TxnAttemptMembershipGate) PreAddMember(ctx context.Context, id, address string) error {
	return errors.WithStack(g.gate().PreAddMember(ctx, id, address))
}

func (g *TxnAttemptMembershipGate) PrePromoteMember(ctx context.Context, id, address string) error {
	return errors.WithStack(g.gate().PrePromoteMember(ctx, id, address))
}
