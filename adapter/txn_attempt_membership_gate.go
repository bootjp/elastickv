package adapter

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftadmin"
	"github.com/cockroachdb/errors"
)

// TxnAttemptMembershipGate keeps every Raft member able to decode V4 after
// receipt-enabled writes begin. Protected learners join via a fresh snapshot and
// invalidate admission until the new native configuration is certified.
type TxnAttemptMembershipGate struct {
	probe func(context.Context, string) error

	Next raftadmin.MembershipChangeInterceptor
}

func NewTxnAttemptMembershipGate(probe func(context.Context, string) error, next raftadmin.MembershipChangeInterceptor) *TxnAttemptMembershipGate {
	return &TxnAttemptMembershipGate{probe: probe, Next: next}
}

func (g *TxnAttemptMembershipGate) check(ctx context.Context, address string) error {
	if g == nil || g.probe == nil || address == "" {
		return errors.New("transaction attempt membership capability probe is unavailable")
	}
	return errors.WithStack(g.probe(ctx, address))
}

func (g *TxnAttemptMembershipGate) PreAddMember(ctx context.Context, id, address string) error {
	if err := g.check(ctx, address); err != nil {
		return err
	}
	if g.Next != nil {
		return errors.WithStack(g.Next.PreAddMember(ctx, id, address))
	}
	return nil
}

func (g *TxnAttemptMembershipGate) PrePromoteMember(ctx context.Context, id, address string) error {
	if err := g.check(ctx, address); err != nil {
		return err
	}
	if next, ok := g.Next.(raftadmin.MembershipPromotionInterceptor); ok {
		return errors.WithStack(next.PrePromoteMember(ctx, id, address))
	}
	return nil
}
