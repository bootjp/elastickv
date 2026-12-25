// Package raftmembership composes admission checks for Raft configuration changes.
package raftmembership

import (
	"context"

	"github.com/cockroachdb/errors"
)

// AddHook runs before AddVoter and AddLearner. It may register a new member.
type AddHook interface {
	PreAddMember(ctx context.Context, id, address string) error
}

// PromotionHook rechecks an existing learner without repeating add-only work.
type PromotionHook interface {
	PrePromoteMember(ctx context.Context, id, address string) error
}

// Gate checks both additions and promotions before invoking the corresponding
// hook on Next. Check is required. An add-only hook ends the promotion chain.
type Gate struct {
	Check func(ctx context.Context, id, address string) error
	Next  AddHook
}

func (g Gate) PreAddMember(ctx context.Context, id, address string) error {
	if err := g.Check(ctx, id, address); err != nil {
		return err
	}
	if g.Next == nil {
		return nil
	}
	return errors.WithStack(g.Next.PreAddMember(ctx, id, address))
}

func (g Gate) PrePromoteMember(ctx context.Context, id, address string) error {
	if err := g.Check(ctx, id, address); err != nil {
		return err
	}
	next, ok := g.Next.(PromotionHook)
	if !ok {
		return nil
	}
	return errors.WithStack(next.PrePromoteMember(ctx, id, address))
}
